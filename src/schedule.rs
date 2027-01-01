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
const DRAIN_POKE_IDLE_COOLDOWN_MINS: i64 = 25;
const DRAIN_POKE_BUSY_COOLDOWN_MINS: i64 = 60;

fn drain_poke_last_sent_key(peer_id: &str) -> String {
    format!("drain.poke_at.{peer_id}")
}

fn drain_completed_notified_key(peer_id: &str) -> String {
    format!("drain.completed_notified.{peer_id}")
}

#[derive(Debug, Clone, Serialize)]
pub struct DrainItemRef {
    pub id: i64,
    pub status: String,
    pub priority: String,
    pub title: String,
    pub branch: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct PeerDrainStatus {
    pub peer_id: String,
    pub schedule_state: String,
    pub schedule_note: Option<String>,
    pub owned_active_items: Vec<DrainItemRef>,
    pub open_merges: Vec<i64>,
    pub running_jobs: Vec<i64>,
    pub running_subagents: usize,
    pub is_drained: bool,
}

/// Inspect remaining owned items, open merges, running durable jobs, and running subagents for
/// `peer_id` so drain mode knows whether the peer has finished winding down.
pub fn compute_peer_drain_status(conn: &Connection, peer_id: &str) -> Result<PeerDrainStatus> {
    let (schedule_state, schedule_note): (String, Option<String>) = conn
        .query_row(
            "SELECT schedule_state, schedule_note FROM peers WHERE id = ?1",
            params![peer_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?
        .unwrap_or_else(|| ("active".to_string(), None));

    let mut istmt = conn.prepare(
        "SELECT id, status, priority, title, branch
         FROM items
         WHERE owner_peer = ?1
           AND status IN ('open', 'in_progress', 'review', 'blocked')
         ORDER BY CASE status
             WHEN 'in_progress' THEN 0
             WHEN 'review' THEN 1
             WHEN 'blocked' THEN 2
             ELSE 3
         END, id ASC",
    )?;
    let owned_active_items: Vec<DrainItemRef> = istmt
        .query_map(params![peer_id], |r| {
            Ok(DrainItemRef {
                id: r.get(0)?,
                status: r.get(1)?,
                priority: r.get(2)?,
                title: r.get(3)?,
                branch: r.get(4)?,
            })
        })?
        .filter_map(|r| r.ok())
        .collect();

    let mut mstmt = conn.prepare(
        "SELECT id FROM merges
         WHERE (claimed_by = ?1 AND status IN ('pending', 'testing', 'approved'))
            OR (submitted_by = ?1 AND status IN ('pending', 'testing'))
         ORDER BY id ASC",
    )?;
    let open_merges: Vec<i64> = mstmt
        .query_map(params![peer_id], |r| r.get(0))?
        .filter_map(|r| r.ok())
        .collect();

    let mut jstmt = conn.prepare(
        "SELECT id FROM jobs
         WHERE peer_id = ?1 AND status = 'running'
         ORDER BY id ASC",
    )?;
    let running_jobs: Vec<i64> = jstmt
        .query_map(params![peer_id], |r| r.get(0))?
        .filter_map(|r| r.ok())
        .collect();

    let running_subagents: usize = conn
        .query_row(
            "SELECT COUNT(*) FROM subagents WHERE peer_id = ?1 AND status = 'running'",
            params![peer_id],
            |r| r.get::<_, i64>(0),
        )
        .unwrap_or(0)
        .max(0) as usize;

    let is_drained = owned_active_items.is_empty()
        && open_merges.is_empty()
        && running_jobs.is_empty()
        && running_subagents == 0;

    Ok(PeerDrainStatus {
        peer_id: peer_id.to_string(),
        schedule_state,
        schedule_note,
        owned_active_items,
        open_merges,
        running_jobs,
        running_subagents,
        is_drained,
    })
}

fn has_unread_drain_poke_for_peer(conn: &Connection, peer_id: &str) -> bool {
    conn.query_row(
        "SELECT 1 FROM messages
         WHERE to_peer = ?1
           AND acked_at IS NULL
           AND from_peer = ?2
           AND subject LIKE 'DRAIN %'
         LIMIT 1",
        params![peer_id, crate::mail::SYSTEM_SENDER],
        |_| Ok(()),
    )
    .optional()
    .ok()
    .flatten()
    .is_some()
}

fn maybe_notify_peer_drained_at(
    ws: &Workspace,
    conn: &Connection,
    status: &PeerDrainStatus,
    now: DateTime<Utc>,
) -> Result<bool> {
    if !status.is_drained {
        return Ok(false);
    }
    let key = drain_completed_notified_key(&status.peer_id);
    if get_meta(conn, &key).is_some() {
        return Ok(false);
    }
    let now_s = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    set_meta(conn, &key, &now_s)?;
    let reason_line = status
        .schedule_note
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| format!("\nDrain reason: {s}"))
        .unwrap_or_default();
    let _ = mail::send_mail(
        ws,
        conn,
        SendMailInput {
            from_peer: &status.peer_id,
            to_target: "operator",
            kind: "chat",
            priority: "high",
            subject: &format!("{} is fully drained", status.peer_id),
            body: &format!(
                "{} has finished draining (0 owned active items, 0 open merges, 0 running jobs, 0 running subagents).{} You can now reconfigure, restart, pause, or resume it (`peerswarm peer resume {}`).",
                status.peer_id, reason_line, status.peer_id
            ),
            item_id: None,
            tier_hint: None,
            thread_id: None,
            artifact_path: None,
            allow_nudge: false,
        },
    );
    let _ = log_event(
        conn,
        "peer.drained",
        &status.peer_id,
        &format!(
            "Peer '{}' is fully drained (0 owned active items, 0 open merges, 0 running jobs, 0 running subagents)",
            status.peer_id
        ),
        Some(&serde_json::json!({
            "peer_id": status.peer_id,
            "schedule_note": status.schedule_note,
        })),
    );
    append_swarm_log(
        ws,
        "INFO",
        "drain",
        &format!("Peer '{}' is fully drained", status.peer_id),
    );
    Ok(true)
}

/// Send an immediate wind-down reminder to a `draining` peer (or emit the one-time `peer.drained`
/// operator notice if it already has zero remaining active items, merges, jobs, and subagents).
pub fn send_drain_winddown_poke(
    ws: &Workspace,
    conn: &Connection,
    peer_id: &str,
    reason: Option<&str>,
    initial: bool,
) -> Result<PeerDrainStatus> {
    send_drain_winddown_poke_at(ws, conn, peer_id, reason, initial, Utc::now())
}

pub fn send_drain_winddown_poke_at(
    ws: &Workspace,
    conn: &Connection,
    peer_id: &str,
    reason: Option<&str>,
    initial: bool,
    now: DateTime<Utc>,
) -> Result<PeerDrainStatus> {
    let status = compute_peer_drain_status(conn, peer_id)?;
    if status.is_drained {
        let _ = maybe_notify_peer_drained_at(ws, conn, &status, now);
        return Ok(status);
    }

    let now_s = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let eff_reason = reason
        .or(status.schedule_note.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let subject = format!(
        "DRAIN {}: wind down active work ({} item(s), {} subagent(s), {} job(s), {} merge(s))",
        peer_id,
        status.owned_active_items.len(),
        status.running_subagents,
        status.running_jobs.len(),
        status.open_merges.len()
    );

    let mut body = String::new();
    body.push_str(&format!(
        "Your coordinator (`{peer_id}`) is in **DRAIN MODE** (`schedule_state=draining`).\n"
    ));
    if let Some(r) = eff_reason {
        body.push_str(&format!("**Reason:** {r}\n"));
    }
    body.push_str("\n### Wind-Down Instructions\n");
    body.push_str("1. **Do NOT claim or start any new work items** or spawn new subagents for new tickets.\n");
    body.push_str("2. **Bring in-flight work to a clean checkpoint:** let running subagents/jobs finish cleanly (or wrap up at the next safe boundary), commit & push every dirty branch to `origin`, and enqueue any ready merges.\n");
    body.push_str("3. **Leave continuation notes & release unfinished items:** on every remaining item you will not finish, post a concise comment (`peerswarm item comment <ID> --body \"...\"`) with branch name, commit SHA, completed work, and exact next steps, then release ownership (`peerswarm item update <ID> --status open --owner none`) so an active coordinator can pick it up.\n");
    body.push_str(&format!(
        "4. **Once drained** (0 owned active items, 0 running jobs/subagents), send a brief status chat to the operator (`peerswarm mail send --from {peer_id} --to operator --kind chat ...`).\n"
    ));

    if !status.owned_active_items.is_empty() {
        body.push_str("\n### Remaining Owned Items\n");
        for it in &status.owned_active_items {
            let br = it
                .branch
                .as_deref()
                .filter(|b| !b.is_empty())
                .map(|b| format!(" branch={b}"))
                .unwrap_or_default();
            body.push_str(&format!(
                "- #{} [{}|{}{}] {}\n",
                it.id, it.status, it.priority, br, it.title
            ));
        }
    }
    if !status.open_merges.is_empty() {
        body.push_str(&format!(
            "\n### Open Merges: {}\n",
            status
                .open_merges
                .iter()
                .map(|id| format!("#{id}"))
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    if !status.running_jobs.is_empty() {
        body.push_str(&format!(
            "\n### Running Durable Jobs: {}\n",
            status
                .running_jobs
                .iter()
                .map(|id| format!("#{id}"))
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    if status.running_subagents > 0 {
        body.push_str(&format!(
            "\n### Running Subagents: {}\n",
            status.running_subagents
        ));
    }

    let _ = mail::send_mail(
        ws,
        conn,
        SendMailInput {
            from_peer: crate::mail::SYSTEM_SENDER,
            to_target: peer_id,
            kind: "alert",
            priority: if initial { "high" } else { "normal" },
            subject: &subject,
            body: &body,
            item_id: status.owned_active_items.first().map(|i| i.id),
            tier_hint: None,
            thread_id: None,
            artifact_path: None,
            allow_nudge: true,
        },
    );
    set_meta(conn, &drain_poke_last_sent_key(peer_id), &now_s)?;
    let _ = log_event(
        conn,
        "peer.drain_poke",
        peer_id,
        &format!("Sent drain wind-down reminder to {peer_id}: {subject}"),
        Some(&serde_json::json!({
            "peer_id": peer_id,
            "initial": initial,
            "owned_items": status.owned_active_items.len(),
            "open_merges": status.open_merges.len(),
            "running_jobs": status.running_jobs.len(),
            "running_subagents": status.running_subagents,
        })),
    );
    append_swarm_log(
        ws,
        "INFO",
        "drain",
        &format!("Wind-down poke -> {peer_id} (initial={initial}): {subject}"),
    );
    Ok(status)
}

/// Periodic drain monitor run by the dashboard collector loop:
/// - For any peer in `schedule_state = 'draining'` that now has 0 owned active items, 0 open
///   merges, 0 running jobs, and 0 running subagents: emits a one-time `peer.drained` event and
///   operator chat notification.
/// - For any peer in `draining` with remaining work, sends periodic wind-down reminder pokes
///   (every 25m when no subagents/jobs are running; every 60m when idle with running background
///   work) as long as no unread drain poke is already pending.
pub fn evaluate_drain_winddown_pokes(ws: &Workspace, conn: &Connection) -> Result<usize> {
    evaluate_drain_winddown_pokes_at(ws, conn, Utc::now())
}

pub fn evaluate_drain_winddown_pokes_at(
    ws: &Workspace,
    conn: &Connection,
    now: DateTime<Utc>,
) -> Result<usize> {
    let mut actions = 0usize;
    for peer_id in ws.config.peers.keys() {
        let Ok(rec) = tmux::get_peer_record(conn, peer_id) else {
            continue;
        };
        if rec.schedule_state != "draining" {
            continue;
        }
        let status = compute_peer_drain_status(conn, peer_id)?;
        if status.is_drained {
            if maybe_notify_peer_drained_at(ws, conn, &status, now)? {
                actions += 1;
            }
            continue;
        }
        if rec.desired_state == "stopped" || matches!(rec.status.as_str(), "dead" | "stopped") {
            continue;
        }
        if has_unread_drain_poke_for_peer(conn, peer_id) {
            continue;
        }
        let has_live_bg = status.running_subagents > 0 || !status.running_jobs.is_empty();
        // When subagents/jobs are actively running, only send periodic check-ins if the coordinator
        // pane itself is idle and a longer cooldown has passed.
        if has_live_bg && rec.status != "idle" {
            continue;
        }
        let cooldown_mins = if has_live_bg {
            DRAIN_POKE_BUSY_COOLDOWN_MINS
        } else {
            DRAIN_POKE_IDLE_COOLDOWN_MINS
        };
        if let Some(last_s) = get_meta(conn, &drain_poke_last_sent_key(peer_id)) {
            if let Ok(dt) = DateTime::parse_from_rfc3339(&last_s) {
                if (now - dt.with_timezone(&Utc)).num_minutes() < cooldown_mins {
                    continue;
                }
            }
        }
        let _ = send_drain_winddown_poke_at(
            ws,
            conn,
            peer_id,
            status.schedule_note.as_deref(),
            false,
            now,
        )?;
        actions += 1;
    }
    Ok(actions)
}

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

pub fn budget_execution_bias_with_standby_pct(
    routing_weight: f64,
    pace_signal_pct: Option<f64>,
    standby_usable_pct: f64,
) -> BudgetExecutionBias {
    let neutral_score = 50.0;
    let base_score = neutral_score * routing_weight;
    let pace_bonus = pace_signal_pct
        .map(|delta| (delta * 0.25).clamp(-12.0, 15.0))
        .unwrap_or(0.0);
    // Scale standby bonus smoothly by actual usable standby capacity above the reserve floor
    // (0% -> 0.0, >=50% -> full +8.0) so a nearly-empty standby (e.g. 3.8%) never scores the
    // same +8.0 as a fresh 100% standby account.
    let standby_bonus =
        (((standby_usable_pct.max(0.0) / 50.0).clamp(0.0, 1.0) * 8.0) * 10.0).round() / 10.0;
    let total_score = base_score + pace_bonus + standby_bonus;
    BudgetExecutionBias {
        routing_weight,
        base_score,
        pace_bonus,
        standby_bonus,
        total_score,
        neutral_score,
        delta: total_score - neutral_score,
    }
}

pub fn budget_execution_bias(
    routing_weight: f64,
    pace_delta_pct: Option<f64>,
    standby_accounts_ready: usize,
) -> BudgetExecutionBias {
    budget_execution_bias_with_standby_pct(
        routing_weight,
        pace_delta_pct,
        if standby_accounts_ready > 0 { 100.0 } else { 0.0 },
    )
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
    /// GPU/Spark waiter backlog only; this is the advisory that holds GPU/Spark dispatch.
    pub hw_queue_warning: Option<String>,
    /// Gate/build waiters (`export-mem`, `build`, `cpu-gate`, `maxq-build`, `maxq`), reported
    /// separately so they never read as a GPU/Spark backlog (#708).
    pub gate_build_queue: Option<String>,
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
    if matches!(state, "draining" | "active") {
        let _ = delete_meta(conn, &drain_completed_notified_key(peer_id));
        let _ = delete_meta(conn, &drain_poke_last_sent_key(peer_id));
    }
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

#[derive(Debug, Clone, Serialize)]
pub struct DutyStewardChoice {
    pub peer_id: String,
    pub official_master: String,
    pub delegated_from_master: bool,
    pub master_routing_status: String,
    pub master_throttled: bool,
    pub master_ineligible: bool,
    pub steward_routing_status: String,
    pub steward_is_donor: bool,
    pub reason: String,
}

impl DutyStewardChoice {
    /// True when ordinary operational work addressed to `master` (or routine merge landings)
    /// should offload to `self.peer_id` instead of waking the official master.
    ///
    /// Offloads only when a non-master peer was chosen AND either official master is unavailable
    /// (draining/paused/dead/exhausted/breaker-open) or official master is over-burning/throttled
    /// while the chosen steward is a healthy non-donor peer.
    pub fn should_offload_master(&self) -> bool {
        self.delegated_from_master
            && (self.master_ineligible || (self.master_throttled && !self.steward_is_donor))
    }
}

/// Select the duty steward for ordinary operational follow-ups and routine merge landings.
///
/// Reuses `usage::compute_budget_report` and cached SQLite peer records (no live tmux probing)
/// to pick the eligible non-excluded peer with the healthiest pacing headroom:
/// - Excludes peers in `exclude_peers` (sender/author), plus `draining`/`paused`,
///   `dead`/`quota_exhausted`, open circuit-breaker, or `EXHAUSTED` peers.
/// - Strictly prefers healthy non-`DONOR` peers (`FULL` / `FAILOVER_READY`, not over-burning)
///   over `DONOR` / throttled (`MODERATE` / `CONSERVE`) peers.
/// - Within the same pacing tier, ranks by `budget_execution_bias`, projected reset headroom,
///   WIP balance, idle/waiting readiness, and a small non-master tiebreak so `--to steward`
///   naturally spreads routine duties off the official master.
/// - Falls back to `project.master` if no other eligible peer exists.
pub fn select_duty_steward(
    ws: &Workspace,
    conn: &Connection,
    exclude_peers: &[&str],
) -> Result<DutyStewardChoice> {
    let official_master = ws.config.project.master.clone();
    let budget = usage::compute_budget_report(ws, conn)?;
    let max_wip = ws.config.budget.max_concurrent_wip_per_peer.max(1);
    let conserve_below = ws.config.budget.conserve_below_pct;

    struct StewardCandidate {
        peer_id: String,
        tier: u8,
        score: f64,
        routing_status: String,
        is_donor: bool,
        reason: String,
    }

    let mut master_routing_status = "FULL".to_string();
    let mut master_throttled = false;
    let mut master_ineligible = false;
    let mut candidates: Vec<StewardCandidate> = Vec::new();

    for peer_id in ws.config.peers.keys() {
        let rec = match tmux::get_peer_record(conn, peer_id) {
            Ok(r) => r,
            Err(_) => continue,
        };
        let peer_budget = budget.peers.iter().find(|p| &p.peer_id == peer_id);
        let routing_status = peer_budget
            .map(|b| b.routing_status.clone())
            .unwrap_or_else(|| "FULL".to_string());
        let standby_ready = peer_budget.map(|b| b.standby_accounts_ready).unwrap_or(0);
        let throttle_override = peer_budget.map(|b| b.throttle_override).unwrap_or(false);
        let active_acc = peer_budget.and_then(|b| b.accounts.iter().find(|a| a.is_active));
        let weekly_rem = active_acc.and_then(|a| a.weekly_remaining_pct);
        let projected_leftover = peer_budget
            .and_then(|b| b.pacing.as_ref())
            .and_then(|p| p.projected_excess_above_reserve_pct);
        let wip = *budget.cluster.active_wip_by_peer.get(peer_id).unwrap_or(&0);

        let peer_cfg = ws.config.peers.get(peer_id);
        let ineligible = rec.schedule_state != "active"
            || rec.breaker_state == "open"
            || matches!(rec.status.as_str(), "dead" | "quota_exhausted")
            || routing_status == "EXHAUSTED"
            || peer_cfg.is_some_and(|c| !c.supports_tier("standard"));
        let at_hard_floor = !throttle_override
            && weekly_rem.is_some_and(|w| w <= conserve_below)
            && standby_ready == 0;
        let is_donor = !throttle_override
            && (matches!(routing_status.as_str(), "MODERATE" | "CONSERVE" | "EXHAUSTED")
                || at_hard_floor);

        if peer_id == &official_master {
            master_routing_status = routing_status.clone();
            master_ineligible = ineligible;
            master_throttled = ineligible || is_donor;
        }

        if ineligible || exclude_peers.iter().any(|e| *e == peer_id.as_str()) {
            continue;
        }

        let tier: u8 = if !is_donor { 2 } else { 1 };
        let execution_bias = peer_budget
            .map(|b| b.execution_bias)
            .unwrap_or_else(|| budget_execution_bias(1.0, None, 0));
        // `execution_bias` already includes pool excess via `pace_bonus`; keep a light excess
        // tie-breaker so peers with larger projected surplus still win within the same tier.
        let excess_tiebreak = projected_leftover
            .map(|e| (e * 0.1).clamp(-5.0, 5.0))
            .unwrap_or(0.0);
        let wip_penalty = (wip.min(max_wip) as f64 / max_wip as f64) * 12.0;
        let status_bonus = match rec.status.as_str() {
            "idle" | "waiting" => 4.0,
            "rate_limited" => -18.0,
            _ => 0.0,
        };
        let non_master_bonus = if peer_id != &official_master { 3.0 } else { 0.0 };
        let score = ((execution_bias.total_score
            + excess_tiebreak
            - wip_penalty
            + status_bonus
            + non_master_bonus)
            * 10.0)
            .round()
            / 10.0;

        let mut parts = vec![routing_status.clone()];
        let pool_pace = peer_budget
            .and_then(|b| b.pacing.as_ref())
            .and_then(|p| p.pool_pace_delta_pct);
        if let Some(ex) = projected_leftover {
            parts.push(format!("excess {ex:+.1}%"));
        } else if let Some(d) = pool_pace.or_else(|| active_acc.and_then(|a| a.pace_delta_pct)) {
            parts.push(format!("pace {d:+.1}%"));
        }
        parts.push(format!("wip {wip}/{max_wip}"));
        if is_donor {
            parts.push("donor".to_string());
        }

        candidates.push(StewardCandidate {
            peer_id: peer_id.clone(),
            tier,
            score,
            routing_status,
            is_donor,
            reason: parts.join(", "),
        });
    }

    candidates.sort_by(|a, b| {
        b.tier
            .cmp(&a.tier)
            .then_with(|| b.score.partial_cmp(&a.score).unwrap_or(std::cmp::Ordering::Equal))
            .then_with(|| a.peer_id.cmp(&b.peer_id))
    });

    if let Some(best) = candidates.into_iter().next() {
        let delegated_from_master = best.peer_id != official_master;
        return Ok(DutyStewardChoice {
            peer_id: best.peer_id,
            official_master,
            delegated_from_master,
            master_routing_status,
            master_throttled,
            master_ineligible,
            steward_routing_status: best.routing_status,
            steward_is_donor: best.is_donor,
            reason: best.reason,
        });
    }

    Ok(DutyStewardChoice {
        peer_id: official_master.clone(),
        official_master,
        delegated_from_master: false,
        master_routing_status: master_routing_status.clone(),
        master_throttled,
        master_ineligible,
        steward_routing_status: master_routing_status,
        steward_is_donor: master_throttled,
        reason: "fallback to official master (no other eligible peer)".to_string(),
    })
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
        let running_subagents: usize = conn
            .query_row(
                "SELECT COUNT(*) FROM subagents WHERE peer_id = ?1 AND status = 'running'",
                params![peer_id],
                |r| r.get::<_, i64>(0),
            )
            .unwrap_or(0)
            .max(0) as usize;

        let tier_supported = peer_cfg.supports_tier(tier);
        let tier_model = if !tier_supported {
            "-".to_string()
        } else {
            match tier {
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
            }
        };

        let mut eligible = true;
        let mut reasons = Vec::new();

        // Hard exclusions
        if !tier_supported {
            eligible = false;
            reasons.push(format!(
                "UNSUPPORTED TIER '{tier}' (supports: {})",
                peer_cfg.effective_supported_tiers().join(", ")
            ));
        }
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

            // Multi-account pool pacing bonus: prefer vendors whose combined pool is under-burning
            // relative to reset deadlines (using the exact same precedence as `execution_bias`).
            if let Some(b) = peer_budget {
                let pool_excess = b
                    .pacing
                    .as_ref()
                    .and_then(|p| p.projected_excess_above_reserve_pct);
                let pool_pace = b
                    .pacing
                    .as_ref()
                    .and_then(|p| p.pool_pace_delta_pct);
                let active_pace = b
                    .accounts
                    .iter()
                    .find(|a| a.is_active)
                    .and_then(|a| a.pace_delta_pct);
                let pace_bonus = execution_bias.pace_bonus;
                if let Some(excess) = pool_excess {
                    score += pace_bonus;
                    reasons.push(format!("pool_excess={excess:+.1}% ({pace_bonus:+.1})"));
                } else if let Some(delta) = pool_pace {
                    score += pace_bonus;
                    let label = if b.accounts.len() > 1 { "pool_pace" } else { "pace" };
                    reasons.push(format!("{label}={delta:+.1}% ({pace_bonus:+.1})"));
                } else if let Some(delta) = active_pace {
                    score += pace_bonus;
                    reasons.push(format!("pace={delta:+.1}% ({pace_bonus:+.1})"));
                }
                // Extra capacity bonus scaled by actual usable standby capacity
                if execution_bias.standby_bonus > 0.0 {
                    score += execution_bias.standby_bonus;
                    reasons.push(format!(
                        "+{} standby ({:+.1})",
                        b.standby_accounts_ready, execution_bias.standby_bonus
                    ));
                }
            }

            // Live-concurrency-first WIP penalty: weight active subagents primarily and cap the
            // penalty for parked `in_progress`/`review` tickets (which burn 0 tokens) so parked
            // items never route work onto an over-burning MODERATE peer over an idle FULL peer.
            let exec_pen = (running_subagents.min(max_wip) as f64 / max_wip as f64) * 18.0;
            let parked_wip = wip.saturating_sub(running_subagents);
            let parked_pen = (parked_wip.min(max_wip * 2) as f64 / max_wip as f64) * 3.0;
            let wip_penalty = exec_pen + parked_pen;
            score -= wip_penalty;
            if running_subagents > 0 || parked_wip > 0 {
                reasons.push(format!(
                    "exec={running_subagents}/{max_wip}, wip={wip} (-{wip_penalty:.1})"
                ));
            } else {
                reasons.push(format!("wip={wip}/{max_wip} (-{wip_penalty:.1})"));
            }

            // Pending review load penalty when choosing a reviewer (exclude automated OCR
            // reviews executed via OpenRouter so they never make a peer look artificially busy).
            if matches!(kind, "review" | "design") {
                let open_reviews: i64 = conn
                    .query_row(
                        "SELECT COUNT(*) FROM reviews
                         WHERE reviewer_peer = ?1
                           AND status IN ('pending', 'in_progress')
                           AND COALESCE(review_engine, 'peer') != 'ocr'",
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

    // Only GPU/Spark waiters hold GPU/Spark dispatch (#708); gate/build waiters (`export-mem`,
    // `build`, `cpu-gate`, `maxq-build`, `maxq`) get their own note.
    let cl = &budget.cluster;
    let hw_queue_warning = if cl.hw_queue_pressure == "high" {
        Some(format!(
            "HIGH GPU/Spark queue backlog: {} waiter(s) queued ({}; oldest {}m). Avoid spawning more GPU/Spark-bound tasks until the queue drains.",
            cl.queued_gpu_spark_tickets,
            crate::usage::fmt_lock_counts(&cl.queued_gpu_spark_by_lock),
            cl.oldest_queued_gpu_spark_mins.unwrap_or(0)
        ))
    } else if cl.hw_queue_pressure == "elevated" {
        Some(format!(
            "Elevated GPU/Spark queue backlog: {} waiter(s) queued ({}; oldest {}m).",
            cl.queued_gpu_spark_tickets,
            crate::usage::fmt_lock_counts(&cl.queued_gpu_spark_by_lock),
            cl.oldest_queued_gpu_spark_mins.unwrap_or(0)
        ))
    } else {
        None
    };
    let gate_build_queue = if cl.queued_gate_build_tickets > 0 {
        Some(format!(
            "{} gate/build waiter(s) queued ({}; oldest {}m, pressure={}). They do not hold GPU/Spark dispatch.",
            cl.queued_gate_build_tickets,
            crate::usage::fmt_lock_counts(&cl.queued_gate_build_by_lock),
            cl.oldest_queued_gate_build_mins.unwrap_or(0),
            cl.gate_build_queue_pressure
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
        && budget.cluster.queued_gpu_spark_tickets == 0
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
        gate_build_queue,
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

/// CPU/memory-only resource lock names that do NOT occupy GPU/compute hardware.
pub fn is_cpu_only_resource_lock(resource: &str) -> bool {
    matches!(
        resource.trim().to_ascii_lowercase().as_str(),
        "build" | "cpu-gate" | "maxq-build" | "export-mem"
    )
}

/// Count currently held non-CPU hardware locks plus any running durable jobs declaring
/// non-CPU locks in `locks_json` (preventing CPU/memory-only compiles/tests/exports from
/// masking GPU idle).
pub fn count_active_gpu_or_hw_work(conn: &Connection) -> (i64, i64) {
    let mut held_hw_resources: std::collections::HashSet<String> = std::collections::HashSet::new();
    if let Ok(mut stmt) = conn.prepare("SELECT DISTINCT resource FROM resource_allocations") {
        if let Ok(rows) = stmt.query_map([], |r| r.get::<_, String>(0)) {
            for res in rows.flatten() {
                let norm = res.trim().to_ascii_lowercase();
                if !norm.is_empty() && !is_cpu_only_resource_lock(&norm) {
                    held_hw_resources.insert(norm);
                }
            }
        }
    }
    let held_hw = held_hw_resources.len() as i64;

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

/// Returns `true` when an item is explicitly marked as waiting on an external/operator gate
/// rather than internal SQL `item_deps` blockers (e.g. upstream API, hardware delivery, operator
/// decision). Prevents auto-unblock or contradictory-blocked audit flags on legitimate external holds.
pub fn item_is_externally_blocked(labels: &str) -> bool {
    item_is_held(labels)
        || parse_item_labels(labels).iter().any(|t| {
            matches!(
                t.as_str(),
                "external" | "external-blocker" | "upstream" | "operator-hold" | "awaiting-operator"
            )
        })
}

/// Hardware payload bucket declared via item labels (or inferred from kind).
/// Keeps scheduling lightweight around the 3 real hardware shapes:
/// - `rtx`: single local RTX GPU (`gpu0` or `gpu1`)
/// - `2rtx`: both local RTX GPUs (`gpu0` + `gpu1`)
/// - `sparks`: Sparks-only (fits when `sparks` OR any off-grid Spark node has free capacity)
/// - `none`: CPU / non-GPU coding, review, docs, or tests
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum GpuPayload {
    None,
    Rtx,
    TwoRtx,
    Sparks,
}

impl GpuPayload {
    pub fn as_tag(self) -> &'static str {
        match self {
            Self::None => "",
            Self::Rtx => "rtx",
            Self::TwoRtx => "2rtx",
            Self::Sparks => "sparks",
        }
    }

    pub fn display_label(self) -> &'static str {
        match self {
            Self::None => "CPU",
            Self::Rtx => "RTX",
            Self::TwoRtx => "2RTX",
            Self::Sparks => "SPARKS",
        }
    }
}

/// Resolve an item's hardware payload bucket from its labels and kind.
/// Explicit labels win: `cpu`/`cpu-only`/`no-gpu`, `2rtx`/`rtx2`/`tp2`, `sparks`/`spark`/`sparks-only`/`gb10`, `rtx`/`1rtx`.
/// Otherwise falls back to generic GPU affinity (`perf`/`duel` or `gpu`/`bench`/`kernel`/`quant`/`cuda`) -> `Rtx`.
pub fn item_gpu_payload(kind: &str, labels: &str) -> GpuPayload {
    let tags = parse_item_labels(labels);
    if tags
        .iter()
        .any(|t| matches!(t.as_str(), "cpu" | "cpu-only" | "no-gpu" | "hw:cpu" | "gpu:none"))
    {
        return GpuPayload::None;
    }
    if tags.iter().any(|t| {
        matches!(
            t.as_str(),
            "2rtx" | "rtx2" | "gpu:2rtx" | "hw:2rtx" | "2x-rtx" | "tp2" | "gpu:tp2"
        )
    }) {
        return GpuPayload::TwoRtx;
    }
    if tags.iter().any(|t| {
        matches!(
            t.as_str(),
            "sparks" | "spark" | "sparks-only" | "spark-only" | "gpu:sparks" | "hw:sparks" | "gb10"
        )
    }) {
        return GpuPayload::Sparks;
    }
    if tags.iter().any(|t| {
        matches!(
            t.as_str(),
            "rtx" | "1rtx" | "1x-rtx" | "gpu:rtx" | "hw:rtx" | "gpu0" | "gpu1"
        )
    }) {
        return GpuPayload::Rtx;
    }
    if matches!(kind.trim().to_ascii_lowercase().as_str(), "perf" | "duel")
        || tags
            .iter()
            .any(|t| matches!(t.as_str(), "gpu" | "duel" | "bench" | "kernel" | "quant" | "cuda"))
    {
        GpuPayload::Rtx
    } else {
        GpuPayload::None
    }
}

/// Whether an item has GPU/hardware affinity for GPU-idle scheduling pokes.
pub fn item_has_gpu_affinity(kind: &str, labels: &str) -> bool {
    item_gpu_payload(kind, labels) != GpuPayload::None
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct LiveHardwareAvailability {
    pub rtx_total: usize,
    pub rtx_free: usize,
    pub rtx_queued: usize,
    pub sparks_configured: bool,
    pub sparks_free_locks: Vec<String>,
    /// Idle/partially-free hardware resources whose FIFO head is a multi-resource ticket waiting
    /// on another busy resource (#626 Option c), e.g. `gpu0(#15064->sparks)`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hol_blocked: Vec<String>,
}

impl LiveHardwareAvailability {
    pub fn fits_now(&self, payload: GpuPayload) -> bool {
        match payload {
            GpuPayload::None => true,
            GpuPayload::Rtx => self.rtx_total == 0 || self.rtx_free >= 1,
            GpuPayload::TwoRtx => self.rtx_total == 0 || (self.rtx_free >= 2 && self.rtx_queued == 0),
            GpuPayload::Sparks => !self.sparks_configured || !self.sparks_free_locks.is_empty(),
        }
    }

    pub fn summary(&self) -> String {
        let mut parts = Vec::new();
        if self.rtx_total > 0 {
            if self.rtx_queued > 0 {
                parts.push(format!(
                    "rtx={}/{} (q={})",
                    self.rtx_free, self.rtx_total, self.rtx_queued
                ));
            } else {
                parts.push(format!("rtx={}/{} free", self.rtx_free, self.rtx_total));
            }
        }
        if self.sparks_configured {
            if self.sparks_free_locks.is_empty() {
                parts.push("sparks=busy".to_string());
            } else {
                parts.push(format!("sparks=free [{}]", self.sparks_free_locks.join(",")));
            }
        }
        if !self.hol_blocked.is_empty() {
            parts.push(format!("HOL-blocked=[{}]", self.hol_blocked.join(", ")));
        }
        if parts.is_empty() {
            "hw=untracked".to_string()
        } else {
            parts.join(", ")
        }
    }
}

fn is_local_rtx_lock_name(name: &str) -> bool {
    name.strip_prefix("gpu")
        .is_some_and(|rest| !rest.is_empty() && rest.chars().all(|c| c.is_ascii_digit()))
}

fn configured_resource_names(ws: &Workspace) -> std::collections::BTreeSet<String> {
    let mut all_res = std::collections::BTreeSet::new();
    for r in &ws.config.resources.order {
        all_res.insert(r.clone());
    }
    for r in ws.config.resources.definitions.keys() {
        all_res.insert(r.clone());
    }
    all_res
}

/// Configured Spark / off-grid Spark lock names: `sparks`, Spark/LAN-seed/off-grid pool members and
/// fallbacks, and any other lock whose name or description says Spark/GB10 (never RTX `gpuN`,
/// CPU-only locks, or `maxq`).
pub fn spark_lock_names(ws: &Workspace) -> Vec<String> {
    let all_res = configured_resource_names(ws);
    let mut spark_locks: Vec<String> = Vec::new();
    let mut push_spark = |name: &str| {
        if !spark_locks.iter().any(|x| x == name) {
            spark_locks.push(name.to_string());
        }
    };
    if all_res.contains("sparks") {
        push_spark("sparks");
    }
    for (pool_name, pool) in &ws.config.resources.pools {
        let lp = pool_name.to_ascii_lowercase();
        if lp.contains("spark") || lp.contains("lan_seed") || lp.contains("offgrid") {
            for m in &pool.members {
                if all_res.contains(m) {
                    push_spark(m);
                }
            }
            for f in &pool.fallback {
                if all_res.contains(f) {
                    push_spark(f);
                }
            }
        }
    }
    for name in &all_res {
        if is_local_rtx_lock_name(name)
            || is_cpu_only_resource_lock(name)
            || name == "maxq"
        {
            continue;
        }
        let desc = ws
            .config
            .resources
            .definitions
            .get(name)
            .map(|d| d.description.to_ascii_lowercase())
            .unwrap_or_default();
        let lname = name.to_ascii_lowercase();
        if lname.contains("spark") || desc.contains("spark") || desc.contains("gb10") {
            push_spark(name);
        }
    }
    spark_locks
}

/// Lock names whose waiters count toward the GPU/Spark hardware backlog (#708): local RTX
/// `gpuN` locks plus [`spark_lock_names`]. Waiters on anything else (`export-mem`, `build`,
/// `cpu-gate`, `maxq-build`, `maxq`, unknown locks) form the separate gate/build queue and never
/// suppress GPU/Spark dispatch.
pub fn gpu_spark_backlog_locks(ws: &Workspace) -> std::collections::BTreeSet<String> {
    let mut set: std::collections::BTreeSet<String> = configured_resource_names(ws)
        .into_iter()
        .filter(|n| is_local_rtx_lock_name(n))
        .collect();
    set.extend(spark_lock_names(ws));
    // Include allocatable pool names (`gpu`, `sparks`, etc.) whose members overlap GPU/Spark locks
    // so `<pool>:<N>` tokens (`gpu:1`, `sparks:2`, ...) are counted in the GPU/Spark backlog.
    for (pool_name, pool) in ws.allocatable_pools() {
        if pool.members.iter().any(|m| set.contains(m) || is_local_rtx_lock_name(m)) {
            set.insert(pool_name.clone());
        }
    }
    set
}

/// Whether a queued ticket's lock list makes it a GPU/Spark backlog waiter (#708). A ticket that
/// asks for any GPU/Spark lock counts, even when it also waits on `export-mem`/`build`: once
/// granted it takes that GPU/Spark, so new GPU/Spark work would queue behind it anyway. A ticket
/// that only asks for CPU/export/`maxq` locks never counts, even if its job already holds a GPU
/// through another ticket (that GPU is already counted busy, and the job is not asking for more).
pub fn is_gpu_spark_backlog_ticket(
    locks: &[String],
    gpu_spark_locks: &std::collections::BTreeSet<String>,
) -> bool {
    locks.iter().any(|l| is_gpu_spark_lock(l, gpu_spark_locks))
}

/// Whether one lock name is a GPU/Spark backlog lock (any `gpuN`, registered or not, plus
/// `<pool>:<N>` pool tokens like `gpu:1` or `sparks:2`, counts).
pub fn is_gpu_spark_lock(lock: &str, gpu_spark_locks: &std::collections::BTreeSet<String>) -> bool {
    if gpu_spark_locks.contains(lock) || is_local_rtx_lock_name(lock) {
        return true;
    }
    if let Some((pool_name, _)) = crate::config::parse_pool_count_token(lock) {
        return gpu_spark_locks.contains(pool_name)
            || matches!(pool_name, "gpu" | "sparks");
    }
    false
}

/// Read-only snapshot of live RTX (`gpu0`/`gpu1`) and Sparks/off-grid Spark lock headroom.
pub fn live_hardware_availability(ws: &Workspace, conn: &Connection) -> LiveHardwareAvailability {
    use std::collections::HashMap;

    let mut held_by_res: HashMap<String, usize> = HashMap::new();
    if let Ok(mut stmt) = conn.prepare(
        "SELECT resource, COUNT(*) FROM resource_allocations GROUP BY resource",
    ) {
        if let Ok(rows) = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))) {
            for (res, cnt) in rows.flatten() {
                held_by_res.insert(res, cnt.max(0) as usize);
            }
        }
    }

    let drains = crate::resource::load_drains(conn).unwrap_or_default();
    let mut dead_fenced: HashMap<String, usize> = HashMap::new();
    if let Ok(mut stmt) = conn.prepare(
        "SELECT a.resource, COUNT(*), t.pid, t.pid_start_ticks, t.fenced_job_id, t.fence_reason
           FROM resource_tickets t
           JOIN resource_allocations a ON a.ticket_seq = t.seq
          WHERE t.state = 'held'
          GROUP BY a.ticket_seq, a.resource",
    ) {
        if let Ok(rows) = stmt.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, i64>(3)?,
                r.get::<_, Option<i64>>(4)?,
                r.get::<_, Option<String>>(5)?,
            ))
        }) {
            for (res, slot_cnt, pid, ticks, fenced_job_id, fence_reason) in rows.flatten() {
                let hard_reason = fence_reason.as_deref().is_some_and(|s| {
                    let tr = s.trim();
                    !tr.is_empty() && tr != "teardown in progress"
                });
                let dead_fenced_row = hard_reason
                    || (crate::resource::is_ticket_fenced(fenced_job_id, fence_reason.as_deref())
                        && !crate::proc_util::is_process_alive(pid, ticks));
                if dead_fenced_row {
                    *dead_fenced.entry(res).or_insert(0) += slot_cnt.max(0) as usize;
                }
            }
        }
    }

    let mut queued_by_res: HashMap<String, usize> = HashMap::new();
    let mut queued_pool_demand: HashMap<String, usize> = HashMap::new();
    let mut queued_pool_tickets: HashMap<String, usize> = HashMap::new();
    if let Ok(mut stmt) = conn.prepare(
        "SELECT seq, resources_json, exclusive, pool_allow_json FROM resource_tickets WHERE state = 'queued'",
    ) {
        if let Ok(rows) = stmt.query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, i64>(2)? != 0,
                r.get::<_, Option<String>>(3)?,
            ))
        }) {
            for (seq, raw, exclusive, allow_raw) in rows.flatten() {
                if let Ok(locks) = serde_json::from_str::<Vec<String>>(&raw) {
                    let pool_allow = match allow_raw.as_deref() {
                        None => std::collections::BTreeMap::new(),
                        Some(s) => match serde_json::from_str::<
                            std::collections::BTreeMap<String, Vec<String>>,
                        >(s)
                        {
                            Ok(map) => map,
                            Err(e) => {
                                eprintln!(
                                    "peerswarm schedule: warning: corrupt pool_allow_json on queued ticket #{seq} ({e}); treating as infeasible"
                                );
                                // Corrupt allowlist fails closed: treat queued ticket as infeasible.
                                for lock in locks {
                                    if let Some((pool_name, _)) =
                                        crate::config::parse_pool_count_token(&lock)
                                    {
                                        *queued_pool_tickets
                                            .entry(pool_name.to_string())
                                            .or_insert(0) += 1;
                                    }
                                }
                                continue;
                            }
                        },
                    };
                    let feasible = crate::resource::check_ticket_feasibility(
                        ws,
                        &locks,
                        exclusive,
                        false,
                        &drains,
                        &dead_fenced,
                        &pool_allow,
                    )
                    .is_ok();
                    for lock in locks {
                        if let Some((pool_name, cnt)) = crate::config::parse_pool_count_token(&lock)
                        {
                            *queued_pool_tickets
                                .entry(pool_name.to_string())
                                .or_insert(0) += 1;
                            if feasible {
                                *queued_pool_demand
                                    .entry(pool_name.to_string())
                                    .or_insert(0) += cnt;
                            }
                        } else if feasible {
                            *queued_by_res.entry(lock).or_insert(0) += 1;
                        }
                    }
                }
            }
        }
    }

    let all_res = configured_resource_names(ws);
    let spark_locks = spark_lock_names(ws);

    let hol_map = crate::resource::hol_blockers_readonly(ws, conn);
    let now_ep = crate::models::now_epoch();
    let format_hol = |name: &str, hol: &crate::resource::HolBlockerInfo| -> String {
        let wait = hol.waiting_on.join("+");
        if let Some(ep) = hol.earliest_start_epoch {
            let rem = (ep as f64 - now_ep).max(0.0) as i64;
            format!("{name}(#{}->{wait},~{rem}s)", hol.head_seq)
        } else {
            format!("{name}(#{}->{wait})", hol.head_seq)
        }
    };

    let mut avail = LiveHardwareAvailability::default();
    for name in &all_res {
        if is_local_rtx_lock_name(name) {
            let cap = ws
                .config
                .resources
                .definitions
                .get(name)
                .map(|d| d.capacity.max(1))
                .unwrap_or(1);
            let held = *held_by_res.get(name).unwrap_or(&0);
            let queued = *queued_by_res.get(name).unwrap_or(&0);
            avail.rtx_total += cap;
            avail.rtx_queued += queued;
            let unavailable = drains.contains_key(name)
                || dead_fenced.get(name).copied().unwrap_or(0) >= cap;
            if !unavailable && queued == 0 {
                avail.rtx_free += cap.saturating_sub(held);
            } else if !unavailable {
                if let Some(hol) = hol_map.get(name) {
                    if hol.bypass_free_slots == 0 {
                        avail.hol_blocked.push(format_hol(name, hol));
                    }
                }
            }
        }
    }
    if let Some(&gpu_q_tickets) = queued_pool_tickets.get("gpu") {
        avail.rtx_queued += gpu_q_tickets;
    }
    if let Some(&gpu_q_demand) = queued_pool_demand.get("gpu") {
        avail.rtx_free = avail.rtx_free.saturating_sub(gpu_q_demand);
    }

    if !spark_locks.is_empty() {
        avail.sparks_configured = true;
        for name in spark_locks {
            let cap = ws
                .config
                .resources
                .definitions
                .get(&name)
                .map(|d| d.capacity.max(1))
                .unwrap_or(1);
            let held = *held_by_res.get(&name).unwrap_or(&0);
            let queued = *queued_by_res.get(&name).unwrap_or(&0);
            let unavailable = drains.contains_key(&name)
                || dead_fenced.get(&name).copied().unwrap_or(0) >= cap;
            if !unavailable && held < cap && queued == 0 {
                avail.sparks_free_locks.push(name);
            } else if !unavailable {
                if let Some(hol) = hol_map.get(&name) {
                    if hol.bypass_free_slots == 0 {
                        let tag = format_hol(&name, hol);
                        if !avail.hol_blocked.contains(&tag) {
                            avail.hol_blocked.push(tag);
                        }
                    }
                }
            }
        }
        if let Some(&sparks_demand) = queued_pool_demand.get("sparks") {
            if let Some(pool) = ws.allocatable_pool("sparks") {
                let pool_free_cnt = avail
                    .sparks_free_locks
                    .iter()
                    .filter(|m| pool.members.iter().any(|pm| pm == *m))
                    .count();
                if sparks_demand > 0 && pool_free_cnt <= sparks_demand {
                    avail
                        .sparks_free_locks
                        .retain(|m| !pool.members.iter().any(|pm| pm == m));
                }
            }
        }
    }

    avail
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SchedulingPokeKind {
    PacingSurplus,
    GpuIdle,
    Burst,
    WipHygiene,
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
    pub in_progress_items: usize,
    pub live_exec: usize,
    pub max_wip: usize,
    pub running_subagents: i64,
    pub running_jobs: i64,
    #[serde(default)]
    pub armed_watches: usize,
    #[serde(default)]
    pub watch_covered: bool,
    #[serde(default)]
    pub unwatched_ready_count: usize,
    pub weekly_remaining_pct: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub aggregate_remaining_pct: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub standby_remaining_pct: Option<f64>,
    pub account_count: usize,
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
    pub milestone_title: Option<String>,
    pub is_active_milestone: bool,
    pub pinned_target: Option<String>,
    pub gpu_affinity: bool,
    pub gpu_payload: String,
    pub hw_fits_now: bool,
    pub donor_owned: bool,
    #[serde(default)]
    pub idle_mins: i64,
    #[serde(default)]
    pub cross_claimable: bool,
    pub active_worktrees: i64,
    #[serde(skip)]
    pub worktree_peers: Vec<String>,
    #[serde(skip)]
    pub activity_fp: String,
    pub title: String,
    pub latest_comment: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct PokeStalledItem {
    pub id: i64,
    pub priority: String,
    pub kind: String,
    #[serde(default)]
    pub tier: String,
    pub owner_peer: Option<String>,
    pub milestone_title: Option<String>,
    pub is_active_milestone: bool,
    pub gpu_affinity: bool,
    pub gpu_payload: String,
    pub hw_fits_now: bool,
    pub idle_mins: i64,
    pub peer_running_subagents: i64,
    pub peer_running_jobs: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pinned_target: Option<String>,
    #[serde(default)]
    pub donor_owned: bool,
    #[serde(default)]
    pub cross_claimable: bool,
    #[serde(skip)]
    pub own_stalled: bool,
    #[serde(skip)]
    pub activity_fp: String,
    pub title: String,
    pub latest_comment: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct PokeBlockedItem {
    pub id: i64,
    pub priority: String,
    #[serde(default)]
    pub tier: String,
    pub owner_peer: Option<String>,
    pub milestone_title: Option<String>,
    pub is_active_milestone: bool,
    pub open_sql_deps: Vec<i64>,
    #[serde(default)]
    pub cpu_prep_eligible: bool,
    #[serde(default)]
    pub hard_blocked: bool,
    #[serde(skip)]
    pub activity_fp: String,
    pub title: String,
    pub latest_comment: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct PokeStaleLandedItem {
    pub id: i64,
    pub owner_peer: Option<String>,
    pub title: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct PokeOrphanedReviewItem {
    pub id: i64,
    pub priority: String,
    #[serde(default)]
    pub tier: String,
    pub owner_peer: Option<String>,
    pub idle_mins: i64,
    pub latest_review: Option<String>,
    pub title: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct SchedulingPokePlan {
    pub kind: SchedulingPokeKind,
    pub selector_peer: Option<String>,
    pub surplus_peers: Vec<String>,
    pub donor_peers: Vec<String>,
    pub peers: Vec<PeerPacingSnapshot>,
    pub active_milestone_title: Option<String>,
    pub held_hw_locks: i64,
    pub running_gpu_jobs: i64,
    pub hw_summary: String,
    pub gpu_avg_util_pct: Option<f64>,
    pub pending_merges: usize,
    pub rebase_risk: String,
    pub stalled_in_progress: Vec<PokeStalledItem>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub stale_landed_items: Vec<PokeStaleLandedItem>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub orphaned_review_items: Vec<PokeOrphanedReviewItem>,
    pub candidates: Vec<PokeCandidateItem>,
    pub blocked_items: Vec<PokeBlockedItem>,
    #[serde(skip)]
    pub suggested_items: Vec<(i64, String)>,
    pub subject: String,
    pub body: String,
}

/// Number of subsequent pokes to demote an unchanged item after it was already shown to a peer.
const POKE_HISTORY_COOLDOWN_ROUNDS: u64 = 3;
/// Cap stored per-peer suggestion history entries in `schema_meta`.
const POKE_HISTORY_MAX_ENTRIES: usize = 48;

#[derive(Debug, Clone, Default, Serialize, serde::Deserialize)]
struct RecentSuggestedItem {
    id: i64,
    fp: String,
    poke: u64,
}

#[derive(Debug, Clone, Default, Serialize, serde::Deserialize)]
struct PeerPokeHistory {
    poke_count: u64,
    recent: Vec<RecentSuggestedItem>,
}

fn peer_poke_history_key(peer_id: &str) -> String {
    format!("scheduling_poke_history.{peer_id}")
}

fn load_peer_poke_history(conn: &Connection, peer_id: &str) -> PeerPokeHistory {
    get_meta(conn, &peer_poke_history_key(peer_id))
        .and_then(|raw| serde_json::from_str::<PeerPokeHistory>(&raw).ok())
        .unwrap_or_default()
}

fn record_peer_poke_history(
    conn: &Connection,
    peer_id: &str,
    shown: &[(i64, String)],
) -> Result<()> {
    let mut hist = load_peer_poke_history(conn, peer_id);
    hist.poke_count = hist.poke_count.saturating_add(1);
    let cur = hist.poke_count;
    for (id, fp) in shown {
        if let Some(existing) = hist.recent.iter_mut().find(|e| e.id == *id) {
            existing.fp = fp.clone();
            existing.poke = cur;
        } else {
            hist.recent.push(RecentSuggestedItem {
                id: *id,
                fp: fp.clone(),
                poke: cur,
            });
        }
    }
    hist.recent
        .retain(|e| cur.saturating_sub(e.poke) < POKE_HISTORY_COOLDOWN_ROUNDS.saturating_mul(2));
    if hist.recent.len() > POKE_HISTORY_MAX_ENTRIES {
        hist.recent.sort_by(|a, b| b.poke.cmp(&a.poke).then_with(|| a.id.cmp(&b.id)));
        hist.recent.truncate(POKE_HISTORY_MAX_ENTRIES);
    }
    set_meta(conn, &peer_poke_history_key(peer_id), &serde_json::to_string(&hist)?)?;
    Ok(())
}

/// Returns `Some(last_shown_poke)` if `item_id` was recently suggested to this peer with the exact
/// same `activity_fp` (meaning the peer saw it unchanged and passed on it). Returns `None` if the
/// item is unseen, cooled down past `POKE_HISTORY_COOLDOWN_ROUNDS`, or updated/commented since.
fn item_recently_passed(history: &PeerPokeHistory, item_id: i64, current_fp: &str) -> Option<u64> {
    if history.poke_count == 0 {
        return None;
    }
    let entry = history.recent.iter().find(|e| e.id == item_id)?;
    if entry.fp == current_fp && history.poke_count.saturating_sub(entry.poke) < POKE_HISTORY_COOLDOWN_ROUNDS {
        Some(entry.poke)
    } else {
        None
    }
}

/// Deterministic tie-break key within equal-rank candidate buckets:
/// - `poke_count == 0`: `item_id` ascending (clean deterministic first-poke order).
/// - `poke_count > 0`: SplitMix64 mix of `(item_id, poke_count, peer_id)` so repeated pokes
///   explore different ties and multiple peers naturally fan out across distinct unowned items.
fn splitmix64_tie_key(item_id: i64, poke_count: u64, peer_id: &str) -> u64 {
    if poke_count == 0 {
        return item_id.max(0) as u64;
    }
    let mut peer_hash: u64 = 0xcbf2_9ce4_8422_2325;
    for b in peer_id.as_bytes() {
        peer_hash ^= *b as u64;
        peer_hash = peer_hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    let mut z = (item_id as u64)
        .wrapping_add(poke_count.wrapping_mul(0x9e37_79b9_7f4a_7c15))
        ^ peer_hash;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// Extract item IDs referenced in free-text subagent names/briefs using strict
/// non-alphanumeric boundaries:
/// - `#<id>` (e.g. `#574`, `Item #581`, `#593`)
/// - `brief-<id>` / `brief_<id>` (e.g. `claude-fanout/brief-590.md`, `brief-573-pr4.md`)
/// - `item <id>` / `item-<id>` / `item_<id>` (e.g. `item 593`, `Item #581`, `item-596`)
///
/// Strict boundaries ensure `#58` never falsely matches `#585` and `rht128` / `w55` never match.
pub(crate) fn extract_hash_item_ids(text: &str) -> Vec<i64> {
    let bytes = text.as_bytes();
    let lower = text.to_ascii_lowercase();
    let lbytes = lower.as_bytes();
    let mut out = Vec::new();
    let mut push_digits = |start: usize| -> usize {
        let mut end = start;
        while end < bytes.len() && bytes[end].is_ascii_digit() {
            end += 1;
        }
        if end > start && (end - start) <= 7 {
            let next_ok = end == bytes.len() || !bytes[end].is_ascii_alphanumeric();
            if next_ok {
                if let Ok(id) = text[start..end].parse::<i64>() {
                    if id > 0 && !out.contains(&id) {
                        out.push(id);
                    }
                }
            }
        }
        end
    };

    let mut i = 0;
    while i < bytes.len() {
        let prev_ok = i == 0 || !bytes[i - 1].is_ascii_alphanumeric();
        if prev_ok && bytes[i] == b'#' {
            i = push_digits(i + 1);
            continue;
        }
        if prev_ok && lbytes[i..].starts_with(b"brief") {
            let sep = i + 5;
            if sep < bytes.len() && matches!(bytes[sep], b'-' | b'_') {
                i = push_digits(sep + 1);
                continue;
            }
        }
        if prev_ok && lbytes[i..].starts_with(b"item") {
            let sep = i + 4;
            if sep < bytes.len() && matches!(bytes[sep], b'-' | b'_' | b' ') {
                let mut dstart = sep + 1;
                if dstart < bytes.len() && bytes[dstart] == b'#' {
                    dstart += 1;
                }
                if dstart < bytes.len() && bytes[dstart].is_ascii_digit() {
                    i = push_digits(dstart);
                    continue;
                }
            }
        }
        i += 1;
    }
    out
}

/// Extract `(prefix, item_id)` candidates from an identifier-style subagent slug
/// (no whitespace, e.g. Codex's `kimi420_529_postb15_launchpacket`, `lfm440_capacity`, `astra654`),
/// excluding hardware/quant/wave/review prefixes so `sm120`, `rht128`, `postb15`, `w76`, and
/// `review2035` never match. Callers still validate against active items in SQLite.
pub(crate) fn extract_slug_item_candidates(name: &str) -> Vec<(String, i64)> {
    let trimmed = name.trim();
    if trimmed.is_empty() || trimmed.len() > 96 || trimmed.bytes().any(|b| b.is_ascii_whitespace())
    {
        return Vec::new();
    }
    const DENY_PREFIXES: &[&str] = &[
        "sm", "rht", "fp", "bf", "int", "mxfp", "nvfp", "exl", "w", "b", "r", "v", "k", "g", "t",
        "m", "p", "l", "c", "d", "s", "a", "i", "q", "pr", "tp", "dp", "ep", "pp", "bs", "seq",
        "ctx", "tok", "gb", "mb", "mib", "gib", "gpu", "cpu", "rtx", "kv", "row", "rows", "step",
        "round", "wave", "batch", "cut", "postb", "preb", "rev", "review", "worker", "agent",
        "subagent", "slot", "part", "phase", "pass", "run", "attempt", "job", "shard", "rank",
        "node", "host",
    ];
    let mut out = Vec::new();
    for raw_tok in trimmed.split(['_', '-', '/']) {
        if raw_tok.is_empty() {
            continue;
        }
        let bytes = raw_tok.as_bytes();
        let mut split_idx = 0;
        while split_idx < bytes.len() && bytes[split_idx].is_ascii_alphabetic() {
            split_idx += 1;
        }
        let digit_part = &raw_tok[split_idx..];
        if digit_part.is_empty()
            || digit_part.len() > 7
            || !digit_part.bytes().all(|b| b.is_ascii_digit())
        {
            continue;
        }
        let prefix = raw_tok[..split_idx].to_ascii_lowercase();
        if !prefix.is_empty() && DENY_PREFIXES.contains(&prefix.as_str()) {
            continue;
        }
        if let Ok(id) = digit_part.parse::<i64>() {
            // Single-digit numbers inside bare slugs are almost always ordinals/versions (`v3`, `part-2`).
            if id >= 10 && !out.iter().any(|(_, existing)| *existing == id) {
                out.push((prefix, id));
            }
        }
    }
    out
}

/// Preload the set of item IDs actively referenced by any `status = 'running'` subagent
/// (via `#<id>` / `brief-<id>` / `item <id>` in `name`/`brief`, trailing `-<id>` / `_<id>` slug
/// in `worktree_path`, or identifier-style subagent slugs like `kimi420_529_...` validated against
/// active items).
pub(crate) fn running_subagent_item_ids(conn: &Connection) -> std::collections::HashSet<i64> {
    let mut set = std::collections::HashSet::new();
    let Ok(mut stmt) = conn.prepare(
        "SELECT COALESCE(peer_id, ''), COALESCE(name, ''), COALESCE(brief, ''), COALESCE(worktree_path, '')
         FROM subagents
         WHERE status = 'running'",
    ) else {
        return set;
    };
    let rows: Vec<(String, String, String, String)> = match stmt.query_map([], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, String>(2)?,
            r.get::<_, String>(3)?,
        ))
    }) {
        Ok(it) => it.flatten().collect(),
        Err(_) => return set,
    };
    if rows.is_empty() {
        return set;
    }

    // Active items indexed by ID for validating identifier-style subagent slugs (e.g. `kimi420_529_*`).
    let mut active_items: std::collections::HashMap<i64, (String, String, String)> =
        std::collections::HashMap::new();
    if let Ok(mut istmt) = conn.prepare(
        "SELECT id, COALESCE(owner_peer, ''), LOWER(title), LOWER(COALESCE(branch, ''))
         FROM items
         WHERE status IN ('open', 'in_progress', 'review')",
    ) {
        if let Ok(irows) = istmt.query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
            ))
        }) {
            for (id, owner, title, branch) in irows.flatten() {
                active_items.insert(id, (owner, title, branch));
            }
        }
    }

    for (peer_id, name, brief, wt) in rows {
        for id in extract_hash_item_ids(&name) {
            set.insert(id);
        }
        for id in extract_hash_item_ids(&brief) {
            set.insert(id);
        }
        for (prefix, id) in extract_slug_item_candidates(&name) {
            if let Some((owner, title, branch)) = active_items.get(&id) {
                let owner_matches = !owner.is_empty() && owner == &peer_id;
                let text_matches =
                    prefix.len() >= 3 && (title.contains(&prefix) || branch.contains(&prefix));
                if owner_matches || text_matches {
                    set.insert(id);
                }
            }
        }
        if let Some(slug) = wt.trim().trim_end_matches('/').rsplit('/').next() {
            if let Some(tail) = slug.rsplit(['-', '_']).next() {
                if !tail.is_empty() && tail.len() <= 7 && tail.bytes().all(|b| b.is_ascii_digit()) {
                    if let Ok(id) = tail.parse::<i64>() {
                        if id > 0 {
                            set.insert(id);
                        }
                    }
                }
            }
        }
    }
    set
}

/// Returns `true` if `item_id` currently has live execution or review/merge activity
/// (running/queued durable jobs, running subagents referencing the item, open code/design
/// reviews, or open merge queue entries).
pub(crate) fn item_has_live_work(conn: &Connection, item_id: i64) -> bool {
    let live_jobs: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM jobs WHERE item_id = ?1 AND status IN ('running', 'queued')",
            params![item_id],
            |r| r.get(0),
        )
        .unwrap_or(0);
    if live_jobs > 0 {
        return true;
    }
    if running_subagent_item_ids(conn).contains(&item_id) {
        return true;
    }
    let open_reviews: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM reviews r
             LEFT JOIN merges rm ON rm.id = r.merge_id
             WHERE (r.item_id = ?1 OR (r.item_id IS NULL AND rm.item_id = ?1))
               AND r.status IN ('pending', 'in_progress')",
            params![item_id],
            |r| r.get(0),
        )
        .unwrap_or(0);
    if open_reviews > 0 {
        return true;
    }
    let open_merges: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM merges
             WHERE item_id = ?1 AND status IN ('pending', 'testing', 'approved')",
            params![item_id],
            |r| r.get(0),
        )
        .unwrap_or(0);
    open_merges > 0
}

/// Grace window (minutes) before another peer may cross-claim an unpinned, unstarted `open`
/// item assigned to a non-donor peer (0 live jobs/subagents/worktrees).
pub const CROSS_CLAIM_OPEN_GRACE_MINS: i64 = 30;
/// Idle window (minutes) before another peer may cross-claim an unpinned `in_progress` item
/// with 0 live jobs/subagents/reviews/merges and 0 active worktrees.
pub const CROSS_CLAIM_IN_PROGRESS_IDLE_MINS: i64 = 60;
/// Shorter idle window (minutes) when the stalled `in_progress` owner is currently a throttled donor.
pub const CROSS_CLAIM_IN_PROGRESS_DONOR_IDLE_MINS: i64 = 30;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CrossClaimDecision {
    /// Unowned or already owned by the claiming peer.
    Direct,
    /// Owned by another peer, but unstarted/idle with zero live work — safe to cross-claim.
    CrossClaim { prev_owner: String, reason: String },
    /// Protected by pin, hold label, live execution/worktree, or recent grace window.
    Blocked { reason: String },
}

#[derive(Debug, Clone, Serialize)]
pub struct ClaimableWorkItem {
    pub id: i64,
    pub status: String,
    pub priority: String,
    pub kind: String,
    pub tier: String,
    pub owner_peer: Option<String>,
    pub milestone_title: Option<String>,
    pub is_active_milestone: bool,
    pub gpu_affinity: bool,
    pub gpu_payload: String,
    pub hw_fits_now: bool,
    pub idle_mins: i64,
    /// `"own"` | `"unowned"` | `"donor_reclaimable"` | `"cross_claim_open"` | `"cross_claim_stalled"`
    pub claim_kind: String,
    pub title: String,
}

fn item_last_activity_mins(
    conn: &Connection,
    item_id: i64,
    updated_at: &str,
    now: DateTime<Utc>,
) -> i64 {
    let mut last_ts = DateTime::parse_from_rfc3339(updated_at)
        .ok()
        .map(|d| d.with_timezone(&Utc));
    if let Ok(Some(cts)) = conn
        .query_row(
            "SELECT created_at FROM item_comments WHERE item_id = ?1 ORDER BY id DESC LIMIT 1",
            params![item_id],
            |r| r.get::<_, String>(0),
        )
        .optional()
    {
        if let Ok(dt) = DateTime::parse_from_rfc3339(&cts) {
            let dt = dt.with_timezone(&Utc);
            if last_ts.map(|cur| dt > cur).unwrap_or(true) {
                last_ts = Some(dt);
            }
        }
    }
    if let Ok(Some(Some(jts))) = conn
        .query_row(
            "SELECT MAX(COALESCE(finished_at, started_at)) FROM jobs WHERE item_id = ?1",
            params![item_id],
            |r| r.get::<_, Option<String>>(0),
        )
        .optional()
    {
        if let Ok(dt) = DateTime::parse_from_rfc3339(&jts) {
            let dt = dt.with_timezone(&Utc);
            if last_ts.map(|cur| dt > cur).unwrap_or(true) {
                last_ts = Some(dt);
            }
        }
    }
    last_ts
        .map(|dt| (now - dt).num_minutes().max(0))
        .unwrap_or(0)
}

fn item_other_peer_live_worktree_reason(
    conn: &Connection,
    item_id: i64,
    claiming_peer: &str,
    status: &str,
    worktree_path_col: Option<&str>,
) -> Option<String> {
    if let Ok(Some((wt_peer, wt_path))) = conn
        .query_row(
            "SELECT peer_id, path FROM worktrees WHERE item_id = ?1 AND peer_id != ?2 LIMIT 1",
            params![item_id, claiming_peer],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
        )
        .optional()
    {
        return Some(format!("peer '{wt_peer}' has an active worktree ({wt_path})"));
    }
    if status == "in_progress" {
        if let Some(wt) = worktree_path_col.map(str::trim).filter(|s| !s.is_empty()) {
            if std::path::Path::new(wt).exists() {
                return Some(format!("active worktree exists on disk ({wt})"));
            }
        }
    }
    None
}

fn item_live_work_block_reason(conn: &Connection, item_id: i64) -> Option<String> {
    let live_jobs: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM jobs WHERE item_id = ?1 AND status IN ('running', 'queued')",
            params![item_id],
            |r| r.get(0),
        )
        .unwrap_or(0);
    if live_jobs > 0 {
        return Some(format!("item has {live_jobs} running/queued job(s)"));
    }
    if running_subagent_item_ids(conn).contains(&item_id) {
        return Some("item has a running subagent".to_string());
    }
    let open_reviews: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM reviews r
             LEFT JOIN merges rm ON rm.id = r.merge_id
             WHERE (r.item_id = ?1 OR (r.item_id IS NULL AND rm.item_id = ?1))
               AND r.status IN ('pending', 'in_progress')",
            params![item_id],
            |r| r.get(0),
        )
        .unwrap_or(0);
    if open_reviews > 0 {
        return Some(format!("item has {open_reviews} open review(s)"));
    }
    let open_merges: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM merges
             WHERE item_id = ?1 AND status IN ('pending', 'testing', 'approved')",
            params![item_id],
            |r| r.get(0),
        )
        .unwrap_or(0);
    if open_merges > 0 {
        return Some(format!("item has {open_merges} active merge(s)"));
    }
    None
}

fn peer_is_currently_donor(ws: &Workspace, conn: &Connection, peer_id: &str) -> bool {
    let Ok(budget) = usage::compute_budget_report(ws, conn) else {
        return false;
    };
    let conserve_below = ws.config.budget.conserve_below_pct;
    let Some(pb) = budget.peers.iter().find(|p| p.peer_id == peer_id) else {
        return false;
    };
    if pb.throttle_override {
        return false;
    }
    let weekly_rem = pb
        .accounts
        .iter()
        .find(|a| a.is_active)
        .and_then(|a| a.weekly_remaining_pct);
    let at_hard_floor = weekly_rem.is_some_and(|w| w <= conserve_below) && pb.standby_accounts_ready == 0;
    matches!(pb.routing_status.as_str(), "MODERATE" | "CONSERVE" | "EXHAUSTED") || at_hard_floor
}

/// Evaluate whether `claiming_peer` may safely claim `item` without `--force`.
/// Protects pins, holds, live jobs/subagents/reviews/merges, active worktrees, and a short
/// assignment grace window, while letting peers cross-claim unstarted `open` items (idle >= 30m
/// or donor-owned) and idle `in_progress` items with zero live execution (>= 60m, or >= 30m for donors).
pub fn check_cross_claim_eligibility(
    ws: &Workspace,
    conn: &Connection,
    item: &crate::models::WorkItem,
    claiming_peer: &str,
    now: DateTime<Utc>,
) -> Result<CrossClaimDecision> {
    if matches!(item.status.as_str(), "done" | "cancelled") {
        return Ok(CrossClaimDecision::Blocked {
            reason: format!("item #{} is already {}", item.id, item.status),
        });
    }
    let claiming_vendor = ws
        .config
        .peers
        .get(claiming_peer)
        .map(|p| p.vendor.as_str())
        .unwrap_or("");
    if let Some(pin) = item_pinned_target(&item.labels) {
        if !item_matches_peer_pin(&pin, claiming_peer, claiming_vendor) {
            return Ok(CrossClaimDecision::Blocked {
                reason: format!("item is pinned to '{pin}' (pass --force to override)"),
            });
        }
    }
    let Some(prev_owner) = item.owner_peer.as_deref() else {
        return Ok(CrossClaimDecision::Direct);
    };
    if prev_owner == claiming_peer {
        return Ok(CrossClaimDecision::Direct);
    }
    if item_is_held(&item.labels) {
        return Ok(CrossClaimDecision::Blocked {
            reason: format!("item owned by '{prev_owner}' carries a hold/paused label (pass --force to override)"),
        });
    }
    if let Some(why) = item_live_work_block_reason(conn, item.id) {
        return Ok(CrossClaimDecision::Blocked {
            reason: format!("owned by '{prev_owner}' and {why} (coordinate or pass --force)"),
        });
    }
    if let Some(why) = item_other_peer_live_worktree_reason(
        conn,
        item.id,
        claiming_peer,
        &item.status,
        item.worktree_path.as_deref(),
    ) {
        return Ok(CrossClaimDecision::Blocked {
            reason: format!("owned by '{prev_owner}' and {why} (coordinate or pass --force)"),
        });
    }
    if item.status == "review" {
        return Ok(CrossClaimDecision::Blocked {
            reason: format!("item is in review under '{prev_owner}' (coordinate or pass --force)"),
        });
    }

    let idle_mins = item_last_activity_mins(conn, item.id, &item.updated_at, now);
    let prev_is_donor = peer_is_currently_donor(ws, conn, prev_owner);

    match item.status.as_str() {
        "open" | "blocked" => {
            if prev_is_donor {
                Ok(CrossClaimDecision::CrossClaim {
                    prev_owner: prev_owner.to_string(),
                    reason: format!("donor peer '{prev_owner}', 0 live work, idle {idle_mins}m"),
                })
            } else if idle_mins >= CROSS_CLAIM_OPEN_GRACE_MINS {
                Ok(CrossClaimDecision::CrossClaim {
                    prev_owner: prev_owner.to_string(),
                    reason: format!("unstarted {} under '{prev_owner}' for {idle_mins}m, 0 live work", item.status),
                })
            } else {
                Ok(CrossClaimDecision::Blocked {
                    reason: format!(
                        "assigned to '{prev_owner}' only {idle_mins}m ago (wait {CROSS_CLAIM_OPEN_GRACE_MINS}m grace or pass --force)"
                    ),
                })
            }
        }
        "in_progress" => {
            let threshold = if prev_is_donor {
                CROSS_CLAIM_IN_PROGRESS_DONOR_IDLE_MINS
            } else {
                CROSS_CLAIM_IN_PROGRESS_IDLE_MINS
            };
            if idle_mins >= threshold {
                Ok(CrossClaimDecision::CrossClaim {
                    prev_owner: prev_owner.to_string(),
                    reason: format!(
                        "in_progress under '{prev_owner}' with 0 live jobs/subagents/worktrees for {idle_mins}m"
                    ),
                })
            } else {
                Ok(CrossClaimDecision::Blocked {
                    reason: format!(
                        "in_progress under '{prev_owner}' ({idle_mins}m idle; wait {threshold}m with 0 live work or pass --force)"
                    ),
                })
            }
        }
        other => Ok(CrossClaimDecision::Blocked {
            reason: format!("item has status '{other}' under '{prev_owner}' (pass --force to override)"),
        }),
    }
}

/// True when `tier` is allowed by the peer's `effective_supported_tiers()`.
fn peer_supports_item_tier(ws: &Workspace, peer_id: &str, tier: &str) -> bool {
    ws.config.peers.get(peer_id).is_none_or(|p| {
        if !p.is_tier_restricted() {
            return true;
        }
        let wanted = if tier.trim().is_empty() {
            "standard"
        } else {
            tier.trim()
        };
        p.effective_supported_tiers()
            .iter()
            .any(|t| t.eq_ignore_ascii_case(wanted))
    })
}

/// Restricted peers with 0 claimable items matching `effective_supported_tiers()` must not
/// receive pacing-surplus pokes or be treated as surplus.
fn restricted_peer_lacks_claimable_tier_work(
    ws: &Workspace,
    conn: &Connection,
    peer_id: &str,
    now: DateTime<Utc>,
) -> Result<bool> {
    let Some(cfg) = ws.config.peers.get(peer_id) else {
        return Ok(false);
    };
    if !cfg.is_tier_restricted() {
        return Ok(false);
    }
    Ok(list_claimable_items_for_peer(ws, conn, peer_id, now, None)?.is_empty())
}

/// Per-peer eligibility for an `open` candidate:
/// - enforces peer `effective_supported_tiers()` capability restriction;
/// - respects explicit `pin:<peer|vendor>` labels;
/// - excludes items where another peer currently has an active worktree checked out;
/// - allows unowned, own, donor-owned, AND unstarted other-peer items (`cross_claimable`,
///   untouched >= 30m with 0 live jobs/subagents/worktrees).
fn candidate_eligible_for_peer(
    ws: &Workspace,
    c: &PokeCandidateItem,
    target_peer: &str,
    target_vendor: &str,
) -> bool {
    if !peer_supports_item_tier(ws, target_peer, &c.tier) {
        return false;
    }
    if let Some(ref pin) = c.pinned_target {
        if !item_matches_peer_pin(pin, target_peer, target_vendor) {
            return false;
        }
    }
    if c.worktree_peers.iter().any(|wp| wp != target_peer) {
        return false;
    }
    c.owner_peer.is_none()
        || c.owner_peer.as_deref() == Some(target_peer)
        || c.donor_owned
        || c.cross_claimable
}

/// Per-peer eligibility for a stalled `in_progress` item:
/// - own items appear if `own_stalled` (even if config later changed tiers so owned work isn't lost);
/// - unowned / other-peer items must match `effective_supported_tiers()`;
/// - unowned / other-peer cross-claimable items must not be pinned away.
fn stalled_eligible_for_peer(
    ws: &Workspace,
    s: &PokeStalledItem,
    target_peer: &str,
    target_vendor: &str,
) -> bool {
    if s.owner_peer.as_deref() == Some(target_peer) {
        return s.own_stalled;
    }
    if !peer_supports_item_tier(ws, target_peer, &s.tier) {
        return false;
    }
    if s.owner_peer.is_none() {
        return s.own_stalled;
    }
    if !s.cross_claimable {
        return false;
    }
    if let Some(ref pin) = s.pinned_target {
        if !item_matches_peer_pin(pin, target_peer, target_vendor) {
            return false;
        }
    }
    true
}

/// Highlight eligibility for blocked / orphaned review items: matching tier, and unowned or
/// owned by the target peer (donor-owned items remain visible for reclaim).
fn blocked_or_review_highlight_eligible(
    ws: &Workspace,
    peer_id: &str,
    tier: &str,
    owner_peer: Option<&str>,
    donor_peers: &[String],
) -> bool {
    if !peer_supports_item_tier(ws, peer_id, tier) {
        return false;
    }
    match owner_peer {
        None => true,
        Some(owner) if owner == peer_id => true,
        Some(owner) => donor_peers.iter().any(|d| d == owner),
    }
}

/// List all unblocked `open` and idle/unstarted `in_progress` items across open milestones that
/// `peer_id` can immediately claim (including own, unowned, donor-reclaimable, and cross-claimable
/// unstarted items with 0 live jobs/subagents/worktrees).
pub fn list_claimable_items_for_peer(
    ws: &Workspace,
    conn: &Connection,
    peer_id: &str,
    now: DateTime<Utc>,
    milestone_filter: Option<&str>,
) -> Result<Vec<ClaimableWorkItem>> {
    if let Ok(rec) = tmux::get_peer_record(conn, peer_id) {
        if rec.schedule_state != "active" {
            return Ok(Vec::new());
        }
    }
    let budget = usage::compute_budget_report(ws, conn)?;
    let conserve_below = ws.config.budget.conserve_below_pct;
    let hw_avail = live_hardware_availability(ws, conn);
    let peer_cfg = ws.config.peers.get(peer_id);
    let peer_vendor = peer_cfg.map(|p| p.vendor.as_str()).unwrap_or("");

    let mut donor_peers: std::collections::HashSet<String> = std::collections::HashSet::new();
    for pb in &budget.peers {
        if pb.throttle_override {
            continue;
        }
        let weekly_rem = pb
            .accounts
            .iter()
            .find(|a| a.is_active)
            .and_then(|a| a.weekly_remaining_pct);
        let at_hard_floor =
            weekly_rem.is_some_and(|w| w <= conserve_below) && pb.standby_accounts_ready == 0;
        if matches!(pb.routing_status.as_str(), "MODERATE" | "CONSERVE" | "EXHAUSTED") || at_hard_floor
        {
            donor_peers.insert(pb.peer_id.clone());
        }
    }

    let mut open_milestones: std::collections::HashMap<i64, (String, bool)> =
        std::collections::HashMap::new();
    let mut active_milestone_id: Option<i64> = None;
    {
        let mut mstmt = conn.prepare(
            "SELECT id, title, is_active FROM milestones WHERE status = 'open' ORDER BY is_active DESC, id ASC",
        )?;
        for (mid, mtitle, is_act) in mstmt
            .query_map([], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, i64>(2)? != 0,
                ))
            })?
            .filter_map(|r| r.ok())
        {
            if active_milestone_id.is_none() {
                active_milestone_id = Some(mid);
            }
            open_milestones.insert(mid, (mtitle, is_act));
        }
    }

    let mut stmt = conn.prepare(
        "SELECT i.id, i.status, i.priority, i.kind, i.tier, i.owner_peer, i.labels, i.title,
                i.milestone_id, i.updated_at, i.worktree_path
         FROM items i
         LEFT JOIN milestones m ON m.id = i.milestone_id
         WHERE i.status IN ('open', 'in_progress')
           AND (i.milestone_id IS NULL OR m.status = 'open')
           AND NOT EXISTS (
               SELECT 1 FROM item_deps d
               JOIN items b ON b.id = d.blocker_id
               WHERE d.blocked_id = i.id AND b.status NOT IN ('done', 'cancelled')
           )
         ORDER BY i.id ASC",
    )?;
    let rows: Vec<_> = stmt
        .query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, Option<String>>(5)?,
                r.get::<_, String>(6)?,
                r.get::<_, String>(7)?,
                r.get::<_, Option<i64>>(8)?,
                r.get::<_, String>(9)?,
                r.get::<_, Option<String>>(10)?,
            ))
        })?
        .filter_map(|r| r.ok())
        .collect();

    let mut out = Vec::new();
    for (id, status, priority, kind, tier, owner_peer, labels, title, milestone_id, updated_at, worktree_path) in rows {
        if item_is_held(&labels) || item_has_live_work(conn, id) {
            continue;
        }
        if peer_cfg.is_some_and(|p| !p.supports_tier(&tier)) {
            continue;
        }
        let milestone_title = milestone_id
            .and_then(|mid| open_milestones.get(&mid).map(|(t, _)| t.clone()));
        if let Some(mf) = milestone_filter {
            if milestone_title.as_deref().map(|t| !t.eq_ignore_ascii_case(mf)).unwrap_or(true) {
                continue;
            }
        }
        if let Some(pin) = item_pinned_target(&labels) {
            if !item_matches_peer_pin(&pin, peer_id, peer_vendor) {
                continue;
            }
        }
        if item_other_peer_live_worktree_reason(conn, id, peer_id, &status, worktree_path.as_deref())
            .is_some()
        {
            continue;
        }
        let idle_mins = item_last_activity_mins(conn, id, &updated_at, now);
        let claim_kind = match owner_peer.as_deref() {
            None => "unowned".to_string(),
            Some(o) if o == peer_id => "own".to_string(),
            Some(o) => {
                let is_donor = donor_peers.contains(o);
                if status == "open" {
                    if is_donor {
                        "donor_reclaimable".to_string()
                    } else if idle_mins >= CROSS_CLAIM_OPEN_GRACE_MINS {
                        "cross_claim_open".to_string()
                    } else {
                        continue;
                    }
                } else {
                    // status == "in_progress"
                    let threshold = if is_donor {
                        CROSS_CLAIM_IN_PROGRESS_DONOR_IDLE_MINS
                    } else {
                        CROSS_CLAIM_IN_PROGRESS_IDLE_MINS
                    };
                    if idle_mins < threshold {
                        continue;
                    }
                    let latest_cmt: Option<String> = conn
                        .query_row(
                            "SELECT body FROM item_comments WHERE item_id = ?1 ORDER BY id DESC LIMIT 1",
                            params![id],
                            |r| r.get(0),
                        )
                        .optional()
                        .unwrap_or(None);
                    if stalled_item_non_actionable_reason(&title, latest_cmt.as_deref()).is_some() {
                        continue;
                    }
                    "cross_claim_stalled".to_string()
                }
            }
        };
        let payload = item_gpu_payload(&kind, &labels);
        let is_active_milestone = active_milestone_id.is_some() && milestone_id == active_milestone_id;
        out.push(ClaimableWorkItem {
            id,
            status,
            priority,
            kind,
            tier,
            owner_peer,
            milestone_title,
            is_active_milestone,
            gpu_affinity: payload != GpuPayload::None,
            gpu_payload: payload.as_tag().to_string(),
            hw_fits_now: hw_avail.fits_now(payload),
            idle_mins,
            claim_kind,
            title: compact_snippet(ws, &title, 96),
        });
    }

    let rank_claim_kind = |ck: &str| -> u8 {
        match ck {
            "own" => 0,
            "unowned" => 1,
            "donor_reclaimable" => 2,
            "cross_claim_open" => 3,
            "cross_claim_stalled" => 4,
            _ => 5,
        }
    };
    out.sort_by(|a, b| {
        b.is_active_milestone
            .cmp(&a.is_active_milestone)
            .then_with(|| b.hw_fits_now.cmp(&a.hw_fits_now))
            .then_with(|| rank_claim_kind(&a.claim_kind).cmp(&rank_claim_kind(&b.claim_kind)))
            .then_with(|| priority_rank(&a.priority).cmp(&priority_rank(&b.priority)))
            .then_with(|| b.idle_mins.cmp(&a.idle_mins))
            .then_with(|| a.id.cmp(&b.id))
    });
    Ok(out)
}

fn item_is_hard_blocked(labels: &str, latest_comment: Option<&str>) -> bool {
    if item_is_held(labels) {
        return true;
    }
    if parse_item_labels(labels).iter().any(|l| {
        matches!(
            l.as_str(),
            "hard-blocked" | "hard_blocked" | "external-blocked" | "awaiting-operator"
        )
    }) {
        return true;
    }
    if let Some(cmt) = latest_comment {
        let low = cmt.to_ascii_lowercase();
        if low.contains("hard-blocked")
            || low.contains("hard blocked")
            || low.contains("waiting for the community")
            || low.contains("user authorized one attempt only")
            || low.contains("no further paid")
        {
            return true;
        }
    }
    false
}

/// Detect `in_progress` items whose latest comment clearly shows they already landed on the
/// integration/upstream branch or are a sealed duel waiting on symmetric exchange, so they don't
/// pollute `Stalled In-Progress Lanes` for another peer.
pub(crate) fn stalled_item_non_actionable_reason(title: &str, latest_comment: Option<&str>) -> Option<&'static str> {
    let cmt = latest_comment?.to_ascii_lowercase();
    if cmt.contains("landed on ")
        || cmt.contains("landed duel #")
        || cmt.contains("merged onto ")
        || cmt.contains("fast-forward from ")
    {
        return Some("landed");
    }
    let title_low = title.to_ascii_lowercase();
    if (title_low.contains("duel") || cmt.contains("duel") || cmt.contains("symmetric exchange"))
        && cmt.contains("sealed")
        && (cmt.contains("awaiting")
            || cmt.contains("hold private")
            || cmt.contains("until ")
            || cmt.contains("symmetric exchange")
            || cmt.contains("ready for lockstep"))
    {
        return Some("sealed_duel");
    }
    None
}

fn format_milestone_tag(title: Option<&str>, is_active: bool, has_active_milestone: bool) -> String {
    if is_active {
        format!("ms:{} (active)", title.unwrap_or("active"))
    } else if let Some(t) = title {
        if has_active_milestone {
            format!("ms:{t} (other)")
        } else {
            format!("ms:{t}")
        }
    } else {
        "ms:none".to_string()
    }
}

pub(crate) fn compact_snippet(ws: &Workspace, raw: &str, max_chars: usize) -> String {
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

pub(crate) fn priority_rank(p: &str) -> u8 {
    match p.trim().to_ascii_lowercase().as_str() {
        "p0" => 0,
        "p1" => 1,
        "p2" => 2,
        "p3" => 3,
        _ => 4,
    }
}

/// Returns true if any peer currently has an unread scheduling, GPU-idle, or WIP-hygiene poke in inbox.
pub fn has_unread_scheduling_poke(conn: &Connection) -> bool {
    conn.query_row(
        "SELECT COUNT(*) FROM messages
         WHERE acked_at IS NULL
           AND read_at IS NULL
           AND kind = 'alert'
           AND (subject LIKE 'Scheduling poke:%' OR subject LIKE 'GPU idle alert%' OR subject LIKE 'WIP hygiene poke:%')",
        [],
        |r| r.get::<_, i64>(0),
    )
    .unwrap_or(0)
        > 0
}

/// Returns true if `peer_id` currently has an unread scheduling, GPU-idle, or WIP-hygiene poke in inbox.
fn has_unread_scheduling_poke_for_peer(conn: &Connection, peer_id: &str) -> bool {
    conn.query_row(
        "SELECT COUNT(*) FROM messages
         WHERE to_peer = ?1
           AND acked_at IS NULL
           AND read_at IS NULL
           AND kind = 'alert'
           AND (subject LIKE 'Scheduling poke:%' OR subject LIKE 'GPU idle alert%' OR subject LIKE 'WIP hygiene poke:%')",
        params![peer_id],
        |r| r.get::<_, i64>(0),
    )
    .unwrap_or(0)
        > 0
}

const WIP_HYGIENE_COOLDOWN_MINS: i64 = 240;

fn wip_hygiene_poke_last_sent_key(peer_id: &str) -> String {
    format!("schedule.wip_hygiene_poke_last_sent_at.{peer_id}")
}

fn last_wip_hygiene_poke_for_peer(conn: &Connection, peer_id: &str) -> Option<DateTime<Utc>> {
    get_meta(conn, &wip_hygiene_poke_last_sent_key(peer_id))
        .and_then(|s| DateTime::parse_from_rfc3339(&s).ok())
        .map(|dt| dt.with_timezone(&Utc))
}

fn pacing_poke_last_sent_key(peer_id: &str) -> String {
    format!("schedule.pacing_poke_last_sent_at.{peer_id}")
}

fn pacing_surplus_since_key(peer_id: &str) -> String {
    format!("schedule.pacing_surplus_since.{peer_id}")
}

fn last_pacing_poke_for_peer(conn: &Connection, peer_id: &str) -> Option<DateTime<Utc>> {
    get_meta(conn, &pacing_poke_last_sent_key(peer_id))
        .and_then(|s| DateTime::parse_from_rfc3339(&s).ok())
        .map(|dt| dt.with_timezone(&Utc))
}

fn any_per_peer_pacing_poke_recorded(ws: &Workspace, conn: &Connection) -> bool {
    ws.config
        .peers
        .keys()
        .any(|peer_id| last_pacing_poke_for_peer(conn, peer_id).is_some())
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
    build_scheduling_poke_plan_inner(ws, conn, kind, Utc::now(), gpu_idle_mins, true)
}

/// Cache-aware variant for live wall-clock callers that share a captured `Utc::now()` timestamp
/// across planning and dispatch (e.g. `usage::evaluate_gpu_idle_alert`).
pub(crate) fn build_scheduling_poke_plan_cached_at(
    ws: &Workspace,
    conn: &Connection,
    kind: SchedulingPokeKind,
    now: DateTime<Utc>,
    gpu_idle_mins: Option<i64>,
) -> Result<SchedulingPokePlan> {
    build_scheduling_poke_plan_inner(ws, conn, kind, now, gpu_idle_mins, true)
}

pub fn build_scheduling_poke_plan_at(
    ws: &Workspace,
    conn: &Connection,
    kind: SchedulingPokeKind,
    now: DateTime<Utc>,
    gpu_idle_mins: Option<i64>,
) -> Result<SchedulingPokePlan> {
    build_scheduling_poke_plan_inner(ws, conn, kind, now, gpu_idle_mins, false)
}

fn build_scheduling_poke_plan_inner(
    ws: &Workspace,
    conn: &Connection,
    kind: SchedulingPokeKind,
    now: DateTime<Utc>,
    gpu_idle_mins: Option<i64>,
    use_budget_cache: bool,
) -> Result<SchedulingPokePlan> {
    let budget = if use_budget_cache {
        usage::compute_budget_report_cached_at(ws, conn, now)?
    } else {
        usage::compute_budget_report_at(ws, conn, now)?
    };
    let max_wip = ws.config.budget.max_concurrent_wip_per_peer.max(1);
    let min_surplus = ws.config.budget.pacing_poke_min_surplus_pct.max(1.0);
    let conserve_below = ws.config.budget.conserve_below_pct;
    let max_candidates = ws.config.budget.pacing_poke_max_candidates.max(1);
    let (held_hw_locks, running_gpu_jobs) = count_active_gpu_or_hw_work(conn);
    let hw_avail = live_hardware_availability(ws, conn);
    let hw_summary = hw_avail.summary();

    let cutoff_3h = (now - chrono::Duration::hours(3))
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

    // Load all open milestones first so active-milestone items rank cleanly during candidate scan.
    let mut open_milestones: std::collections::HashMap<i64, (String, bool)> =
        std::collections::HashMap::new();
    let mut active_milestone_id: Option<i64> = None;
    let mut active_milestone_title: Option<String> = None;
    {
        let mut mstmt = conn.prepare(
            "SELECT id, title, is_active FROM milestones WHERE status = 'open' ORDER BY is_active DESC, id ASC",
        )?;
        let mrows = mstmt
            .query_map([], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, i64>(2)? != 0,
                ))
            })?
            .filter_map(|r| r.ok())
            .collect::<Vec<_>>();
        for (mid, mtitle, is_act) in mrows {
            if active_milestone_id.is_none() {
                active_milestone_id = Some(mid);
                active_milestone_title = Some(mtitle.clone());
            }
            open_milestones.insert(mid, (mtitle, is_act));
        }
    }

    struct PeerBaseState {
        peer_id: String,
        vendor: String,
        status: String,
        schedule_state: String,
        routing_status: String,
        routing_weight: f64,
        standby_ready: usize,
        standby_exec_bonus: f64,
        target_reserve: f64,
        active_wip: usize,
        in_progress_items: usize,
        running_subagents: i64,
        running_jobs: i64,
        live_exec: usize,
        weekly_rem: Option<f64>,
        account_count: usize,
        aggregate_rem: Option<f64>,
        standby_rem: Option<f64>,
        pace_delta: Option<f64>,
        hours_to_reset: Option<f64>,
        target_pct_per_hr: Option<f64>,
        actual_pct_per_hr: Option<f64>,
        projected_leftover: Option<f64>,
        projected_waste: f64,
        ineligible_reason: Option<String>,
        at_hard_floor: bool,
        is_donor: bool,
        will_outlast_reset: bool,
        urgent_expiring: bool,
        eff_max_wip: usize,
        armed_watches: usize,
        wip_overloaded: bool,
        override_burn_down: bool,
    }

    let mut peer_bases = Vec::new();
    for (peer_id, peer_cfg) in &ws.config.peers {
        let rec = tmux::get_peer_record(conn, peer_id)?;
        let peer_budget = budget.peers.iter().find(|p| &p.peer_id == peer_id);
        let routing_status = peer_budget
            .map(|b| b.routing_status.clone())
            .unwrap_or_else(|| "FULL".to_string());
        let standby_ready = peer_budget.map(|b| b.standby_accounts_ready).unwrap_or(0);
        let active_wip = *budget.cluster.active_wip_by_peer.get(peer_id).unwrap_or(&0);
        let in_progress_items: usize = conn
            .query_row(
                "SELECT COUNT(*) FROM items WHERE owner_peer = ?1 AND status = 'in_progress'",
                params![peer_id],
                |r| r.get::<_, i64>(0),
            )
            .unwrap_or(0)
            .max(0) as usize;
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
        // Detached shell jobs (builds, long quant runs, watchdogs) consume 0 LLM tokens;
        // live LLM execution concurrency is tracked by active subagents only.
        let live_exec = running_subagents.max(0) as usize;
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
        let account_count = peer_budget.map(|b| b.accounts.len()).unwrap_or(1).max(1);
        let aggregate_rem = peer_budget.and_then(|b| b.aggregate_remaining_pct);
        let standby_rem = peer_budget.and_then(|b| {
            let mut sum = 0.0;
            let mut any = false;
            for a in &b.accounts {
                if !a.is_active {
                    if let Some(r) = a.weekly_remaining_pct {
                        sum += r.clamp(0.0, 100.0);
                        any = true;
                    }
                }
            }
            any.then_some((sum * 10.0).round() / 10.0)
        });
        let pool_pacing = peer_budget.and_then(|b| b.pacing.as_ref());
        let pace_delta = pool_pacing
            .and_then(|p| p.pool_pace_delta_pct)
            .or_else(|| active_acc.and_then(|a| a.pace_delta_pct));
        let routing_weight = peer_budget.map(|b| b.routing_weight).unwrap_or(1.0);
        let standby_exec_bonus = peer_budget
            .map(|b| b.execution_bias.standby_bonus)
            .unwrap_or(0.0);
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
                // Detached shell jobs do not consume LLM tokens; 0 tokens in 3h with 0 active
                // subagents means live LLM quota burn is genuinely 0.0%/hr.
                if tokens_3h == 0 && running_subagents == 0 {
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

        // Strictly aligned with budget throttling (`usage.rs` confidence-weighted `routing_status`):
        // only throttled/exhausted/hard-floor peers (MODERATE/CONSERVE/EXHAUSTED or `<= conserve_below`)
        // are DONORs. Do NOT override a `FULL` peer to `donor` on raw `projected_leftover <= -min_surplus`,
        // because early-cycle low-confidence bursts (e.g. Day 1 at 97% with conf=8%) extrapolate noisy 1h
        // rates across ~165h while `usage.rs` explicitly keeps the peer `FULL`.
        let throttle_override = peer_budget.map(|b| b.throttle_override).unwrap_or(false);
        let at_hard_floor =
            !throttle_override && weekly_rem.is_some_and(|w| w <= conserve_below) && standby_ready == 0;
        let is_donor = ineligible_reason.is_none()
            && !throttle_override
            && (matches!(routing_status.as_str(), "MODERATE" | "CONSERVE" | "EXHAUSTED")
                || at_hard_floor);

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

        let armed_watches = crate::watch::armed_watch_count_for_peer(conn, peer_id, now);
        let wip_overloaded = in_progress_items > max_wip;

        // Throttle override keeps the peer `FULL` (keeps receiving tasks/reviews/duels and wakes
        // via `empty_idle_full` if completely asleep), without firing aggressive mid-week surplus
        // pokes when over-burning; burn-down surplus pokes only kick in near reset (<= 24h) or
        // when the peer genuinely has projected surplus (`will_outlast_reset`).
        let override_burn_down =
            throttle_override && hours_to_reset.is_some_and(|h| h <= 24.0);

        peer_bases.push(PeerBaseState {
            peer_id: peer_id.clone(),
            vendor: peer_cfg.vendor.clone(),
            status: rec.status,
            schedule_state: rec.schedule_state,
            routing_status,
            routing_weight,
            standby_ready,
            standby_exec_bonus,
            target_reserve,
            active_wip,
            in_progress_items,
            running_subagents,
            running_jobs,
            live_exec,
            weekly_rem,
            account_count,
            aggregate_rem,
            standby_rem,
            pace_delta,
            hours_to_reset,
            target_pct_per_hr,
            actual_pct_per_hr,
            projected_leftover,
            projected_waste,
            ineligible_reason,
            at_hard_floor,
            is_donor,
            will_outlast_reset,
            urgent_expiring,
            eff_max_wip,
            armed_watches,
            wip_overloaded,
            override_burn_down,
        });
    }

    let donor_peers: Vec<String> = peer_bases
        .iter()
        .filter(|p| p.is_donor)
        .map(|p| p.peer_id.clone())
        .collect();

    // Pre-filter unblocked `open` items from ALL open milestones (+ unmilestoned) before finalizing
    // `watch_covered` so armed watches on a few blocked items NEVER silence `subs < 2` while
    // unwatched ready open work is available for that peer.
    let mut raw_candidates = Vec::new();
    let sql = "SELECT i.id, i.priority, i.kind, i.tier, i.owner_peer, i.labels, i.title, i.body, i.milestone_id, i.updated_at
               FROM items i
               LEFT JOIN milestones m ON m.id = i.milestone_id
               WHERE i.status = 'open'
                 AND (i.milestone_id IS NULL OR m.status = 'open')
                 AND NOT EXISTS (
                     SELECT 1 FROM item_deps d
                     JOIN items b ON b.id = d.blocker_id
                     WHERE d.blocked_id = i.id AND b.status NOT IN ('done', 'cancelled')
                 )
               ORDER BY i.id ASC";

    let mut stmt = conn.prepare(sql)?;
    let rows_iter = stmt
        .query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, Option<String>>(4)?,
                r.get::<_, String>(5)?,
                r.get::<_, String>(6)?,
                r.get::<_, String>(7)?,
                r.get::<_, Option<i64>>(8)?,
                r.get::<_, String>(9)?,
            ))
        })?
        .filter_map(|r| r.ok())
        .collect::<Vec<_>>();

    for (id, priority, item_kind, tier, owner_peer, labels, title, body, milestone_id, updated_at) in rows_iter {
        if item_is_held(&labels) || item_has_live_work(conn, id) {
            continue;
        }
        let pinned_target = item_pinned_target(&labels);
        let donor_owned = owner_peer
            .as_deref()
            .is_some_and(|o| donor_peers.iter().any(|d| d == o));
        let payload = item_gpu_payload(&item_kind, &labels);
        let gpu_affinity = payload != GpuPayload::None;
        let hw_fits_now = hw_avail.fits_now(payload);
        let milestone_title = milestone_id
            .and_then(|mid| open_milestones.get(&mid).map(|(t, _)| t.clone()));
        let is_active_milestone =
            active_milestone_id.is_some() && milestone_id == active_milestone_id;
        let active_worktrees: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM worktrees WHERE item_id = ?1",
                params![id],
                |r| r.get(0),
            )
            .unwrap_or(0);
        let worktree_peers: Vec<String> = if active_worktrees > 0 {
            conn.prepare("SELECT DISTINCT peer_id FROM worktrees WHERE item_id = ?1 ORDER BY peer_id ASC")
                .ok()
                .and_then(|mut s| {
                    s.query_map(params![id], |r| r.get::<_, String>(0))
                        .ok()
                        .map(|rows| rows.filter_map(|r| r.ok()).collect())
                })
                .unwrap_or_default()
        } else {
            Vec::new()
        };
        let idle_mins = item_last_activity_mins(conn, id, &updated_at, now);
        let cross_claimable = owner_peer.is_some()
            && !donor_owned
            && worktree_peers.is_empty()
            && idle_mins >= CROSS_CLAIM_OPEN_GRACE_MINS;
        let latest_cmt: Option<(i64, String, String)> = conn
            .query_row(
                "SELECT id, author, body FROM item_comments WHERE item_id = ?1 ORDER BY id DESC LIMIT 1",
                params![id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()
            .unwrap_or(None);
        let latest_cmt_id = latest_cmt.as_ref().map(|(cid, _, _)| *cid).unwrap_or(0);
        let activity_fp = format!("{updated_at}|{latest_cmt_id}");
        let latest_comment = match latest_cmt {
            Some((_, author, cbody)) => Some(format!("{author}: {}", compact_snippet(ws, &cbody, 150))),
            None if !body.trim().is_empty() => Some(compact_snippet(ws, &body, 140)),
            None => None,
        };

        raw_candidates.push(PokeCandidateItem {
            id,
            priority,
            kind: item_kind,
            tier,
            owner_peer,
            milestone_title,
            is_active_milestone,
            pinned_target,
            gpu_affinity,
            gpu_payload: payload.as_tag().to_string(),
            hw_fits_now,
            donor_owned,
            idle_mins,
            cross_claimable,
            active_worktrees,
            worktree_peers,
            activity_fp,
            title: compact_snippet(ws, &title, 96),
            latest_comment,
        });
    }

    let mut peers = Vec::new();
    for b in peer_bases {
        let watched_items = crate::watch::armed_watched_item_ids_for_peer_at(conn, &b.peer_id, now);
        let peer_cfg = ws.config.peers.get(&b.peer_id);
        let tier_restricted = peer_cfg.is_some_and(|p| p.is_tier_restricted());
        let unwatched_ready_count = raw_candidates
            .iter()
            .filter(|c| candidate_eligible_for_peer(ws, c, &b.peer_id, &b.vendor))
            .filter(|c| !watched_items.contains(&c.id))
            .count();

        // Armed watches only suppress surplus pokes/hints when EITHER:
        // - the peer already has >= 2 real workers running (watches explain why it isn't scaling to 4-6), OR
        // - zero unwatched eligible open items remain for this peer (e.g. genuine release hold / empty backlog).
        // This guarantees 4 watches on specific blocked tickets can NEVER mute `subs=0` while ready open work exists.
        let watch_floor = b.eff_max_wip.min(4);
        let watch_covered = b.armed_watches > 0
            && (b.live_exec + b.armed_watches) >= watch_floor
            && (b.live_exec >= 2 || unwatched_ready_count == 0);

        let empty_idle_full = b.status == "idle"
            && b.running_subagents == 0
            && b.running_jobs == 0
            && b.routing_status == "FULL"
            && !watch_covered;

        let tier_backlog_empty = tier_restricted
            && restricted_peer_lacks_claimable_tier_work(ws, conn, &b.peer_id, now)?;

        let is_surplus = b.ineligible_reason.is_none()
            && !b.is_donor
            && !watch_covered
            && !tier_backlog_empty
            && b.live_exec < b.eff_max_wip
            && (b.will_outlast_reset
                || b.override_burn_down
                || (b.standby_exec_bonus > 0.0 && b.running_subagents == 0)
                || empty_idle_full);

        let mut tags = Vec::new();
        if b.wip_overloaded {
            tags.push(format!("wip_overloaded={}/{}", b.in_progress_items, max_wip));
        } else if b.active_wip >= b.eff_max_wip && b.live_exec < b.eff_max_wip {
            tags.push(format!("parked_wip={}, exec={}", b.active_wip, b.live_exec));
        }
        if b.armed_watches > 0 {
            if !watch_covered && (b.live_exec + b.armed_watches) >= watch_floor {
                tags.push(format!("watches={}; open_ready={unwatched_ready_count}", b.armed_watches));
            } else {
                tags.push(format!("watches={}", b.armed_watches));
            }
        }
        let parked_tag = if tags.is_empty() {
            String::new()
        } else {
            format!(" [{}]", tags.join("; "))
        };

        let (role, note) = if let Some(why) = b.ineligible_reason {
            ("ineligible".to_string(), why)
        } else if b.is_donor {
            let donor_why = if b.routing_status == "EXHAUSTED" {
                "exhausted — non-pinned open items reclaimable".to_string()
            } else if b.at_hard_floor {
                format!(
                    "{} (w={:.2}) — <= {:.0}% hard floor; non-pinned open items reclaimable",
                    b.routing_status, b.routing_weight, conserve_below
                )
            } else {
                format!(
                    "{} (w={:.2}) — over-burning vs {:.0}% reserve target; non-pinned open items reclaimable",
                    b.routing_status, b.routing_weight, b.target_reserve
                )
            };
            ("donor".to_string(), donor_why)
        } else if is_surplus {
            let rate_str = match (b.actual_pct_per_hr, b.target_pct_per_hr) {
                (Some(a), Some(t)) => format!("burn {a:.2}%/h vs {t:.2}%/h target"),
                _ => "idle/under-burning".to_string(),
            };
            let urgent_tag = if b.urgent_expiring { "URGENT <12h reset: " } else { "" };
            let quota_s = format_peer_quota_summary(
                b.weekly_rem,
                b.standby_rem,
                b.aggregate_rem,
                b.account_count,
                b.standby_ready,
                b.projected_leftover,
            );
            let reason = if b.override_burn_down && !b.will_outlast_reset {
                format!(
                    "throttle override active (<24h to reset) — burn down enabled ({quota_s}, {}, wip={}/{}, subs={}, jobs={}){parked_tag}",
                    rate_str, b.active_wip, b.eff_max_wip, b.running_subagents, b.running_jobs
                )
            } else if empty_idle_full && !b.will_outlast_reset {
                format!(
                    "empty-idle FULL ({quota_s}, {}, wip={}/{}, subs=0, jobs=0){parked_tag}",
                    rate_str, b.active_wip, b.eff_max_wip
                )
            } else if let Some(hrs) = b.hours_to_reset {
                format!(
                    "{urgent_tag}will waste above {:.0}% reserve ({quota_s}, {:.1}h to reset, {}, wip={}/{}, subs={}, jobs={}){parked_tag}",
                    b.target_reserve, hrs, rate_str, b.active_wip, b.eff_max_wip, b.running_subagents, b.running_jobs
                )
            } else {
                format!(
                    "spare capacity ({quota_s}, {}, wip={}/{}, subs={}, jobs={}){parked_tag}",
                    rate_str, b.active_wip, b.eff_max_wip, b.running_subagents, b.running_jobs
                )
            };
            ("surplus".to_string(), reason)
        } else {
            (
                "balanced".to_string(),
                format!(
                    "{} (w={:.2}) wip={}/{}, subs={}, jobs={}{parked_tag}",
                    b.routing_status, b.routing_weight, b.active_wip, max_wip, b.running_subagents, b.running_jobs
                ),
            )
        };

        let urgency_bonus = match (b.hours_to_reset, b.projected_leftover) {
            (Some(hrs), Some(left)) if (left >= min_surplus || b.projected_waste >= min_surplus) && hrs <= 12.0 => 15.0,
            (Some(hrs), Some(left)) if (left >= min_surplus || b.projected_waste >= min_surplus) && hrs <= 24.0 => 10.0,
            (Some(hrs), Some(left)) if (left >= min_surplus || b.projected_waste >= min_surplus) && hrs <= 48.0 => 5.0,
            _ => 0.0,
        };
        let standby_bonus = b.standby_exec_bonus;
        let exec_pen = (b.live_exec.min(b.eff_max_wip) as f64 / b.eff_max_wip as f64) * 10.0;
        let parked_pen = (b.active_wip.min(b.eff_max_wip) as f64 / b.eff_max_wip as f64) * 2.0;
        let wip_pen = exec_pen + parked_pen;
        let surplus_score = b.pace_delta.unwrap_or(0.0)
            + (b.projected_leftover.unwrap_or(0.0).max(b.projected_waste) * 0.25).clamp(-10.0, 20.0)
            + urgency_bonus
            + standby_bonus
            - wip_pen;

        peers.push(PeerPacingSnapshot {
            peer_id: b.peer_id,
            vendor: b.vendor,
            status: b.status,
            schedule_state: b.schedule_state,
            routing_status: b.routing_status,
            active_wip: b.active_wip,
            in_progress_items: b.in_progress_items,
            live_exec: b.live_exec,
            max_wip: b.eff_max_wip,
            running_subagents: b.running_subagents,
            running_jobs: b.running_jobs,
            armed_watches: b.armed_watches,
            watch_covered,
            unwatched_ready_count,
            weekly_remaining_pct: b.weekly_rem,
            aggregate_remaining_pct: b.aggregate_rem,
            standby_remaining_pct: b.standby_rem,
            account_count: b.account_count,
            hours_to_reset: b.hours_to_reset,
            pace_delta_pct: b.pace_delta,
            target_pct_per_hr: b.target_pct_per_hr,
            actual_pct_per_hr: b.actual_pct_per_hr,
            projected_leftover_pct: b.projected_leftover,
            standby_accounts_ready: b.standby_ready,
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

    // Pick selector peer: largest pacing surplus (preferring idle/waiting over busy),
    // never choosing an over-burning donor or ineligible peer when any surplus/balanced
    // peer is available. For GPU-idle pokes with no surplus peer, prefer balanced peers
    // before falling back to master.
    let selector_peer = {
        let mut surplus_ranked: Vec<&PeerPacingSnapshot> =
            peers.iter().filter(|p| p.role == "surplus").collect();
        surplus_ranked.sort_by(|a, b| {
            let a_busy = !matches!(a.status.as_str(), "idle" | "waiting");
            let b_busy = !matches!(b.status.as_str(), "idle" | "waiting");
            a_busy
                .cmp(&b_busy)
                .then_with(|| a.running_subagents.cmp(&b.running_subagents))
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
            let mut balanced_ranked: Vec<&PeerPacingSnapshot> =
                peers.iter().filter(|p| p.role == "balanced").collect();
            balanced_ranked.sort_by(|a, b| {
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
            balanced_ranked
                .first()
                .map(|p| p.peer_id.clone())
                .or_else(|| {
                    peers
                        .iter()
                        .find(|p| p.peer_id == ws.config.project.master && p.role != "ineligible")
                        .map(|p| p.peer_id.clone())
                })
                .or_else(|| Some(ws.config.project.master.clone()))
        } else {
            None
        }
    };

    // For pacing pokes, skip items pinned exclusively to a peer/vendor that is NOT in surplus.
    if kind == SchedulingPokeKind::PacingSurplus {
        raw_candidates.retain(|c| {
            let Some(ref pin) = c.pinned_target else {
                return true;
            };
            peers
                .iter()
                .filter(|p| p.role == "surplus")
                .any(|p| item_matches_peer_pin(pin, &p.peer_id, &p.vendor))
        });
    }

    raw_candidates.sort_by(|a, b| {
        let gpu_cmp = if kind == SchedulingPokeKind::GpuIdle {
            b.gpu_affinity
                .cmp(&a.gpu_affinity)
                .then_with(|| b.hw_fits_now.cmp(&a.hw_fits_now))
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
            .then_with(|| b.is_active_milestone.cmp(&a.is_active_milestone))
            .then_with(|| b.hw_fits_now.cmp(&a.hw_fits_now))
            .then_with(|| priority_rank(&a.priority).cmp(&priority_rank(&b.priority)))
            .then_with(|| b_pref.cmp(&a_pref))
            .then_with(|| a.active_worktrees.cmp(&b.active_worktrees))
            .then_with(|| a.id.cmp(&b.id))
    });
    // Keep a generous cross-peer pool so per-peer ownership/recency filtering never gets starved
    // by another peer's items before `render_compact_work_shortlist` selects the highlights.
    raw_candidates.truncate(max_candidates.max(64));

    // Detect stalled `in_progress` items (and idle/unstarted `in_progress` items eligible for
    // safe cross-claiming by another peer: 0 live jobs/subagents/worktrees/deps, idle >= 60m or >= 30m for donor).
    let mut stalled_in_progress = Vec::new();
    let mut stale_landed_items = Vec::new();
    {
        let mut sstmt = conn.prepare(
            "SELECT i.id, i.priority, i.kind, i.tier, i.owner_peer, i.labels, i.title, i.body, i.milestone_id, i.updated_at, i.worktree_path
             FROM items i
             LEFT JOIN milestones m ON m.id = i.milestone_id
             WHERE i.status = 'in_progress'
               AND (i.milestone_id IS NULL OR m.status = 'open')
             ORDER BY i.id ASC",
        )?;
        let srows = sstmt
            .query_map([], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, Option<String>>(4)?,
                    r.get::<_, String>(5)?,
                    r.get::<_, String>(6)?,
                    r.get::<_, String>(7)?,
                    r.get::<_, Option<i64>>(8)?,
                    r.get::<_, String>(9)?,
                    r.get::<_, Option<String>>(10)?,
                ))
            })?
            .filter_map(|r| r.ok())
            .collect::<Vec<_>>();

        for (id, priority, item_kind, item_tier, owner_peer, labels, title, body, milestone_id, updated_at, worktree_path) in srows {
            if item_is_held(&labels) || item_has_live_work(conn, id) {
                continue;
            }
            let latest_cmt: Option<(i64, String, String, String)> = conn
                .query_row(
                    "SELECT id, author, body, created_at FROM item_comments WHERE item_id = ?1 ORDER BY id DESC LIMIT 1",
                    params![id],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                )
                .optional()
                .unwrap_or(None);
            let idle_mins = item_last_activity_mins(conn, id, &updated_at, now);

            let owner_snap = owner_peer
                .as_deref()
                .and_then(|op| peers.iter().find(|p| p.peer_id == op));
            let peer_running_subagents = owner_snap.map(|p| p.running_subagents).unwrap_or(0);
            let peer_running_jobs = owner_snap.map(|p| p.running_jobs).unwrap_or(0);
            let payload = item_gpu_payload(&item_kind, &labels);
            let gpu_affinity = payload != GpuPayload::None;
            let hw_fits_now = hw_avail.fits_now(payload);

            let milestone_title = milestone_id
                .and_then(|mid| open_milestones.get(&mid).map(|(t, _)| t.clone()));
            let is_active_milestone =
                active_milestone_id.is_some() && milestone_id == active_milestone_id;
            let busy_stall_mins = if active_milestone_id.is_some() && !is_active_milestone {
                180
            } else {
                120
            };
            let own_stalled = (peer_running_subagents == 0 && idle_mins >= 10)
                || (peer_running_subagents > 0 && idle_mins >= busy_stall_mins)
                || (kind == SchedulingPokeKind::GpuIdle && gpu_affinity && idle_mins >= 10);

            let donor_owned = owner_peer
                .as_deref()
                .is_some_and(|o| donor_peers.iter().any(|d| d == o));
            let has_open_sql_deps: bool = conn
                .query_row(
                    "SELECT COUNT(*) FROM item_deps d JOIN items b ON b.id = d.blocker_id
                     WHERE d.blocked_id = ?1 AND b.status NOT IN ('done', 'cancelled')",
                    params![id],
                    |r| r.get::<_, i64>(0),
                )
                .unwrap_or(0)
                > 0;
            let has_any_wt = conn
                .query_row(
                    "SELECT COUNT(*) FROM worktrees WHERE item_id = ?1",
                    params![id],
                    |r| r.get::<_, i64>(0),
                )
                .unwrap_or(0)
                > 0
                || worktree_path
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .is_some_and(|p| std::path::Path::new(p).exists());
            let cross_threshold = if donor_owned {
                CROSS_CLAIM_IN_PROGRESS_DONOR_IDLE_MINS
            } else {
                CROSS_CLAIM_IN_PROGRESS_IDLE_MINS
            };
            let cross_claimable = owner_peer.is_some()
                && !has_open_sql_deps
                && !has_any_wt
                && idle_mins >= cross_threshold;

            if !own_stalled && !cross_claimable {
                continue;
            }
            let latest_cmt_id = latest_cmt.as_ref().map(|(cid, _, _, _)| *cid).unwrap_or(0);
            let activity_fp = format!("{updated_at}|{latest_cmt_id}");
            let latest_comment = match latest_cmt {
                Some((_, author, cbody, _)) => Some(format!("{author}: {}", compact_snippet(ws, &cbody, 150))),
                None if !body.trim().is_empty() => Some(compact_snippet(ws, &body, 140)),
                None => None,
            };

            match stalled_item_non_actionable_reason(&title, latest_comment.as_deref()) {
                Some("landed") => {
                    stale_landed_items.push(PokeStaleLandedItem {
                        id,
                        owner_peer,
                        title: compact_snippet(ws, &title, 80),
                    });
                    continue;
                }
                Some("sealed_duel") if kind == SchedulingPokeKind::PacingSurplus => {
                    continue;
                }
                _ => {}
            }

            stalled_in_progress.push(PokeStalledItem {
                id,
                priority,
                kind: item_kind,
                tier: item_tier,
                owner_peer,
                milestone_title,
                is_active_milestone,
                gpu_affinity,
                gpu_payload: payload.as_tag().to_string(),
                hw_fits_now,
                idle_mins,
                peer_running_subagents,
                peer_running_jobs,
                pinned_target: item_pinned_target(&labels),
                donor_owned,
                cross_claimable,
                own_stalled,
                activity_fp,
                title: compact_snippet(ws, &title, 96),
                latest_comment,
            });
        }

        let sel_ref = selector_peer.as_deref();
        stalled_in_progress.sort_by(|a, b| {
            let gpu_cmp = if kind == SchedulingPokeKind::GpuIdle {
                b.gpu_affinity
                    .cmp(&a.gpu_affinity)
                    .then_with(|| b.hw_fits_now.cmp(&a.hw_fits_now))
            } else {
                std::cmp::Ordering::Equal
            };
            let a_sel_owned = sel_ref.is_some() && a.owner_peer.as_deref() == sel_ref;
            let b_sel_owned = sel_ref.is_some() && b.owner_peer.as_deref() == sel_ref;
            gpu_cmp
                .then_with(|| b_sel_owned.cmp(&a_sel_owned))
                .then_with(|| b.is_active_milestone.cmp(&a.is_active_milestone))
                .then_with(|| b.hw_fits_now.cmp(&a.hw_fits_now))
                .then_with(|| priority_rank(&a.priority).cmp(&priority_rank(&b.priority)))
                .then_with(|| b.idle_mins.cmp(&a.idle_mins))
                .then_with(|| a.id.cmp(&b.id))
        });
        stalled_in_progress.truncate(16);
    }

    // Detect orphaned `review` items: `status = 'review'` for >= 30m with 0 open reviews
    // (`pending`/`in_progress`) and 0 open merges (`pending`/`testing`/`approved`). These can
    // silently rot out of active WIP when peers manually park items in `review` or land directly.
    let mut orphaned_review_items = Vec::new();
    {
        let mut rstmt = conn.prepare(
            "SELECT i.id, i.priority, i.tier, i.owner_peer, i.labels, i.title, i.updated_at
             FROM items i
             LEFT JOIN milestones m ON m.id = i.milestone_id
             WHERE i.status = 'review'
               AND (i.milestone_id IS NULL OR m.status = 'open')
               AND NOT EXISTS (
                   SELECT 1 FROM reviews r
                   LEFT JOIN merges rm ON rm.id = r.merge_id
                   WHERE (r.item_id = i.id OR (r.item_id IS NULL AND rm.item_id = i.id))
                     AND r.status IN ('pending', 'in_progress')
               )
               AND NOT EXISTS (
                   SELECT 1 FROM merges mg
                   WHERE mg.item_id = i.id
                     AND mg.status IN ('pending', 'testing', 'approved')
               )
             ORDER BY i.id ASC",
        )?;
        let rrows = rstmt
            .query_map([], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, Option<String>>(3)?,
                    r.get::<_, String>(4)?,
                    r.get::<_, String>(5)?,
                    r.get::<_, String>(6)?,
                ))
            })?
            .filter_map(|r| r.ok())
            .collect::<Vec<_>>();

        for (id, priority, tier, owner_peer, labels, title, updated_at) in rrows {
            if item_is_held(&labels) {
                continue;
            }
            let latest_rev: Option<(i64, String, String)> = conn
                .query_row(
                    "SELECT r.id, r.status, r.updated_at
                     FROM reviews r
                     LEFT JOIN merges rm ON rm.id = r.merge_id
                     WHERE r.item_id = ?1 OR (r.item_id IS NULL AND rm.item_id = ?1)
                     ORDER BY r.id DESC LIMIT 1",
                    params![id],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .optional()
                .unwrap_or(None);
            let mut last_ts = DateTime::parse_from_rfc3339(&updated_at)
                .ok()
                .map(|d| d.with_timezone(&Utc));
            if let Some((_, _, ref rts)) = latest_rev {
                if let Ok(dt) = DateTime::parse_from_rfc3339(rts) {
                    let dt = dt.with_timezone(&Utc);
                    if last_ts.map(|cur| dt > cur).unwrap_or(true) {
                        last_ts = Some(dt);
                    }
                }
            }
            let idle_mins = last_ts.map(|dt| (now - dt).num_minutes().max(0)).unwrap_or(0);
            if idle_mins < 30 {
                continue;
            }
            orphaned_review_items.push(PokeOrphanedReviewItem {
                id,
                priority,
                tier,
                owner_peer,
                idle_mins,
                latest_review: latest_rev.map(|(rid, st, _)| format!("#{rid} {st}")),
                title: compact_snippet(ws, &title, 88),
            });
        }
        let sel_ref = selector_peer.as_deref();
        orphaned_review_items.sort_by(|a, b| {
            let a_sel = sel_ref.is_some() && a.owner_peer.as_deref() == sel_ref;
            let b_sel = sel_ref.is_some() && b.owner_peer.as_deref() == sel_ref;
            b_sel
                .cmp(&a_sel)
                .then_with(|| priority_rank(&a.priority).cmp(&priority_rank(&b.priority)))
                .then_with(|| b.idle_mins.cmp(&a.idle_mins))
                .then_with(|| a.id.cmp(&b.id))
        });
        // Keep the full sorted pool. Per-peer tier/ownership filtering happens in
        // `render_compact_work_shortlist` before the 8-item cap, so a restricted
        // peer still sees a matching later item.
    }

    // Fetch up to 24 blocked items across open milestones (prioritizing selector's own
    // CPU-preparable lanes and active milestone first) so the selector can release cleared
    // blockers OR launch unblocked CPU/design/test prep when open candidates are thin.
    let mut blocked_items = Vec::new();
    let blocked_sql = "SELECT i.id, i.priority, i.tier, i.owner_peer, i.labels, i.title, i.milestone_id, i.updated_at
                       FROM items i
                       LEFT JOIN milestones m ON m.id = i.milestone_id
                       WHERE i.status = 'blocked'
                         AND (i.milestone_id IS NULL OR m.status = 'open')
                       ORDER BY i.id ASC";
    let mut bstmt = conn.prepare(blocked_sql)?;
    let blocked_rows = bstmt
        .query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, Option<String>>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, String>(5)?,
                r.get::<_, Option<i64>>(6)?,
                r.get::<_, String>(7)?,
            ))
        })?
        .filter_map(|r| r.ok())
        .collect::<Vec<_>>();

    for (id, priority, tier, owner_peer, labels, title, milestone_id, updated_at) in blocked_rows {
        let mut dstmt = conn.prepare(
            "SELECT b.id FROM item_deps d JOIN items b ON b.id = d.blocker_id
             WHERE d.blocked_id = ?1 AND b.status NOT IN ('done', 'cancelled') ORDER BY b.id ASC",
        )?;
        let open_sql_deps: Vec<i64> = dstmt
            .query_map(params![id], |r| r.get(0))?
            .filter_map(|r| r.ok())
            .collect();
        let latest_cmt: Option<(i64, String, String)> = conn
            .query_row(
                "SELECT id, author, body FROM item_comments WHERE item_id = ?1 ORDER BY id DESC LIMIT 1",
                params![id],
                |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?)),
            )
            .optional()
            .unwrap_or(None);
        let latest_cmt_id = latest_cmt.as_ref().map(|(cid, _, _)| *cid).unwrap_or(0);
        let activity_fp = format!("{updated_at}|{latest_cmt_id}");
        let latest_comment = latest_cmt
            .map(|(_, a, b)| format!("{a}: {}", compact_snippet(ws, &b, 160)));
        let milestone_title = milestone_id
            .and_then(|mid| open_milestones.get(&mid).map(|(t, _)| t.clone()));
        let is_active_milestone =
            active_milestone_id.is_some() && milestone_id == active_milestone_id;
        let hard_blocked = item_is_hard_blocked(&labels, latest_comment.as_deref());
        let cpu_prep_eligible = open_sql_deps.is_empty() && !hard_blocked;
        blocked_items.push(PokeBlockedItem {
            id,
            priority,
            tier,
            owner_peer,
            milestone_title,
            is_active_milestone,
            open_sql_deps,
            cpu_prep_eligible,
            hard_blocked,
            activity_fp,
            title: compact_snippet(ws, &title, 90),
            latest_comment,
        });
    }
    let sel_ref = selector_peer.as_deref();
    blocked_items.sort_by(|a, b| {
        let a_sel_prep = a.cpu_prep_eligible && sel_ref.is_some() && a.owner_peer.as_deref() == sel_ref;
        let b_sel_prep = b.cpu_prep_eligible && sel_ref.is_some() && b.owner_peer.as_deref() == sel_ref;
        b_sel_prep
            .cmp(&a_sel_prep)
            .then_with(|| b.is_active_milestone.cmp(&a.is_active_milestone))
            .then_with(|| b.cpu_prep_eligible.cmp(&a.cpu_prep_eligible))
            .then_with(|| priority_rank(&a.priority).cmp(&priority_rank(&b.priority)))
            .then_with(|| a.id.cmp(&b.id))
    });
    blocked_items.truncate(24);

    let gpu_avg = budget.cluster.gpu_avg_util_pct;
    let mut plan = SchedulingPokePlan {
        kind,
        selector_peer,
        surplus_peers,
        donor_peers,
        peers,
        active_milestone_title,
        held_hw_locks,
        running_gpu_jobs,
        hw_summary,
        gpu_avg_util_pct: gpu_avg,
        pending_merges: budget.cluster.pending_merges,
        rebase_risk: budget.cluster.rebase_risk,
        stalled_in_progress,
        stale_landed_items,
        orphaned_review_items,
        candidates: raw_candidates,
        blocked_items,
        suggested_items: Vec::new(),
        subject: String::new(),
        body: String::new(),
    };
    render_scheduling_poke_text(ws, conn, &mut plan, now, gpu_idle_mins);
    Ok(plan)
}

/// Render a compact, 1-line-per-item work shortlist (zero 160-char comment spam, zero hard-blocked
/// backlog clutter) tailored to `target_peer`, applying per-peer ownership/live-work filtering,
/// recency demotion for unchanged items recently shown to `target_peer`, and deterministic
/// tie-jitter across equal-rank items. Returns `(markdown, shown_items)` so `dispatch_scheduling_poke`
/// can record only the items actually rendered into the poke message.
fn render_compact_work_shortlist(
    ws: &Workspace,
    plan: &SchedulingPokePlan,
    target_peer: Option<&str>,
    history: &PeerPokeHistory,
    watched_items: &std::collections::HashSet<i64>,
    include_cpu_prep: bool,
) -> (String, Vec<(i64, String)>) {
    let mut out = String::new();
    let mut shown_items: Vec<(i64, String)> = Vec::new();
    let mut record_shown = |id: i64, fp: &str| {
        if !shown_items.iter().any(|(eid, _)| *eid == id) {
            shown_items.push((id, fp.to_string()));
        }
    };
    let has_active_ms = plan.active_milestone_title.is_some();
    let target_peer_str = target_peer.unwrap_or("");
    let target_vendor = target_peer
        .and_then(|pid| ws.config.peers.get(pid))
        .map(|p| p.vendor.as_str())
        .unwrap_or("");

    // 1. Stalled in-progress lanes (own/unowned stalled lanes first, plus cross-claimable
    // idle in_progress items from other peers with 0 live jobs/subagents/worktrees)
    let mut stalled: Vec<&PokeStalledItem> = plan
        .stalled_in_progress
        .iter()
        .filter(|s| !watched_items.contains(&s.id))
        .filter(|s| match target_peer {
            Some(tp) => stalled_eligible_for_peer(ws, s, tp, target_vendor),
            None => s.own_stalled || s.cross_claimable,
        })
        .collect();
    if !stalled.is_empty() {
        stalled.sort_by(|a, b| {
            let a_passed = item_recently_passed(history, a.id, &a.activity_fp);
            let b_passed = item_recently_passed(history, b.id, &b.activity_fp);
            let a_own = target_peer.is_some()
                && (a.owner_peer.is_none() || a.owner_peer.as_deref() == target_peer);
            let b_own = target_peer.is_some()
                && (b.owner_peer.is_none() || b.owner_peer.as_deref() == target_peer);
            a_passed
                .is_some()
                .cmp(&b_passed.is_some())
                .then_with(|| a_passed.cmp(&b_passed))
                .then_with(|| b_own.cmp(&a_own))
                .then_with(|| {
                    if plan.kind == SchedulingPokeKind::GpuIdle {
                        b.gpu_affinity.cmp(&a.gpu_affinity)
                    } else {
                        std::cmp::Ordering::Equal
                    }
                })
                .then_with(|| b.hw_fits_now.cmp(&a.hw_fits_now))
                .then_with(|| b.is_active_milestone.cmp(&a.is_active_milestone))
                .then_with(|| priority_rank(&a.priority).cmp(&priority_rank(&b.priority)))
                .then_with(|| b.idle_mins.cmp(&a.idle_mins))
                .then_with(|| {
                    splitmix64_tie_key(a.id, history.poke_count, target_peer_str).cmp(
                        &splitmix64_tie_key(b.id, history.poke_count, target_peer_str),
                    )
                })
        });
        out.push_str("\n### Stalled In-Progress Lanes\n");
        let show = 3usize;
        for s in stalled.iter().take(show) {
            record_shown(s.id, &s.activity_fp);
            let ms_tag = format_milestone_tag(
                s.milestone_title.as_deref(),
                s.is_active_milestone,
                has_active_ms,
            );
            let mut tags = Vec::new();
            if s.gpu_affinity {
                let p = if s.gpu_payload.is_empty() { "rtx" } else { s.gpu_payload.as_str() };
                if s.hw_fits_now {
                    tags.push(format!("GPU:{p}"));
                } else {
                    tags.push(format!("GPU:{p}:busy"));
                }
            }
            if target_peer.is_some()
                && s.owner_peer.is_some()
                && s.owner_peer.as_deref() != target_peer
                && s.cross_claimable
            {
                tags.push(format!(
                    "cross-claimable from {}, 0 live work",
                    s.owner_peer.as_deref().unwrap_or("-")
                ));
            }
            if item_recently_passed(history, s.id, &s.activity_fp).is_some() {
                tags.push("shown earlier".to_string());
            }
            let tag_str = if tags.is_empty() {
                String::new()
            } else {
                format!(" [{}]", tags.join(", "))
            };
            out.push_str(&format!(
                "- #{} [{}|{}|owner={}|idle={}m]{}: {}\n",
                s.id,
                s.priority,
                ms_tag,
                s.owner_peer.as_deref().unwrap_or("-"),
                s.idle_mins,
                tag_str,
                s.title
            ));
        }
        if stalled.len() > show {
            out.push_str(&format!(
                "  _(+{} more — run `peerswarm item list --claimable` or `--status in_progress`)_\n",
                stalled.len() - show
            ));
        }
    }

    // 2. Orphaned review items (compact 1-line pointers, capped at 3).
    // Filter by the target peer's supported tiers and ownership BEFORE the 8-item cap.
    let mut orphaned_reviews: Vec<&PokeOrphanedReviewItem> = plan
        .orphaned_review_items
        .iter()
        .filter(|o| match target_peer {
            Some(tp) => blocked_or_review_highlight_eligible(
                ws,
                tp,
                &o.tier,
                o.owner_peer.as_deref(),
                &plan.donor_peers,
            ),
            None => true,
        })
        .collect();
    orphaned_reviews.truncate(8);
    if !orphaned_reviews.is_empty() {
        out.push_str("\n### Orphaned Review Items (status=review with 0 open reviews/merges)\n");
        let show = 3usize;
        for o in orphaned_reviews.iter().take(show) {
            out.push_str(&format!(
                "- #{} [{}|owner={}|idle={}m|last_rev={}]: {}\n",
                o.id,
                o.priority,
                o.owner_peer.as_deref().unwrap_or("-"),
                o.idle_mins,
                o.latest_review.as_deref().unwrap_or("none"),
                o.title
            ));
        }
        if orphaned_reviews.len() > show {
            out.push_str(&format!(
                "  _(+{} more — run `peerswarm item list --status review`)_\n",
                orphaned_reviews.len() - show
            ));
        }
    }

    // 3. Top ready open items strictly eligible for this peer (never showing another active peer's
    // owned items or active worktrees; excluding items already parked on an armed wake watch by
    // this peer unless nothing else is available; demoting unchanged items recently shown;
    // rotating ties across pokes)
    let all_eligible_cands: Vec<&PokeCandidateItem> = plan
        .candidates
        .iter()
        .filter(|c| match target_peer {
            Some(tp) => candidate_eligible_for_peer(ws, c, tp, target_vendor),
            None => true,
        })
        .collect();
    let unwatched_cands: Vec<&PokeCandidateItem> = all_eligible_cands
        .iter()
        .copied()
        .filter(|c| !watched_items.contains(&c.id))
        .collect();
    let mut matching_cands: Vec<&PokeCandidateItem> = if !unwatched_cands.is_empty() {
        unwatched_cands
    } else {
        all_eligible_cands
    };
    matching_cands.sort_by(|a, b| {
        let a_passed = item_recently_passed(history, a.id, &a.activity_fp);
        let b_passed = item_recently_passed(history, b.id, &b.activity_fp);
        let a_own = target_peer.is_some()
            && (a.owner_peer.as_deref() == target_peer || a.owner_peer.is_none() || a.donor_owned);
        let b_own = target_peer.is_some()
            && (b.owner_peer.as_deref() == target_peer || b.owner_peer.is_none() || b.donor_owned);
        a_passed
            .is_some()
            .cmp(&b_passed.is_some())
            .then_with(|| a_passed.cmp(&b_passed))
            .then_with(|| {
                if plan.kind == SchedulingPokeKind::GpuIdle {
                    b.gpu_affinity
                        .cmp(&a.gpu_affinity)
                        .then_with(|| b.hw_fits_now.cmp(&a.hw_fits_now))
                } else {
                    std::cmp::Ordering::Equal
                }
            })
            .then_with(|| b.is_active_milestone.cmp(&a.is_active_milestone))
            .then_with(|| b.hw_fits_now.cmp(&a.hw_fits_now))
            .then_with(|| b_own.cmp(&a_own))
            .then_with(|| priority_rank(&a.priority).cmp(&priority_rank(&b.priority)))
            .then_with(|| {
                splitmix64_tie_key(a.id, history.poke_count, target_peer_str).cmp(
                    &splitmix64_tie_key(b.id, history.poke_count, target_peer_str),
                )
            })
    });
    let fresh_matching_count = matching_cands
        .iter()
        .filter(|c| item_recently_passed(history, c.id, &c.activity_fp).is_none())
        .count();
    let all_recently_shown = !matching_cands.is_empty() && fresh_matching_count == 0;
    if !matching_cands.is_empty() {
        if all_recently_shown {
            let master = &ws.config.project.master;
            if target_peer != Some(master.as_str()) {
                out.push_str(&format!(
                    "\n### Ready Open Items (all recently suggested unchanged — consider splitting active work or asking `{master}` for subtasks)\n"
                ));
            } else {
                out.push_str(
                    "\n### Ready Open Items (all recently suggested unchanged — consider splitting active work or creating subtasks)\n",
                );
            }
        } else if let Some(ref act_ms) = plan.active_milestone_title {
            out.push_str(&format!(
                "\n### Ready Open Items (`{act_ms}` highlights; run `peerswarm item list --claimable` for all)\n"
            ));
        } else {
            out.push_str("\n### Ready Open Items (highlights; run `peerswarm item list --claimable` for all)\n");
        }
        let show = 4usize;
        for c in matching_cands.iter().take(show) {
            record_shown(c.id, &c.activity_fp);
            let ms_tag = format_milestone_tag(
                c.milestone_title.as_deref(),
                c.is_active_milestone,
                has_active_ms,
            );
            let mut tags = Vec::new();
            if c.gpu_affinity {
                let p = if c.gpu_payload.is_empty() { "rtx" } else { c.gpu_payload.as_str() };
                tags.push(if c.hw_fits_now {
                    format!("GPU:{p}")
                } else {
                    format!("GPU:{p}:busy")
                });
            }
            if c.donor_owned {
                tags.push(format!(
                    "reclaimable:{}",
                    c.owner_peer.as_deref().unwrap_or("-")
                ));
            } else if target_peer.is_some()
                && c.owner_peer.is_some()
                && c.owner_peer.as_deref() != target_peer
                && c.cross_claimable
            {
                tags.push(format!(
                    "cross-claimable:{}, idle {}m",
                    c.owner_peer.as_deref().unwrap_or("-"),
                    c.idle_mins
                ));
            }
            if item_recently_passed(history, c.id, &c.activity_fp).is_some() {
                tags.push("shown earlier".to_string());
            }
            let tag_str = if tags.is_empty() {
                String::new()
            } else {
                format!(" [{}]", tags.join(", "))
            };
            out.push_str(&format!(
                "- #{} [{}|{}|owner={}]{}: {}\n",
                c.id,
                c.priority,
                ms_tag,
                c.owner_peer.as_deref().unwrap_or("-"),
                tag_str,
                c.title
            ));
        }
        if matching_cands.len() > show {
            out.push_str(&format!(
                "  _(+{} more — run `peerswarm item list --claimable` or `--status open`)_\n",
                matching_cands.len() - show
            ));
        }
    }

    // 4. CPU-preparable work inside blocked lanes (when fresh open backlog is thin & peer has subs=0)
    let cpu_prep_candidates: Vec<&PokeBlockedItem> = if include_cpu_prep
        && fresh_matching_count <= 1
        && plan.peers.iter().any(|p| {
            p.role == "surplus"
                && p.running_subagents == 0
                && target_peer.map_or(true, |tp| p.peer_id == tp)
        }) {
        plan.blocked_items
            .iter()
            .filter(|b| {
                b.cpu_prep_eligible
                    && (target_peer.is_some_and(|s| b.owner_peer.as_deref() == Some(s))
                        || b.owner_peer.is_none())
                    && target_peer
                        .map(|tp| peer_supports_item_tier(ws, tp, &b.tier))
                        .unwrap_or(true)
            })
            .take(3)
            .collect()
    } else {
        Vec::new()
    };
    if !cpu_prep_candidates.is_empty() {
        out.push_str("\n### CPU-Preparable Work Inside Blocked Lanes\n");
        for b in &cpu_prep_candidates {
            record_shown(b.id, &b.activity_fp);
            let ms_tag = format_milestone_tag(
                b.milestone_title.as_deref(),
                b.is_active_milestone,
                has_active_ms,
            );
            out.push_str(&format!(
                "- #{} [{}|{}|owner={}|CPU-prep]: {}\n",
                b.id,
                b.priority,
                ms_tag,
                b.owner_peer.as_deref().unwrap_or("-"),
                b.title
            ));
        }
        out.push_str("  _(Launch 1–3 CPU/design/test/rebase subagents if only GPU/external gates are blocked.)_\n");
    }

    // 5. Checkable blocked items (non-hard-blocked, owned by recipient/unowned/donor when targeted,
    // rotated by recency and capped at 3 lines)
    let mut checkable_blocked: Vec<&PokeBlockedItem> = plan
        .blocked_items
        .iter()
        .filter(|b| {
            !b.hard_blocked
                && match target_peer {
                    Some(tp) => blocked_or_review_highlight_eligible(
                        ws,
                        tp,
                        &b.tier,
                        b.owner_peer.as_deref(),
                        &plan.donor_peers,
                    ),
                    None => true,
                }
        })
        .collect();
    checkable_blocked.sort_by(|a, b| {
        let a_passed = item_recently_passed(history, a.id, &a.activity_fp);
        let b_passed = item_recently_passed(history, b.id, &b.activity_fp);
        let a_own = target_peer.is_some() && a.owner_peer.as_deref() == target_peer;
        let b_own = target_peer.is_some() && b.owner_peer.as_deref() == target_peer;
        a_passed
            .is_some()
            .cmp(&b_passed.is_some())
            .then_with(|| a_passed.cmp(&b_passed))
            .then_with(|| b_own.cmp(&a_own))
            .then_with(|| b.is_active_milestone.cmp(&a.is_active_milestone))
            .then_with(|| b.cpu_prep_eligible.cmp(&a.cpu_prep_eligible))
            .then_with(|| priority_rank(&a.priority).cmp(&priority_rank(&b.priority)))
            .then_with(|| {
                splitmix64_tie_key(a.id, history.poke_count, target_peer_str).cmp(
                    &splitmix64_tie_key(b.id, history.poke_count, target_peer_str),
                )
            })
    });
    if !checkable_blocked.is_empty() {
        out.push_str("\n### Blocked Items Worth Checking\n");
        let show = 3usize;
        for b in checkable_blocked.iter().take(show) {
            record_shown(b.id, &b.activity_fp);
            let ms_tag = format_milestone_tag(
                b.milestone_title.as_deref(),
                b.is_active_milestone,
                has_active_ms,
            );
            let deps = if b.open_sql_deps.is_empty() {
                "no open deps".to_string()
            } else {
                format!("deps={:?}", b.open_sql_deps)
            };
            let shown_tag = if item_recently_passed(history, b.id, &b.activity_fp).is_some() {
                " [shown earlier]"
            } else {
                ""
            };
            out.push_str(&format!(
                "- #{} [{}|{}|owner={}|{}]{}: {}\n",
                b.id,
                b.priority,
                ms_tag,
                b.owner_peer.as_deref().unwrap_or("-"),
                deps,
                shown_tag,
                b.title
            ));
        }
        let remaining = checkable_blocked.len().saturating_sub(show);
        if remaining > 0 {
            out.push_str(&format!(
                "  _(+{remaining} more blocked — run `peerswarm item list --status blocked`)_\n"
            ));
        }
    }

    (out, shown_items)
}

fn format_peer_quota_summary(
    weekly_rem: Option<f64>,
    standby_rem: Option<f64>,
    aggregate_rem: Option<f64>,
    account_count: usize,
    standby_ready: usize,
    projected_excess: Option<f64>,
) -> String {
    let excess_str = projected_excess.map(|e| format!("{e:+.1}% excess"));
    if account_count > 1 {
        let act_s = weekly_rem
            .map(|v| format!("{v:.1}% active"))
            .unwrap_or_else(|| "- active".to_string());
        let sb_s = match standby_rem {
            Some(v) => format!("{v:.1}% standby"),
            None if standby_ready > 0 => format!("{standby_ready} fresh standby"),
            None => "0% standby".to_string(),
        };
        let mut extras = Vec::new();
        if let Some(agg) = aggregate_rem {
            extras.push(format!("pool {agg:.1}%"));
        }
        if let Some(ex) = excess_str {
            extras.push(ex);
        }
        if extras.is_empty() {
            format!("{act_s} + {sb_s}")
        } else {
            format!("{act_s} + {sb_s} ({})", extras.join(", "))
        }
    } else {
        let w = weekly_rem
            .map(|v| format!("{v:.1}% weekly left"))
            .unwrap_or_else(|| "- weekly".to_string());
        match excess_str {
            Some(ex) => format!("{w} ({ex})"),
            None => w,
        }
    }
}

fn render_scheduling_poke_text(
    ws: &Workspace,
    conn: &Connection,
    plan: &mut SchedulingPokePlan,
    now: DateTime<Utc>,
    gpu_idle_mins: Option<i64>,
) {
    let target = plan.selector_peer.as_deref();
    let history = target
        .map(|tp| load_peer_poke_history(conn, tp))
        .unwrap_or_default();
    let watched_items = target
        .map(|tp| crate::watch::armed_watched_item_ids_for_peer_at(conn, tp, now))
        .unwrap_or_default();
    let target_snap = target.and_then(|t| plan.peers.iter().find(|p| p.peer_id == t));

    let stalled_prefix = if plan.stalled_in_progress.is_empty() {
        String::new()
    } else {
        format!("{} stalled WIP, ", plan.stalled_in_progress.len())
    };
    plan.subject = match plan.kind {
        SchedulingPokeKind::GpuIdle => format!(
            "GPU idle alert (scheduling poke): {}m idle ({}{} ready candidates, {} blocked)",
            gpu_idle_mins.unwrap_or(0),
            stalled_prefix,
            plan.candidates.len(),
            plan.blocked_items.len()
        ),
        SchedulingPokeKind::WipHygiene => {
            if let Some(p) = target_snap {
                format!(
                    "WIP hygiene poke: {} has {}/{} in_progress items — submit or park held work",
                    p.peer_id, p.in_progress_items, p.max_wip
                )
            } else {
                "WIP hygiene poke: in_progress items over cap — submit or park held work".to_string()
            }
        }
        SchedulingPokeKind::PacingSurplus | SchedulingPokeKind::Burst => {
            if let Some(p) = target_snap {
                if p.in_progress_items > p.max_wip && plan.kind == SchedulingPokeKind::PacingSurplus {
                    format!(
                        "Scheduling poke (WIP hygiene): {} has {}/{} in_progress items — submit or park held work (subs={}/{})",
                        p.peer_id, p.in_progress_items, p.max_wip, p.running_subagents, p.max_wip
                    )
                } else if p.armed_watches > 0 {
                    format!(
                        "Scheduling poke: {} has surplus quota — advance 1–3 tasks or register watches (subs={}/{}, watches={})",
                        p.peer_id, p.running_subagents, p.max_wip, p.armed_watches
                    )
                } else {
                    format!(
                        "Scheduling poke: {} has surplus quota — advance 1–3 tasks or register watches (subs={}/{})",
                        p.peer_id, p.running_subagents, p.max_wip
                    )
                }
            } else {
                format!(
                    "Scheduling poke: pacing surplus on [{}] ({}{} ready candidates)",
                    if plan.surplus_peers.is_empty() {
                        "none".to_string()
                    } else {
                        plan.surplus_peers.join(",")
                    },
                    stalled_prefix,
                    plan.candidates.len()
                )
            }
        }
    };

    let mut body = String::new();
    let suggested_items;
    match plan.kind {
        SchedulingPokeKind::GpuIdle => {
            body.push_str("### Action Required (GPU idle — do NOT silently ack)\n");
            body.push_str("- **Launch or queue at least one `[GPU]` job now** from the highlights below **or consult the full issue list** (`peerswarm item list --claimable` / `peerswarm item list --status open`) — plus 1–2 parallel end-to-end engineering workers if clean, mergeable work is ready (avoid 1–2m read-only status checks). Unpinned, unstarted items owned by another peer can be cross-claimed with `peerswarm item claim <ID>`.\n");
            body.push_str("- **Idle + watch only if truly blocked across the backlog:** if every `[GPU]` lane across the open issue list is genuinely blocked, it is completely okay to leave worker slots empty — register an explicit wake trigger (`peerswarm watch add --on <resource_queue_le:gpu0:1|item_change:ID[:done]|job_done:ID|merge_queue_le:3|new_ready_item[:label]> [--item ID] --reason \"...\"`) explaining the exact blocker and wait. Do NOT invent synthetic CPU mocks or `SEAL`/receipt loops.\n");

            body.push_str("\n### Reference & Candidates (Appendix)\n");
            body.push_str(&format!(
                "GPUs have been idle **{}m** (avg util={}, hw=[{}], held_hw_locks={}, running_gpu_jobs={}, rebase_risk={}).\n",
                gpu_idle_mins.unwrap_or(0),
                plan.gpu_avg_util_pct
                    .map(|u| format!("{u:.0}%"))
                    .unwrap_or_else(|| "?".to_string()),
                plan.hw_summary,
                plan.held_hw_locks,
                plan.running_gpu_jobs,
                plan.rebase_risk
            ));
            if let Some(p) = target_snap {
                let quota_s = format_peer_quota_summary(
                    p.weekly_remaining_pct,
                    p.standby_remaining_pct,
                    p.aggregate_remaining_pct,
                    p.account_count,
                    p.standby_accounts_ready,
                    p.projected_leftover_pct,
                );
                let hrs = p
                    .hours_to_reset
                    .map(|h| format!(", {h:.1}h to reset"))
                    .unwrap_or_default();
                body.push_str(&format!(
                    "Routed to **`{}`** (`{quota_s}`{hrs}, `subs={}/{}`, `watches={}`).\n",
                    p.peer_id, p.running_subagents, p.max_wip, p.armed_watches
                ));
            }
            let (shortlist, shown) =
                render_compact_work_shortlist(ws, plan, target, &history, &watched_items, false);
            body.push_str(&shortlist);
            if let Some(tp) = target {
                let w_sec = crate::watch::render_active_watches_section(conn, tp, now);
                if !w_sec.is_empty() {
                    body.push('\n');
                    body.push_str(&w_sec);
                }
            }
            suggested_items = shown;
        }
        SchedulingPokeKind::WipHygiene => {
            let (peer_label, in_prog, cap, subs, watches) = match target_snap {
                Some(p) => (
                    p.peer_id.as_str(),
                    p.in_progress_items,
                    p.max_wip,
                    p.running_subagents,
                    p.armed_watches,
                ),
                None => (
                    target.unwrap_or("peer"),
                    0,
                    ws.config.budget.max_concurrent_wip_per_peer.max(1),
                    0,
                    0,
                ),
            };
            body.push_str(&format!(
                "### Action Required (`{peer_label}` WIP overload: **{in_prog}/{cap}** `in_progress` items; `subs={subs}`, `watches={watches}`)\n"
            ));
            body.push_str(&format!(
                "- **Bring `in_progress` down to `<= {cap}` before starting or splitting any new tickets.** Do **NOT** add extra synthetic CPU mocks, `SEAL`/checksum/receipt loops, or repeat verification commits to held/frozen branches.\n"
            ));
            body.push_str(
                "- **Finish or park each excess item:**\n  1. Submit genuinely ready, single-ticket branches for review/merge (`peerswarm merge submit` / `peerswarm review request`), or close already-landed items.\n  2. Park held, release-frozen, or hardware-blocked items back to `open` or `blocked` (`peerswarm item update <ID> --status blocked`) and register a wake watch (`peerswarm watch add --on <item_change:ID[:done]|resource_queue_le:gpu0:1|merge_queue_le:3> --item <ID> --reason \"...\"`) so they wake you automatically when unblocked.\n",
            );
            body.push_str(
                "- **Idle + armed watches is completely fine** when clean mergeable work is blocked — idle beats unmergeable churn. Keep each branch scoped to one reviewable ticket off `origin/dev` (never stack unrelated tickets) and spawn fresh subagents per task rather than recycling multi-day threads.\n",
            );
            if let Some(tp) = target {
                if let Ok(mut stmt) = conn.prepare(
                    "SELECT i.id, i.priority, COALESCE(m.title, '-'), i.updated_at, i.title
                     FROM items i
                     LEFT JOIN milestones m ON m.id = i.milestone_id
                     WHERE i.owner_peer = ?1 AND i.status = 'in_progress'
                     ORDER BY i.updated_at ASC
                     LIMIT 10",
                ) {
                    let rows: Vec<(i64, String, String, String, String)> = stmt
                        .query_map(params![tp], |r| {
                            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
                        })
                        .ok()
                        .map(|it| it.filter_map(|r| r.ok()).collect())
                        .unwrap_or_default();
                    if !rows.is_empty() {
                        body.push_str(&format!("\n### Your Oldest `in_progress` Items ({in_prog} total)\n"));
                        for (id, prio, ms, upd, title) in &rows {
                            let short_upd = upd.get(..16).unwrap_or(upd);
                            body.push_str(&format!(
                                "- #{id} [{prio}|ms:{ms}|upd:{short_upd}]: {}\n",
                                compact_snippet(ws, title, 88)
                            ));
                        }
                        if in_prog > rows.len() {
                            body.push_str(&format!(
                                "  _(+{} more — run `peerswarm item list --owner {tp} --status in_progress`)_\n",
                                in_prog - rows.len()
                            ));
                        }
                    }
                }
                let w_sec = crate::watch::render_active_watches_section(conn, tp, now);
                if !w_sec.is_empty() {
                    body.push('\n');
                    body.push_str(&w_sec);
                }
            }
            suggested_items = Vec::new();
        }
        SchedulingPokeKind::PacingSurplus | SchedulingPokeKind::Burst => {
            // 1. Short, direct action requirement right up front (before any telemetry/warnings)
            let wip_overloaded = target_snap.is_some_and(|p| p.in_progress_items > p.max_wip);
            let wip_saturated_idle = target_snap.is_some_and(|p| {
                !wip_overloaded && p.in_progress_items >= p.max_wip && p.live_exec < p.max_wip
            });
            if let Some(p) = target_snap {
                if wip_overloaded && plan.kind == SchedulingPokeKind::PacingSurplus {
                    body.push_str(&format!(
                        "### Action Required (`{}` WIP overload: **{}/{}** `in_progress`; `subs={}/{}`, `watches={}`)\n",
                        p.peer_id, p.in_progress_items, p.max_wip, p.running_subagents, p.max_wip, p.armed_watches
                    ));
                    body.push_str(&format!(
                        "- **Bring `in_progress` down to `<= {}` before claiming or splitting any new tickets:** submit genuinely ready single-ticket PRs for review/merge, OR park held/blocked items back to `open`/`blocked` with `peerswarm watch add --on <trigger> --item <ID> --reason \"...\"`.\n",
                        p.max_wip
                    ));
                } else {
                    let cap = p.max_wip as i64;
                    let target_workers = if p.running_subagents == 0 {
                        cap.min(3)
                    } else {
                        (p.running_subagents + 2).min(cap)
                    };
                    let need = (target_workers - p.running_subagents).clamp(1, 3);
                    body.push_str(&format!(
                        "### Action Required (`{}`: `subs={}/{}`, `in_progress={}/{}`, `watches={}` -> launch **{need}** independent worker(s) now)\n",
                        p.peer_id, p.running_subagents, p.max_wip, p.in_progress_items, p.max_wip, p.armed_watches
                    ));
                    if wip_saturated_idle {
                        body.push_str(&format!(
                            "- **Free stalled WIP slots first (`{}/{}` `in_progress`, only `{}` live worker/job):** `in_progress` is strictly for tickets with an active subagent or running job — do **NOT** treat parked/watched `in_progress` tickets as full capacity. Move GPU-waiting, watch-waiting, or slice-landed tickets back to `open` (`peerswarm item update <ID> --status open` — preserves owner, branch, and watches) or `review`/`blocked`/`done` first, then launch workers.\n",
                            p.in_progress_items, p.max_wip, p.live_exec
                        ));
                    }
                    body.push_str("- **Launch 1–3 fresh end-to-end engineering workers:** pick independent, mergeable work from the highlights below **or consult the full issue list** (`peerswarm item list --claimable` / `--status open`) — don't stop at the 4 lines below.\n");
                    if ws
                        .config
                        .peers
                        .get(&p.peer_id)
                        .is_some_and(|cfg| cfg.is_tier_restricted())
                    {
                        let tiers = ws.config.peers[&p.peer_id]
                            .effective_supported_tiers()
                            .join(", ");
                        body.push_str(&format!(
                            "- **TIER-RESTRICTED (`[{tiers}]` only):** ONLY claim or spawn work on `tier={tiers}` items. Never claim `standard` or `premium` tickets.\n"
                        ));
                    }
                    body.push_str("- **Cross-claim unstarted items freely:** claim unpinned idle `open` (>=30m or donor) or idle `in_progress` (>=60m, 0 live jobs/subagents/worktrees) via `peerswarm item claim <ID>` (guarded automatically; notifies prior owner).\n");
                    body.push_str("- **Idle + watch only if the open backlog is blocked:** **It is 100% okay to launch 0 new workers** *only* when no clean unblocked work exists across the open issue list — register `peerswarm watch add --on <trigger> [--item ID] --reason \"...\"` instead of parking blocked tickets while ready work is open.\n");
                }
            } else {
                body.push_str("### Action Required (launch **1–3 independent workers** now)\n");
                body.push_str("- **Launch 1–3 fresh end-to-end engineering workers:** pick independent, mergeable work from the highlights below **or consult the full issue list** (`peerswarm item list --claimable` / `--status open`); cross-claim unstarted unpinned items via `peerswarm item claim <ID>`.\n");
                body.push_str("- **Idle + watch only if the open backlog is blocked:** **It is 100% okay to launch 0 new workers** *only* when no clean unblocked work exists across the open issue list (`peerswarm watch add --on ... --reason \"...\"`).\n");
            }
            body.push_str("- **No busywork / clean PRs:** keep `in_progress <= max_wip` for live workers/jobs only (park paused/watched/landed items to `open`/`review`/`done` to free slots); no synthetic mocks, `SEAL` loops, and **do NOT spawn 1–2m read-only** probes; 1 ticket/branch off `origin/dev`.\n");
            let master = &ws.config.project.master;
            if target != Some(master.as_str()) && !wip_overloaded {
                body.push_str(&format!(
                    "- **If clean open work across the full issue list is genuinely empty**, register a `watch` (or ask `{master}` for 2–3 subtasks) and wait.\n"
                ));
            }

            // 2. Reference context & candidate shortlist as a clean appendix below the action block
            body.push_str("\n### Reference & Candidates (Appendix)\n");
            if let Some(p) = target_snap {
                let quota_s = format_peer_quota_summary(
                    p.weekly_remaining_pct,
                    p.standby_remaining_pct,
                    p.aggregate_remaining_pct,
                    p.account_count,
                    p.standby_accounts_ready,
                    p.projected_leftover_pct,
                );
                let rate_str = match (p.actual_pct_per_hr, p.target_pct_per_hr) {
                    (Some(a), Some(t)) => format!("burn {a:.2}/{t:.2}%/h"),
                    _ => String::new(),
                };
                let urgent_tag = if p.note.contains("URGENT <12h reset") {
                    " (**URGENT <12h reset**)"
                } else {
                    ""
                };
                let rate_sep = if rate_str.is_empty() {
                    String::new()
                } else {
                    format!(", {rate_str}")
                };
                body.push_str(&format!(
                    "Pacing surplus on **`{}`**{urgent_tag}: `{quota_s}`{rate_sep}, `subs={}/{}`, `watches={}` | HW: `{}`.\n",
                    p.peer_id, p.running_subagents, p.max_wip, p.armed_watches, plan.hw_summary
                ));
            } else {
                body.push_str(&format!(
                    "Pacing surplus across `[{}]` | HW: `{}`.\n",
                    plan.surplus_peers.join(", "),
                    plan.hw_summary
                ));
            }
            if plan.rebase_risk == "high" {
                body.push_str(&format!(
                    "Note — **High merge queue (`{}` pending, `rebase_risk=high`)**: prefer non-overlapping independent implementation/test work or merge reviews (`peerswarm merge list`) before opening conflicting branches; only pause and register a `watch` if `dev` is actually frozen.\n",
                    plan.pending_merges
                ));
            }
            if !plan.donor_peers.is_empty() {
                let donors: Vec<String> = plan
                    .peers
                    .iter()
                    .filter(|p| p.role == "donor")
                    .map(|p| format!("`{}` [{}]", p.peer_id, p.routing_status))
                    .collect();
                if !donors.is_empty() {
                    body.push_str(&format!(
                        "Throttled peers (non-pinned open items reclaimable): {}.\n",
                        donors.join(", ")
                    ));
                }
            }

            let (shortlist, shown) =
                render_compact_work_shortlist(ws, plan, target, &history, &watched_items, true);
            body.push_str(&shortlist);
            if let Some(tp) = target {
                let w_sec = crate::watch::render_active_watches_section(conn, tp, now);
                if !w_sec.is_empty() {
                    body.push('\n');
                    body.push_str(&w_sec);
                }
            }
            suggested_items = shown;
        }
    }

    plan.suggested_items = suggested_items;
    plan.body = body;
}

#[derive(Debug, Clone, Serialize)]
pub struct SoftPacingItem {
    pub id: i64,
    pub priority: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub milestone: Option<String>,
    pub is_active_milestone: bool,
    pub hw_tag: String,
    pub hw_fits_now: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub idle_mins: Option<i64>,
    pub title: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct SoftPacingHint {
    pub peer_id: String,
    pub role: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub weekly_remaining_pct: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub aggregate_remaining_pct: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub standby_remaining_pct: Option<f64>,
    pub account_count: usize,
    pub standby_accounts_ready: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub projected_leftover_pct: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hours_to_reset: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub actual_pct_per_hr: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_pct_per_hr: Option<f64>,
    pub running_subagents: i64,
    pub max_wip: usize,
    #[serde(default)]
    pub in_progress_items: usize,
    #[serde(default)]
    pub armed_watches: usize,
    #[serde(default)]
    pub wip_overloaded: bool,
    pub hw_summary: String,
    pub stalled: Vec<SoftPacingItem>,
    pub candidates: Vec<SoftPacingItem>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub cpu_prep: Vec<SoftPacingItem>,
    pub guidance: String,
}

fn hw_tag_for_payload(gpu_affinity: bool, gpu_payload: &str) -> &'static str {
    if !gpu_affinity {
        return "CPU";
    }
    match gpu_payload {
        "2rtx" => "2RTX",
        "sparks" => "SPARKS",
        _ => "RTX",
    }
}

/// Build a compact soft pacing hint for `peer_id` suitable for piggybacking on `mail inbox` and
/// `peerswarm wait`. Returns `Ok(None)` unless `peer_id` currently has `SURPLUS` LLM headroom
/// (`running_subagents < eff_max_wip` and under-burning vs reserve) and at least one actionable
/// stalled/ready item exists.
pub fn build_soft_pacing_hint(
    ws: &Workspace,
    conn: &Connection,
    peer_id: &str,
) -> Result<Option<SoftPacingHint>> {
    build_soft_pacing_hint_inner(ws, conn, peer_id, Utc::now(), false, true)
}

pub fn build_soft_pacing_hint_at(
    ws: &Workspace,
    conn: &Connection,
    peer_id: &str,
    now: DateTime<Utc>,
) -> Result<Option<SoftPacingHint>> {
    build_soft_pacing_hint_inner(ws, conn, peer_id, now, false, false)
}

fn build_soft_pacing_hint_inner(
    ws: &Workspace,
    conn: &Connection,
    peer_id: &str,
    now: DateTime<Utc>,
    allow_full_with_free_slots: bool,
    use_budget_cache: bool,
) -> Result<Option<SoftPacingHint>> {
    let Some(peer_cfg) = ws.config.peers.get(peer_id) else {
        return Ok(None);
    };
    let plan = build_scheduling_poke_plan_inner(
        ws,
        conn,
        SchedulingPokeKind::PacingSurplus,
        now,
        None,
        use_budget_cache,
    )?;
    let Some(peer_snap) = plan.peers.iter().find(|p| p.peer_id == peer_id) else {
        return Ok(None);
    };
    let wip_overloaded = peer_snap.in_progress_items > peer_snap.max_wip;
    if wip_overloaded {
        return Ok(Some(SoftPacingHint {
            peer_id: peer_id.to_string(),
            role: "wip_overload".to_string(),
            weekly_remaining_pct: peer_snap.weekly_remaining_pct,
            aggregate_remaining_pct: peer_snap.aggregate_remaining_pct,
            standby_remaining_pct: peer_snap.standby_remaining_pct,
            account_count: peer_snap.account_count,
            standby_accounts_ready: peer_snap.standby_accounts_ready,
            projected_leftover_pct: peer_snap.projected_leftover_pct,
            hours_to_reset: peer_snap.hours_to_reset,
            actual_pct_per_hr: peer_snap.actual_pct_per_hr,
            target_pct_per_hr: peer_snap.target_pct_per_hr,
            running_subagents: peer_snap.running_subagents,
            max_wip: peer_snap.max_wip,
            in_progress_items: peer_snap.in_progress_items,
            armed_watches: peer_snap.armed_watches,
            wip_overloaded: true,
            hw_summary: plan.hw_summary,
            stalled: Vec::new(),
            candidates: Vec::new(),
            cpu_prep: Vec::new(),
            guidance: format!(
                "WIP overloaded ({}/{} in_progress) — submit ready single-ticket PRs or park held/blocked items back to open/blocked with `peerswarm watch add`; do NOT start new tickets or synthetic CPU/SEAL churn.",
                peer_snap.in_progress_items, peer_snap.max_wip
            ),
        }));
    }
    if peer_snap.watch_covered {
        return Ok(None);
    }
    let empty_full = peer_snap.role != "donor"
        && peer_snap.role != "ineligible"
        && peer_snap.routing_status == "FULL"
        && peer_snap.schedule_state == "active"
        && peer_snap.running_subagents == 0
        && peer_snap.running_jobs == 0;
    let eligible = peer_snap.role == "surplus"
        || empty_full
        || (allow_full_with_free_slots
            && peer_snap.routing_status == "FULL"
            && peer_snap.schedule_state == "active"
            && (peer_snap.running_subagents.max(0) as usize) < peer_snap.max_wip);
    if !eligible {
        return Ok(None);
    }

    let hw = live_hardware_availability(ws, conn);
    let rtx_idle = hw.rtx_total > 0 && hw.rtx_free > 0;
    let history = load_peer_poke_history(conn, peer_id);
    let watched_items = crate::watch::armed_watched_item_ids_for_peer_at(conn, peer_id, now);

    let mut stalled_src: Vec<&PokeStalledItem> = plan
        .stalled_in_progress
        .iter()
        .filter(|s| !watched_items.contains(&s.id) && stalled_eligible_for_peer(ws, s, peer_id, &peer_cfg.vendor))
        .collect();
    stalled_src.sort_by(|a, b| {
        let a_passed = item_recently_passed(&history, a.id, &a.activity_fp);
        let b_passed = item_recently_passed(&history, b.id, &b.activity_fp);
        let a_own = a.owner_peer.is_none() || a.owner_peer.as_deref() == Some(peer_id);
        let b_own = b.owner_peer.is_none() || b.owner_peer.as_deref() == Some(peer_id);
        a_passed
            .is_some()
            .cmp(&b_passed.is_some())
            .then_with(|| a_passed.cmp(&b_passed))
            .then_with(|| b_own.cmp(&a_own))
            .then_with(|| b.hw_fits_now.cmp(&a.hw_fits_now))
            .then_with(|| {
                if rtx_idle {
                    b.gpu_affinity.cmp(&a.gpu_affinity)
                } else {
                    std::cmp::Ordering::Equal
                }
            })
            .then_with(|| b.is_active_milestone.cmp(&a.is_active_milestone))
            .then_with(|| priority_rank(&a.priority).cmp(&priority_rank(&b.priority)))
            .then_with(|| b.idle_mins.cmp(&a.idle_mins))
            .then_with(|| {
                splitmix64_tie_key(a.id, history.poke_count, peer_id)
                    .cmp(&splitmix64_tie_key(b.id, history.poke_count, peer_id))
            })
    });
    let stalled: Vec<SoftPacingItem> = stalled_src
        .into_iter()
        .take(2)
        .map(|s| SoftPacingItem {
            id: s.id,
            priority: s.priority.clone(),
            milestone: s.milestone_title.clone(),
            is_active_milestone: s.is_active_milestone,
            hw_tag: hw_tag_for_payload(s.gpu_affinity, &s.gpu_payload).to_string(),
            hw_fits_now: s.hw_fits_now,
            idle_mins: Some(s.idle_mins),
            title: s.title.clone(),
        })
        .collect();

    let all_cand_src: Vec<&PokeCandidateItem> = plan
        .candidates
        .iter()
        .filter(|c| candidate_eligible_for_peer(ws, c, peer_id, &peer_cfg.vendor))
        .collect();
    let unwatched_cand_src: Vec<&PokeCandidateItem> = all_cand_src
        .iter()
        .copied()
        .filter(|c| !watched_items.contains(&c.id))
        .collect();
    let mut cand_src: Vec<&PokeCandidateItem> = if !unwatched_cand_src.is_empty() {
        unwatched_cand_src
    } else {
        all_cand_src
    };
    cand_src.sort_by(|a, b| {
        let a_passed = item_recently_passed(&history, a.id, &a.activity_fp);
        let b_passed = item_recently_passed(&history, b.id, &b.activity_fp);
        let a_self_or_free = a.owner_peer.is_none()
            || a.owner_peer.as_deref() == Some(peer_id)
            || a.donor_owned;
        let b_self_or_free = b.owner_peer.is_none()
            || b.owner_peer.as_deref() == Some(peer_id)
            || b.donor_owned;
        a_passed
            .is_some()
            .cmp(&b_passed.is_some())
            .then_with(|| a_passed.cmp(&b_passed))
            .then_with(|| b.hw_fits_now.cmp(&a.hw_fits_now))
            .then_with(|| {
                if rtx_idle {
                    b.gpu_affinity.cmp(&a.gpu_affinity)
                } else {
                    std::cmp::Ordering::Equal
                }
            })
            .then_with(|| b.is_active_milestone.cmp(&a.is_active_milestone))
            .then_with(|| priority_rank(&a.priority).cmp(&priority_rank(&b.priority)))
            .then_with(|| b_self_or_free.cmp(&a_self_or_free))
            .then_with(|| a.active_worktrees.cmp(&b.active_worktrees))
            .then_with(|| {
                splitmix64_tie_key(a.id, history.poke_count, peer_id)
                    .cmp(&splitmix64_tie_key(b.id, history.poke_count, peer_id))
            })
    });
    let candidates: Vec<SoftPacingItem> = cand_src
        .into_iter()
        .take(3)
        .map(|c| SoftPacingItem {
            id: c.id,
            priority: c.priority.clone(),
            milestone: c.milestone_title.clone(),
            is_active_milestone: c.is_active_milestone,
            hw_tag: hw_tag_for_payload(c.gpu_affinity, &c.gpu_payload).to_string(),
            hw_fits_now: c.hw_fits_now,
            idle_mins: None,
            title: c.title.clone(),
        })
        .collect();

    let cpu_prep: Vec<SoftPacingItem> = if (peer_snap.role == "surplus" || empty_full)
        && stalled.is_empty()
        && candidates.len() <= 1
    {
        let mut own_prep: Vec<&PokeBlockedItem> = plan
            .blocked_items
            .iter()
            .filter(|b| {
                b.cpu_prep_eligible
                    && b.owner_peer.as_deref() == Some(peer_id)
                    && peer_supports_item_tier(ws, peer_id, &b.tier)
            })
            .collect();
        if own_prep.is_empty() {
            own_prep = plan
                .blocked_items
                .iter()
                .filter(|b| {
                    b.cpu_prep_eligible
                        && b.owner_peer.is_none()
                        && peer_supports_item_tier(ws, peer_id, &b.tier)
                })
                .collect();
        }
        own_prep
            .into_iter()
            .take(2)
            .map(|b| SoftPacingItem {
                id: b.id,
                priority: b.priority.clone(),
                milestone: b.milestone_title.clone(),
                is_active_milestone: b.is_active_milestone,
                hw_tag: "CPU-prep".to_string(),
                hw_fits_now: true,
                idle_mins: None,
                title: b.title.clone(),
            })
            .collect()
    } else {
        Vec::new()
    };

    if stalled.is_empty() && candidates.is_empty() && cpu_prep.is_empty() {
        return Ok(None);
    }

    let wip_saturated_idle =
        peer_snap.in_progress_items >= peer_snap.max_wip && peer_snap.live_exec < peer_snap.max_wip;
    let mut guidance = if wip_saturated_idle {
        format!(
            "WIP slots are full ({}/{}) with only {} live worker(s)/job(s) — park paused/watch-waiting/slice-landed `in_progress` items back to `open` (`peerswarm item update <ID> --status open`, keeps owner/watches) to free slots, then launch 1–3 clean single-ticket workers from picks below or `peerswarm item list --claimable` (no synthetic CPU/SEAL busywork).",
            peer_snap.in_progress_items, peer_snap.max_wip, peer_snap.live_exec
        )
    } else if !cpu_prep.is_empty() && candidates.len() <= 1 {
        "Open backlog is thin — advance 1–3 clean mergeable tasks (or consult `peerswarm item list --claimable`; cross-claiming unstarted items is allowed; park watch-waiting `in_progress` items back to `open` to keep WIP slots free), OR register `peerswarm watch add` if no clean work exists across the backlog (no synthetic CPU/SEAL busywork).".to_string()
    } else {
        "Launch 1–3 clean, single-ticket workers from picks below or `peerswarm item list --claimable` (cross-claiming unstarted/idle items is allowed; park watch-waiting `in_progress` items back to `open` to keep WIP slots free) — only stay idle + register `peerswarm watch add` if no clean unblocked work exists across the open backlog (no synthetic CPU/SEAL busywork).".to_string()
    };
    if peer_cfg.is_tier_restricted() {
        guidance.push_str(&format!(
            " TIER-RESTRICTED ([{}] only): ONLY claim items matching your supported tiers.",
            peer_cfg.effective_supported_tiers().join(", ")
        ));
    }

    Ok(Some(SoftPacingHint {
        peer_id: peer_id.to_string(),
        role: peer_snap.role.clone(),
        weekly_remaining_pct: peer_snap.weekly_remaining_pct,
        aggregate_remaining_pct: peer_snap.aggregate_remaining_pct,
        standby_remaining_pct: peer_snap.standby_remaining_pct,
        account_count: peer_snap.account_count,
        standby_accounts_ready: peer_snap.standby_accounts_ready,
        projected_leftover_pct: peer_snap.projected_leftover_pct,
        hours_to_reset: peer_snap.hours_to_reset,
        actual_pct_per_hr: peer_snap.actual_pct_per_hr,
        target_pct_per_hr: peer_snap.target_pct_per_hr,
        running_subagents: peer_snap.running_subagents,
        max_wip: peer_snap.max_wip,
        in_progress_items: peer_snap.in_progress_items,
        armed_watches: peer_snap.armed_watches,
        wip_overloaded: false,
        hw_summary: plan.hw_summary,
        stalled,
        candidates,
        cpu_prep,
        guidance,
    }))
}

pub fn format_soft_pacing_hint(hint: &SoftPacingHint) -> String {
    let mut meta = Vec::new();
    if hint.account_count > 1 || hint.weekly_remaining_pct.is_some() {
        meta.push(format_peer_quota_summary(
            hint.weekly_remaining_pct,
            hint.standby_remaining_pct,
            hint.aggregate_remaining_pct,
            hint.account_count,
            hint.standby_accounts_ready,
            hint.projected_leftover_pct,
        ));
    }
    if let (Some(a), Some(t)) = (hint.actual_pct_per_hr, hint.target_pct_per_hr) {
        meta.push(format!("burn {a:.2}/{t:.2}%/h"));
    }
    meta.push(format!("subs={}/{}", hint.running_subagents, hint.max_wip));

    let mut out = format!(
        "[pacing] {} is {} ({} | HW: {})\n  {}\n",
        hint.peer_id,
        hint.role.to_ascii_uppercase(),
        meta.join(", "),
        hint.hw_summary,
        hint.guidance
    );

    let fmt_item = |it: &SoftPacingItem| {
        let ms = it
            .milestone
            .as_deref()
            .map(|m| if it.is_active_milestone { format!("|{m}") } else { format!("|{m}:other") })
            .unwrap_or_default();
        let hw = if it.hw_fits_now {
            it.hw_tag.clone()
        } else {
            format!("{}:busy", it.hw_tag)
        };
        let idle = it
            .idle_mins
            .map(|m| {
                if m >= 120 {
                    format!(" (idle {}h)", m / 60)
                } else {
                    format!(" (idle {m}m)")
                }
            })
            .unwrap_or_default();
        format!("#{} [{}{}|{}] {}{}", it.id, it.priority, ms, hw, it.title, idle)
    };

    for (idx, it) in hint.stalled.iter().enumerate() {
        let prefix = if idx == 0 { "  stalled: " } else { "           " };
        out.push_str(&format!("{prefix}{}\n", fmt_item(it)));
    }
    for (idx, it) in hint.candidates.iter().enumerate() {
        let prefix = if idx == 0 { "  ready:   " } else { "           " };
        out.push_str(&format!("{prefix}{}\n", fmt_item(it)));
    }
    for (idx, it) in hint.cpu_prep.iter().enumerate() {
        let prefix = if idx == 0 { "  cpu-prep:" } else { "           " };
        out.push_str(&format!("{prefix} {}\n", fmt_item(it)));
    }
    out.trim_end().to_string()
}

/// Compact single-line pacing suffix appended to idle subagent-completion wakeups so tmux
/// `type_line_in_pane` submits cleanly without long multiline paste delays.
pub fn format_compact_wakeup_pacing_suffix(hint: &SoftPacingHint) -> String {
    if hint.wip_overloaded {
        return format!(
            "[pacing: {} wip={}/{} OVERLOADED (subs={}) | submit ready PRs or park held items to open/blocked with `peerswarm watch add`; no new tickets or CPU/SEAL churn]",
            hint.peer_id,
            hint.in_progress_items,
            hint.max_wip,
            hint.running_subagents,
        );
    }
    let mut picks = Vec::new();
    for it in hint.stalled.iter().take(2) {
        let hw = if it.hw_fits_now {
            it.hw_tag.clone()
        } else {
            format!("{}:busy", it.hw_tag)
        };
        picks.push(format!("#{}({},stalled,{})", it.id, it.priority, hw));
    }
    let rem = 3usize.saturating_sub(picks.len());
    for it in hint.candidates.iter().take(rem) {
        let hw = if it.hw_fits_now {
            it.hw_tag.clone()
        } else {
            format!("{}:busy", it.hw_tag)
        };
        picks.push(format!("#{}({},{})", it.id, it.priority, hw));
    }
    let rem2 = 3usize.saturating_sub(picks.len());
    for it in hint.cpu_prep.iter().take(rem2) {
        picks.push(format!("#{}({},cpu-prep)", it.id, it.priority));
    }
    let state = if hint.role == "surplus" {
        "SURPLUS"
    } else {
        "FULL"
    };
    let rate = match (hint.actual_pct_per_hr, hint.target_pct_per_hr) {
        (Some(a), Some(t)) => format!(" burn {a:.2}/{t:.2}%/h"),
        _ => String::new(),
    };
    let wip_prefix = if hint.in_progress_items >= hint.max_wip
        && (hint.running_subagents as usize) < hint.max_wip
    {
        format!(
            "wip={}/{} full — park paused/watched items to open first, then ",
            hint.in_progress_items, hint.max_wip
        )
    } else {
        String::new()
    };
    let action = if hint.running_subagents < 3 {
        format!(
            "{wip_prefix}launch 1-3 independent single-ticket workers (check picks or `peerswarm item list --claimable`; cross-claim unstarted items freely) — idle+watch only if open backlog is blocked (no CPU/SEAL churn)"
        )
    } else {
        format!(
            "{wip_prefix}advance 1-2 clean single-ticket workers (or consult `peerswarm item list --claimable`) — idle+watch only if blocked (no CPU/SEAL churn)"
        )
    };
    format!(
        "[pacing: {} {}{} subs={}/{} watches={} | {} | next: {} | HW: {}]",
        hint.peer_id,
        state,
        rate,
        hint.running_subagents,
        hint.max_wip,
        hint.armed_watches,
        action,
        picks.join(", "),
        hint.hw_summary,
    )
}

#[derive(Debug, Clone)]
pub struct SubagentWakeupCandidate {
    pub peer_id: String,
    pub completed_names: Vec<String>,
    pub newest_ended_at: String,
    pub nudge_text: String,
    pub has_pacing_hint: bool,
}

const SUBAGENT_WAKEUP_DEBOUNCE_SECS: i64 = 25;
const SUBAGENT_WAKEUP_MAX_AGE_MINS: i64 = 30;

fn subagent_wakeup_meta_key(peer_id: &str) -> String {
    format!("subagent_wakeup_seen_at_{peer_id}")
}

/// Pure decision helper for waking an idle Codex coordinator whose background subagents finished
/// while it sat at the prompt. Codex CLI prints `• Completed` without starting a follow-up turn,
/// causing long 20-50m dead valleys until unrelated external mail arrives.
pub fn check_subagent_completion_wakeup_at(
    ws: &Workspace,
    conn: &Connection,
    peer_id: &str,
    health: &tmux::PeerHealth,
    now: DateTime<Utc>,
) -> Result<Option<SubagentWakeupCandidate>> {
    check_subagent_completion_wakeup_inner(ws, conn, peer_id, health, now, false)
}

fn check_subagent_completion_wakeup_inner(
    ws: &Workspace,
    conn: &Connection,
    peer_id: &str,
    health: &tmux::PeerHealth,
    now: DateTime<Utc>,
    use_budget_cache: bool,
) -> Result<Option<SubagentWakeupCandidate>> {
    let Some(peer_cfg) = ws.config.peers.get(peer_id) else {
        return Ok(None);
    };
    if peer_cfg.cli != "codex" || !ws.config.health.auto_nudge_on_mail {
        return Ok(None);
    }

    let meta_key = subagent_wakeup_meta_key(peer_id);
    let now_s = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let Some(watermark) = get_meta(conn, &meta_key) else {
        // Seed on first sight so server startup/upgrade never wakes on historical completions.
        set_meta(conn, &meta_key, &now_s)?;
        return Ok(None);
    };

    let mut stmt = conn.prepare(
        "SELECT name, status, ended_at
         FROM subagents
         WHERE peer_id = ?1
           AND status IN ('completed', 'failed')
           AND ended_at IS NOT NULL
           AND ended_at > ?2
         ORDER BY ended_at ASC",
    )?;
    let rows = stmt
        .query_map(params![peer_id, watermark], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if rows.is_empty() {
        return Ok(None);
    }

    let newest_ended_at = rows
        .last()
        .map(|(_, _, e)| e.clone())
        .unwrap_or_else(|| now_s.clone());
    let newest_dt = DateTime::parse_from_rfc3339(&newest_ended_at)
        .map(|dt| dt.with_timezone(&Utc))
        .unwrap_or(now);

    // Stale guard: never wake on completions older than 30 minutes (e.g. after long pause/downtime).
    if (now - newest_dt).num_minutes() > SUBAGENT_WAKEUP_MAX_AGE_MINS {
        set_meta(conn, &meta_key, &newest_ended_at)?;
        return Ok(None);
    }

    // Respect desired/schedule state: if stopped, paused, or draining, advance watermark silently.
    if let Ok(rec) = tmux::get_peer_record(conn, peer_id) {
        if rec.desired_state != "running" || rec.schedule_state != "active" {
            set_meta(conn, &meta_key, &newest_ended_at)?;
            return Ok(None);
        }
    }

    if health.breaker_state == "open" || !health.pane_alive || health.waiter_alive {
        return Ok(None);
    }

    // If the peer already moved on AFTER the latest subagent finished (spawned a new subagent,
    // started a new durable job, or already received a `peer.subagent_wakeup`), advance watermark.
    let acted_since_completion: bool = conn
        .query_row(
            "SELECT EXISTS(
                 SELECT 1 FROM subagents WHERE peer_id = ?1 AND started_at > ?2
             ) OR EXISTS(
                 SELECT 1 FROM jobs WHERE peer_id = ?1 AND started_at > ?2
             ) OR EXISTS(
                 SELECT 1 FROM events WHERE actor = ?1 AND kind = 'peer.subagent_wakeup' AND created_at >= ?2
             )",
            params![peer_id, newest_ended_at],
            |r| r.get(0),
        )
        .unwrap_or(false);
    if acted_since_completion {
        set_meta(conn, &meta_key, &newest_ended_at)?;
        return Ok(None);
    }

    let running_sa_now: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM subagents WHERE peer_id = ?1 AND status = 'running'",
            params![peer_id],
            |r| r.get(0),
        )
        .unwrap_or(0);

    // If an unrelated nudge (e.g. plain unread mail) arrived after the completion:
    // - when other subagents are still running, treat that wake as sufficient and advance watermark;
    // - when `subs == 0`, do NOT swallow the completion! A plain mail nudge never mentions the
    //   finished subagent, so Codex often acks the mail and falls right back asleep. Wait one
    //   debounce window after that nudge, then still fire the completion wakeup if it stayed idle.
    let mut effective_debounce_anchor = newest_dt;
    if let Some(ref last_nudge) = health.last_nudge_at {
        if let Ok(nudge_dt) = DateTime::parse_from_rfc3339(last_nudge) {
            let nudge_utc = nudge_dt.with_timezone(&Utc);
            if nudge_utc >= newest_dt {
                if running_sa_now > 0 {
                    set_meta(conn, &meta_key, &newest_ended_at)?;
                    return Ok(None);
                }
                if nudge_utc > effective_debounce_anchor {
                    effective_debounce_anchor = nudge_utc;
                }
            }
        }
    }

    // Let unread waking mail drive the wake if one is already pending.
    if health.waking_unacked_count > 0 {
        return Ok(None);
    }

    // Only wake once the coordinator is idle at the prompt.
    if !tmux::idle_for_nudge(ws, health) {
        return Ok(None);
    }

    // Brief debounce so simultaneous completions (or a just-delivered mail nudge) batch/settle cleanly.
    if (now - effective_debounce_anchor).num_seconds() < SUBAGENT_WAKEUP_DEBOUNCE_SECS {
        return Ok(None);
    }

    let mut completed_names = Vec::new();
    for (name, status, _) in &rows {
        let label = if name.trim().is_empty() {
            "worker".to_string()
        } else if status == "failed" {
            format!("{} (failed)", name.trim())
        } else {
            name.trim().to_string()
        };
        if !completed_names.contains(&label) {
            completed_names.push(label);
        }
    }
    let display_names = if completed_names.len() > 4 {
        format!(
            "{} (+{} more)",
            completed_names[..4].join(", "),
            completed_names.len() - 4
        )
    } else {
        completed_names.join(", ")
    };

    let pacing_hint = build_soft_pacing_hint_inner(ws, conn, peer_id, now, true, use_budget_cache)
        .ok()
        .flatten();
    let has_pacing_hint = pacing_hint.is_some();
    let mut nudge_text = format!(
        "Subagent(s) completed while idle: {display_names}. Collect their results, advance/review/close items, and check unread mail. File human decisions via `peerswarm ask create` (never `request_user_input*` or console-only questions); ping operator chat (`peerswarm mail send --from {peer_id} --to operator --kind chat`) only for major milestones or unexpected blockers, not routine job/review steps."
    );
    if let Some(ref hint) = pacing_hint {
        nudge_text.push(' ');
        nudge_text.push_str(&format_compact_wakeup_pacing_suffix(hint));
    }

    Ok(Some(SubagentWakeupCandidate {
        peer_id: peer_id.to_string(),
        completed_names,
        newest_ended_at,
        nudge_text,
        has_pacing_hint,
    }))
}

/// Evaluate and dispatch an event-driven tmux wakeup if any Codex subagents finished while the
/// coordinator was idle. Advances the watermark only once the nudge actually lands.
pub fn evaluate_subagent_completion_wakeup(
    ws: &Workspace,
    conn: &Connection,
    peer_id: &str,
    health: &tmux::PeerHealth,
) -> Result<bool> {
    let Some(cand) = check_subagent_completion_wakeup_inner(ws, conn, peer_id, health, Utc::now(), true)? else {
        return Ok(false);
    };
    let outcome = tmux::maybe_nudge_peer(ws, conn, peer_id, Some(&cand.nudge_text), false)?;
    if !outcome.nudged {
        return Ok(false);
    }
    set_meta(conn, &subagent_wakeup_meta_key(peer_id), &cand.newest_ended_at)?;
    let _ = log_event(
        conn,
        "peer.subagent_wakeup",
        peer_id,
        &format!(
            "Woke idle '{}' after {} subagent completion(s): {}",
            peer_id,
            cand.completed_names.len(),
            cand.completed_names.join(", ")
        ),
        Some(&serde_json::json!({
            "peer_id": peer_id,
            "completed": cand.completed_names,
            "newest_ended_at": cand.newest_ended_at,
            "has_pacing_hint": cand.has_pacing_hint,
        })),
    );
    append_swarm_log(
        ws,
        "INFO",
        "subagent-wakeup",
        &format!(
            "Woke idle '{}' after {} subagent completion(s) [pacing={}]: {}",
            peer_id,
            cand.completed_names.len(),
            cand.has_pacing_hint,
            cand.completed_names.join(", ")
        ),
    );
    Ok(true)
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
        SchedulingPokeKind::PacingSurplus | SchedulingPokeKind::WipHygiene => "normal",
    };
    let mail_kind = match plan.kind {
        SchedulingPokeKind::Burst => "assign",
        _ => "alert",
    };
    let _ = mail::send_mail(
        ws,
        conn,
        SendMailInput {
            from_peer: crate::mail::SYSTEM_SENDER,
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
    if !matches!(
        plan.kind,
        SchedulingPokeKind::Burst | SchedulingPokeKind::WipHygiene
    ) {
        set_meta(conn, "scheduling_poke_last_sent_at", &now_s)?;
    }
    let _ = record_peer_poke_history(conn, target, &plan.suggested_items);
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
        SchedulingPokeKind::WipHygiene => {
            set_meta(conn, &wip_hygiene_poke_last_sent_key(target), &now_s)?;
            let _ = log_event(
                conn,
                "schedule.wip_hygiene_poke",
                "operator",
                &format!("{} -> {}", plan.subject, target),
                Some(&serde_json::json!({
                    "target_peer": target,
                    "in_progress_items": plan
                        .peers
                        .iter()
                        .find(|p| p.peer_id == *target)
                        .map(|p| p.in_progress_items)
                        .unwrap_or(0),
                })),
            );
            append_swarm_log(
                ws,
                "INFO",
                "wip-hygiene",
                &format!("{} -> target '{}'", plan.subject, target),
            );
        }
        SchedulingPokeKind::PacingSurplus => {
            set_meta(conn, &pacing_poke_last_sent_key(target), &now_s)?;
            let _ = delete_meta(conn, &pacing_surplus_since_key(target));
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
    build_burst_poke_plan_inner(ws, conn, target_peer, goal, now, false)
}

fn build_burst_poke_plan_inner(
    ws: &Workspace,
    conn: &Connection,
    target_peer: &str,
    goal: Option<&str>,
    now: DateTime<Utc>,
    use_budget_cache: bool,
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

    let mut plan = build_scheduling_poke_plan_inner(
        ws,
        conn,
        SchedulingPokeKind::PacingSurplus,
        now,
        None,
        use_budget_cache,
    )?;
    plan.kind = SchedulingPokeKind::Burst;
    plan.selector_peer = Some(target_peer.to_string());

    let burst_wip = ws.config.budget.max_concurrent_wip_per_peer.max(1) + 4;
    let override_on = usage::is_throttle_override_enabled(conn, target_peer);
    let mut target_summary = String::new();
    for p in &mut plan.peers {
        if p.peer_id == target_peer {
            p.max_wip = burst_wip;
            p.role = "burst".to_string();
            let quota_s = format_peer_quota_summary(
                p.weekly_remaining_pct,
                p.standby_remaining_pct,
                p.aggregate_remaining_pct,
                p.account_count,
                p.standby_accounts_ready,
                p.projected_leftover_pct,
            );
            let rate_s = match (p.actual_pct_per_hr, p.target_pct_per_hr) {
                (Some(a), Some(t)) => format!("burn {a:.2}%/h vs {t:.2}%/h target"),
                _ => "rate calibrating".to_string(),
            };
            target_summary = format!(
                "{quota_s}, {rate_s}, wip={}/{burst_wip}, throttle_override={}",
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

    let burst_history = load_peer_poke_history(conn, target_peer);
    let burst_watched = crate::watch::armed_watched_item_ids_for_peer_at(conn, target_peer, now);
    let (shortlist, shown) =
        render_compact_work_shortlist(ws, &plan, Some(target_peer), &burst_history, &burst_watched, true);
    body.push_str(&shortlist);
    plan.suggested_items = shown;

    body.push_str("\n### Burst Playbook\n");
    body.push_str(&format!(
        "1. **Raise concurrency now via parallel subagents** on `{target_peer}`: spawn **2–4 parallel non-overlapping worker subagents/worktrees** (up to `wip={burst_wip}`) in this single turn — do NOT serialize implementation inline on the coordinator thread.\n"
    ));
    body.push_str(
        "2. Clear any `Stalled In-Progress Lanes` first (spawn workers / launch GPU jobs, or return parked ones to `open`/`blocked`), then use `peerswarm schedule --kind <kind> --tier <tier>` or claim/reassign unblocked open items (`ms:<active>` first, clearly marked overflow milestones allowed) — including non-pinned items from `DONOR` peers — respecting vendor pins (`pin:<peer>`, Fable UX -> `claude`, Astra kernels -> `codex`, duels/RFCs).\n",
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
    let plan = build_burst_poke_plan_inner(ws, conn, target_peer, goal, now, true)?;
    let sent = mail::send_mail(
        ws,
        conn,
        SendMailInput {
            from_peer: crate::mail::SYSTEM_SENDER,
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
    evaluate_pacing_poke_inner(ws, conn, Utc::now(), true)
}

const MASTER_BACKLOG_STARVED_COOLDOWN_MINS: i64 = 120;

fn noop_surplus_pokes_key(peer_id: &str) -> String {
    format!("schedule.noop_surplus_pokes.{peer_id}")
}

fn has_unread_master_backlog_alert(conn: &Connection, master: &str) -> bool {
    conn.query_row(
        "SELECT COUNT(*) FROM messages
         WHERE to_peer = ?1
           AND acked_at IS NULL
           AND read_at IS NULL
           AND subject LIKE 'Backlog starved:%'",
        params![master],
        |r| r.get::<_, i64>(0),
    )
    .unwrap_or(0)
        > 0
}

/// Conservatively notify `master` (at most once every 2 hours, and never while an unread alert
/// already sits in master's inbox) ONLY after a strongly-SURPLUS non-master peer has stayed at
/// `subs=0` across >=2 consecutive pacing pokes with <=1 open candidate available to it.
fn maybe_send_master_backlog_starved_alert(
    ws: &Workspace,
    conn: &Connection,
    plan: &SchedulingPokePlan,
    starved_peer: &str,
    noop_streak: u64,
    pre_dispatch_history: &PeerPokeHistory,
    now: DateTime<Utc>,
) -> Result<bool> {
    let master = ws.config.project.master.as_str();
    if starved_peer == master || noop_streak < 2 {
        return Ok(false);
    }
    let Some(peer_snap) = plan.peers.iter().find(|p| p.peer_id == starved_peer) else {
        return Ok(false);
    };
    let strong_surplus = peer_snap.weekly_remaining_pct.is_some_and(|w| w >= 50.0)
        || peer_snap.projected_leftover_pct.is_some_and(|l| l >= 25.0);
    if !strong_surplus || peer_snap.running_subagents > 0 {
        return Ok(false);
    }
    if ws
        .config
        .peers
        .get(starved_peer)
        .is_some_and(|p| p.is_tier_restricted())
    {
        return Ok(false);
    }
    let peer_vendor = ws
        .config
        .peers
        .get(starved_peer)
        .map(|p| p.vendor.as_str())
        .unwrap_or("");
    let matching_open = plan
        .candidates
        .iter()
        .filter(|c| {
            candidate_eligible_for_peer(ws, c, starved_peer, peer_vendor)
                && item_recently_passed(pre_dispatch_history, c.id, &c.activity_fp).is_none()
        })
        .count();
    let stuck_despite_ready = matching_open > 1 && noop_streak >= 3;
    if matching_open > 1 && !stuck_despite_ready {
        return Ok(false);
    }
    let master_alive = plan.peers.iter().any(|p| {
        p.peer_id == master
            && !matches!(p.status.as_str(), "dead" | "stopped")
            && p.routing_status != "EXHAUSTED"
    });
    if !master_alive || has_unread_master_backlog_alert(conn, master) {
        return Ok(false);
    }
    if let Some(last_s) = get_meta(conn, "schedule.master_backlog_starved_at") {
        if let Ok(dt) = DateTime::parse_from_rfc3339(&last_s) {
            if (now - dt.with_timezone(&Utc)).num_minutes() < MASTER_BACKLOG_STARVED_COOLDOWN_MINS {
                return Ok(false);
            }
        }
    }

    let weekly_str = peer_snap
        .weekly_remaining_pct
        .map(|w| format!("{w:.0}%"))
        .unwrap_or_else(|| "SURPLUS".to_string());
    let subject = if stuck_despite_ready {
        format!(
            "Backlog starved: {starved_peer} stuck idle at {weekly_str} SURPLUS (subs=0, wip={}/{}, watches={}, ready={matching_open} across {noop_streak} pokes)",
            peer_snap.in_progress_items, peer_snap.max_wip, peer_snap.armed_watches
        )
    } else {
        format!(
            "Backlog starved: {starved_peer} at {weekly_str} SURPLUS (subs=0 across {noop_streak} pokes, ready={matching_open})"
        )
    };
    let mut body = if stuck_despite_ready {
        format!(
            "`{starved_peer}` has stayed idle (`subs=0`, `in_progress={}/{}`, `watches={}`) across **{noop_streak} consecutive pacing pokes** despite `{weekly_str}` weekly left and {matching_open} open candidate(s) (HW: [{}]).\n\n\
             Please check why `{starved_peer}` is not launching work — e.g., park any stalled/GPU-waiting `in_progress` items back to `open`, clear stale watches, or assign 2–3 concrete CPU/off-grid subtasks directly.\n",
            peer_snap.in_progress_items, peer_snap.max_wip, peer_snap.armed_watches, plan.hw_summary
        )
    } else {
        format!(
            "`{starved_peer}` has stayed idle with `subs=0` across {noop_streak} consecutive pacing pokes ({weekly_str} weekly left, only {matching_open} open candidate(s) available; HW: [{}]).\n\n\
             Please decompose/unblock **2–3 CPU or Spark work items** (or launch a CPU/Spark duel) for `{starved_peer}` when convenient so its surplus quota doesn't sit idle.\n",
            plan.hw_summary
        )
    };
    let splittable: Vec<&PokeBlockedItem> = plan
        .blocked_items
        .iter()
        .filter(|b| b.cpu_prep_eligible && b.owner_peer.as_deref() == Some(starved_peer))
        .take(4)
        .collect();
    if !splittable.is_empty() {
        body.push_str(&format!("\nBlocked `{starved_peer}` items that may have splittable CPU/design prep:\n"));
        for b in splittable {
            body.push_str(&format!("- #{} [{}]: {}\n", b.id, b.priority, b.title));
        }
    }
    let master_landed: Vec<&PokeStaleLandedItem> = plan
        .stale_landed_items
        .iter()
        .filter(|s| s.owner_peer.as_deref() == Some(master))
        .take(5)
        .collect();
    if !master_landed.is_empty() {
        let ids: Vec<String> = master_landed.iter().map(|s| format!("#{}", s.id)).collect();
        body.push_str(&format!(
            "\nBoard hygiene: these `in_progress` items owned by `{master}` look already landed and can likely be closed: {}.\n",
            ids.join(", ")
        ));
    }
    body.push_str("\n_(Throttled: at most once every 2 hours while starved.)_\n");

    let _ = mail::send_mail(
        ws,
        conn,
        SendMailInput {
            from_peer: crate::mail::SYSTEM_SENDER,
            to_target: master,
            kind: "request",
            priority: "normal",
            subject: &subject,
            body: &body,
            item_id: None,
            tier_hint: None,
            thread_id: None,
            artifact_path: None,
            allow_nudge: true,
        },
    )?;
    let now_s = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    set_meta(conn, "schedule.master_backlog_starved_at", &now_s)?;
    let _ = log_event(
        conn,
        "schedule.master_backlog_starved",
        "operator",
        &format!("{subject} -> {master}"),
        Some(&serde_json::json!({
            "master": master,
            "starved_peer": starved_peer,
            "noop_streak": noop_streak,
            "matching_open": matching_open,
        })),
    );
    append_swarm_log(
        ws,
        "INFO",
        "pacing-poke",
        &format!("{subject} -> master '{master}'"),
    );
    Ok(true)
}

fn maybe_dispatch_wip_hygiene_poke_at(
    ws: &Workspace,
    conn: &Connection,
    base_plan: &SchedulingPokePlan,
    now: DateTime<Utc>,
) -> Result<Option<SchedulingPokePlan>> {
    let max_wip = ws.config.budget.max_concurrent_wip_per_peer.max(1);
    let mut overloaded: Vec<&PeerPacingSnapshot> = base_plan
        .peers
        .iter()
        .filter(|p| {
            p.in_progress_items > max_wip
                && p.role != "ineligible"
                && p.schedule_state == "active"
                && p.routing_status != "EXHAUSTED"
                && !matches!(p.status.as_str(), "dead" | "quota_exhausted")
                && !has_unread_scheduling_poke_for_peer(conn, &p.peer_id)
                && last_wip_hygiene_poke_for_peer(conn, &p.peer_id)
                    .map(|dt| (now - dt).num_minutes() >= WIP_HYGIENE_COOLDOWN_MINS)
                    .unwrap_or(true)
        })
        .collect();
    if overloaded.is_empty() {
        return Ok(None);
    }
    overloaded.sort_by(|a, b| {
        b.in_progress_items
            .cmp(&a.in_progress_items)
            .then_with(|| a.peer_id.cmp(&b.peer_id))
    });
    let target = overloaded[0].peer_id.clone();
    let mut wip_plan = base_plan.clone();
    wip_plan.kind = SchedulingPokeKind::WipHygiene;
    wip_plan.selector_peer = Some(target);
    render_scheduling_poke_text(ws, conn, &mut wip_plan, now, None);
    if dispatch_scheduling_poke(ws, conn, &wip_plan, now)? {
        Ok(Some(wip_plan))
    } else {
        Ok(None)
    }
}

const UNSUPPORTED_STALLED_NOTICE_SUBJECT_PREFIX: &str =
    "Owned stalled work outside supported tiers:";
const UNSUPPORTED_STALLED_NOTICE_COOLDOWN_MINS: i64 = 24 * 60;

fn unsupported_stalled_notice_key(peer_id: &str) -> String {
    format!("schedule.unsupported_stalled_notice_at.{peer_id}")
}

fn unsupported_stalled_notice_ids_key(peer_id: &str) -> String {
    format!("schedule.unsupported_stalled_notice_ids.{peer_id}")
}

fn unsupported_stalled_item_set_key(ids: &[i64]) -> String {
    let mut ids = ids.to_vec();
    ids.sort_unstable();
    ids.dedup();
    ids.iter()
        .map(|id| id.to_string())
        .collect::<Vec<_>>()
        .join(",")
}

fn has_unread_unsupported_stalled_notice_for_peer(conn: &Connection, peer_id: &str) -> bool {
    conn.query_row(
        "SELECT COUNT(*) FROM messages
         WHERE to_peer = ?1
           AND acked_at IS NULL
           AND read_at IS NULL
           AND kind = 'alert'
           AND subject LIKE ?2",
        params![
            peer_id,
            format!("{UNSUPPORTED_STALLED_NOTICE_SUBJECT_PREFIX}%")
        ],
        |r| r.get::<_, i64>(0),
    )
    .unwrap_or(0)
        > 0
}

/// Tell a tier-restricted owner about stalled `in_progress` items outside
/// `effective_supported_tiers()`. Owner visibility on a poke covers the case
/// where the peer is selected; this notice covers the case where they are not
/// surplus (0 claimable matching-tier items) so owned work is not lost.
///
/// Re-notify immediately when the stalled item-id set changes. The same set
/// waits 24 hours, and an unread notice of this kind already in the peer inbox
/// suppresses another send. Mail errors are logged and ignored so pacing
/// evaluation can continue; cooldown metadata is recorded only after a
/// successful send.
fn maybe_notify_restricted_peer_owned_unsupported_stalled(
    ws: &Workspace,
    conn: &Connection,
    plan: &SchedulingPokePlan,
    now: DateTime<Utc>,
) -> Result<()> {
    let now_s = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let master = ws.config.project.master.as_str();
    for p in &plan.peers {
        let Some(cfg) = ws.config.peers.get(&p.peer_id) else {
            continue;
        };
        if !cfg.is_tier_restricted()
            || p.schedule_state != "active"
            || p.role == "ineligible"
            || matches!(p.status.as_str(), "dead" | "quota_exhausted")
        {
            continue;
        }
        let owned: Vec<&PokeStalledItem> = plan
            .stalled_in_progress
            .iter()
            .filter(|s| {
                s.owner_peer.as_deref() == Some(p.peer_id.as_str())
                    && s.own_stalled
                    && !peer_supports_item_tier(ws, &p.peer_id, &s.tier)
            })
            .collect();
        if owned.is_empty() {
            continue;
        }
        if has_unread_scheduling_poke_for_peer(conn, &p.peer_id)
            || has_unread_unsupported_stalled_notice_for_peer(conn, &p.peer_id)
        {
            continue;
        }
        let mut item_ids: Vec<i64> = owned.iter().map(|s| s.id).collect();
        item_ids.sort_unstable();
        let set_key = unsupported_stalled_item_set_key(&item_ids);
        let ids_key = unsupported_stalled_notice_ids_key(&p.peer_id);
        let last_set = get_meta(conn, &ids_key);
        let set_changed = last_set.as_deref() != Some(set_key.as_str());
        let key = unsupported_stalled_notice_key(&p.peer_id);
        if !set_changed {
            if let Some(last) = get_meta(conn, &key)
                .and_then(|s| DateTime::parse_from_rfc3339(&s).ok())
                .map(|dt| dt.with_timezone(&Utc))
            {
                if (now - last).num_minutes() < UNSUPPORTED_STALLED_NOTICE_COOLDOWN_MINS {
                    continue;
                }
            }
        }
        let ids: Vec<String> = owned.iter().map(|s| format!("#{}", s.id)).collect();
        let subject = format!(
            "{UNSUPPORTED_STALLED_NOTICE_SUBJECT_PREFIX} {}",
            ids.join(", ")
        );
        let body = format!(
            "You still own stalled `in_progress` item(s) outside your supported tiers ([{}]): {}.\n\
             Finish, park, or hand them back to `{master}` so the work is not lost. Do not claim new unmatched-tier tickets.\n",
            cfg.effective_supported_tiers().join(", "),
            ids.join(", ")
        );
        match mail::send_mail(
            ws,
            conn,
            SendMailInput {
                from_peer: crate::mail::SYSTEM_SENDER,
                to_target: &p.peer_id,
                kind: "alert",
                priority: "normal",
                subject: &subject,
                body: &body,
                item_id: owned.first().map(|s| s.id),
                tier_hint: None,
                thread_id: None,
                artifact_path: None,
                allow_nudge: true,
            },
        ) {
            Ok(_) => {
                set_meta(conn, &key, &now_s)?;
                set_meta(conn, &ids_key, &set_key)?;
            }
            Err(err) => {
                append_swarm_log(
                    ws,
                    "WARN",
                    "pacing-poke",
                    &format!(
                        "unsupported-tier stalled-item notice to '{}' failed: {err}",
                        p.peer_id
                    ),
                );
            }
        }
    }
    Ok(())
}

pub fn evaluate_pacing_poke_at(
    ws: &Workspace,
    conn: &Connection,
    now: DateTime<Utc>,
) -> Result<Option<SchedulingPokePlan>> {
    evaluate_pacing_poke_inner(ws, conn, now, false)
}

fn evaluate_pacing_poke_inner(
    ws: &Workspace,
    conn: &Connection,
    now: DateTime<Utc>,
    use_budget_cache: bool,
) -> Result<Option<SchedulingPokePlan>> {
    let cfg = &ws.config.budget;
    if cfg.pacing_poke_cooldown_mins == 0 {
        return Ok(None);
    }

    let mut plan = build_scheduling_poke_plan_inner(
        ws,
        conn,
        SchedulingPokeKind::PacingSurplus,
        now,
        None,
        use_budget_cache,
    )?;
    maybe_notify_restricted_peer_owned_unsupported_stalled(ws, conn, &plan, now)?;
    let has_work = !plan.candidates.is_empty()
        || !plan.blocked_items.is_empty()
        || !plan.stalled_in_progress.is_empty()
        || plan.pending_merges > 0;
    // Reset consecutive empty-idle no-op counters only when the peer actually has live execution
    // or is genuinely `watch_covered` (0 unwatched ready work left). Armed watches on blocked GPU
    // tickets must NOT clear the streak while `subs=0, jobs=0` and unwatched ready work is open.
    for p in &plan.peers {
        if p.running_subagents > 0 || p.running_jobs > 0 || p.watch_covered {
            let _ = delete_meta(conn, &noop_surplus_pokes_key(&p.peer_id));
        }
        if !has_work || p.role != "surplus" {
            let _ = delete_meta(conn, &pacing_surplus_since_key(&p.peer_id));
        }
    }
    if plan.surplus_peers.is_empty() || plan.selector_peer.is_none() || !has_work {
        let _ = delete_meta(conn, "pacing_surplus_since");
        return maybe_dispatch_wip_hygiene_poke_at(ws, conn, &plan, now);
    }

    // Pick the eligible SURPLUS peer most in need of work:
    // - skip any peer that already has an unread poke in its own inbox or is within its own
    //   per-peer settle cooldown (15m safety net when `subs == 0 && idle`, else full cooldown);
    // - prefer idle/waiting peers with the fewest running subagents, then least-recently-poked
    //   so multiple SURPLUS peers rotate cleanly instead of starving low-concurrency peers.
    let has_per_peer_history = any_per_peer_pacing_poke_recorded(ws, conn);
    let mut eligible_surplus: Vec<(&PeerPacingSnapshot, Option<DateTime<Utc>>)> = Vec::new();
    for p in plan.peers.iter().filter(|p| p.role == "surplus") {
        // Surplus already requires claimable matching-tier work for restricted peers
        // (`tier_backlog_empty` in `build_scheduling_poke_plan_inner`); do not recompute
        // the full claimable/budget report here.
        if has_unread_scheduling_poke_for_peer(conn, &p.peer_id) {
            continue;
        }
        let empty_idle = p.running_subagents == 0 && p.status == "idle";
        let peer_cd = if empty_idle {
            (cfg.pacing_poke_cooldown_mins / 2)
                .max(15)
                .min(cfg.pacing_poke_cooldown_mins)
        } else {
            cfg.pacing_poke_cooldown_mins
        };
        let peer_last = last_pacing_poke_for_peer(conn, &p.peer_id);
        let cd_active = if let Some(last_dt) = peer_last {
            (now - last_dt).num_minutes() < peer_cd as i64
        } else if !has_per_peer_history {
            recent_poke_cooldown_active(conn, now, peer_cd)
        } else {
            false
        };
        if cd_active {
            continue;
        }
        eligible_surplus.push((p, peer_last));
    }

    if eligible_surplus.is_empty() {
        return maybe_dispatch_wip_hygiene_poke_at(ws, conn, &plan, now);
    }

    let now_s = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let legacy_since_dt = get_meta(conn, "pacing_surplus_since")
        .and_then(|s| DateTime::parse_from_rfc3339(&s).ok())
        .map(|dt| dt.with_timezone(&Utc));
    let empty_idle_grace_mins = (cfg.pacing_poke_idle_mins / 2)
        .max(5)
        .min(cfg.pacing_poke_idle_mins);

    // Track sustain timers independently per peer so poking one peer (e.g. claude) does NOT
    // reset another surplus peer's timer (e.g. codex), and use a shorter 5m grace when a peer
    // is completely asleep (`subs=0, jobs=0, idle`).
    let mut matured_surplus: Vec<(&PeerPacingSnapshot, Option<DateTime<Utc>>)> = Vec::new();
    for (p, peer_last) in eligible_surplus {
        let since_key = pacing_surplus_since_key(&p.peer_id);
        let since_dt = match get_meta(conn, &since_key)
            .and_then(|s| DateTime::parse_from_rfc3339(&s).ok())
            .map(|dt| dt.with_timezone(&Utc))
        {
            Some(dt) => dt,
            None => {
                if let Some(legacy_dt) = legacy_since_dt {
                    let legacy_s = legacy_dt.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
                    set_meta(conn, &since_key, &legacy_s)?;
                    legacy_dt
                } else {
                    set_meta(conn, &since_key, &now_s)?;
                    now
                }
            }
        };
        let is_empty_idle =
            p.running_subagents == 0 && p.running_jobs == 0 && p.status == "idle";
        let required_idle_mins = if is_empty_idle {
            empty_idle_grace_mins
        } else {
            cfg.pacing_poke_idle_mins
        };
        if (now - since_dt).num_minutes() >= required_idle_mins as i64 {
            matured_surplus.push((p, peer_last));
        }
    }

    if matured_surplus.is_empty() {
        return maybe_dispatch_wip_hygiene_poke_at(ws, conn, &plan, now);
    }

    matured_surplus.sort_by(|(a, a_last), (b, b_last)| {
        let a_busy = !matches!(a.status.as_str(), "idle" | "waiting");
        let b_busy = !matches!(b.status.as_str(), "idle" | "waiting");
        a_busy
            .cmp(&b_busy)
            .then_with(|| a.running_subagents.cmp(&b.running_subagents))
            .then_with(|| a_last.cmp(b_last))
            .then_with(|| {
                b.surplus_score
                    .partial_cmp(&a.surplus_score)
                    .unwrap_or(std::cmp::Ordering::Equal)
            })
            .then_with(|| a.peer_id.cmp(&b.peer_id))
    });

    let chosen_peer = matured_surplus[0].0.peer_id.clone();
    let selector_empty_idle = matured_surplus[0].0.running_subagents == 0
        && matured_surplus[0].0.running_jobs == 0
        && matured_surplus[0].0.status == "idle";
    let selector_wip = matured_surplus[0].0.in_progress_items;
    let selector_max_wip = matured_surplus[0].0.max_wip;
    let selector_watches = matured_surplus[0].0.armed_watches;
    let selector_unwatched_ready = matured_surplus[0].0.unwatched_ready_count;
    if plan.selector_peer.as_deref() != Some(chosen_peer.as_str()) {
        plan.selector_peer = Some(chosen_peer);
        render_scheduling_poke_text(ws, conn, &mut plan, now, None);
    }

    let mut noop_streak = 0u64;
    if let Some(ref sel) = plan.selector_peer {
        let key = noop_surplus_pokes_key(sel);
        if selector_empty_idle {
            let prev: u64 = get_meta(conn, &key)
                .and_then(|s| s.parse().ok())
                .unwrap_or(0);
            noop_streak = prev + 1;
            if noop_streak >= 2 {
                let master = &ws.config.project.master;
                let wip_line = if selector_wip >= selector_max_wip {
                    format!(
                        "- **Break the WIP deadlock now:** you have **{selector_wip}/{selector_max_wip}** `in_progress` items with `0` running subagents/jobs. Move every paused, watch-waiting, or slice-landed ticket back to `open` (`peerswarm item update <ID> --status open` — keeps owner, branch, and watches) or `review`/`blocked`/`done` to free WIP slots!\n"
                    )
                } else {
                    String::new()
                };
                let watch_line = if selector_watches > 0 && selector_unwatched_ready > 0 {
                    format!(
                        "- Your **{selector_watches}** armed wake watches do **not** excuse `subs=0` while **{selector_unwatched_ready}** unwatched ready open item(s) remain.\n"
                    )
                } else {
                    String::new()
                };
                plan.body.push_str(&format!(
                    "\n### Escalation (empty-idle poke #{noop_streak}, `subs=0`, `in_progress={selector_wip}/{selector_max_wip}`, `watches={selector_watches}` across consecutive pokes — do NOT silently ack)\n\
                     - You have stayed `SURPLUS` with `subs=0` and `0` running jobs across **{noop_streak} consecutive pokes**.\n\
                     {wip_line}{watch_line}\
                     - Launch **1–3 parallel worker subagents** on clean, mergeable tickets right now (consult `peerswarm item list --claimable`), OR if clean open work is genuinely empty across the full backlog, register explicit `peerswarm watch add --on ... --reason \"...\"` triggers and send a `request` mail to `{master}`. **Do NOT invent synthetic CPU/SEAL busywork.**\n"
                ));
            }
        } else {
            let _ = delete_meta(conn, &key);
        }
    }

    let pre_dispatch_history = plan
        .selector_peer
        .as_deref()
        .map(|sel| load_peer_poke_history(conn, sel))
        .unwrap_or_default();

    if dispatch_scheduling_poke(ws, conn, &plan, now)? {
        if let Some(ref sel) = plan.selector_peer {
            if selector_empty_idle {
                let _ = set_meta(conn, &noop_surplus_pokes_key(sel), &noop_streak.to_string());
                let _ = maybe_send_master_backlog_starved_alert(
                    ws,
                    conn,
                    &plan,
                    sel,
                    noop_streak,
                    &pre_dispatch_history,
                    now,
                );
            }
        }
        Ok(Some(plan))
    } else {
        Ok(None)
    }
}

// ---------------------------------------------------------------------------
// Item Completion Follow-ups, Donor-Skip Pacing Reassignment & DeepSeek Filter
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize)]
pub struct FollowupItemHint {
    pub id: i64,
    pub status: String,
    pub priority: String,
    pub kind: String,
    pub owner_peer: Option<String>,
    pub recommended_peer: Option<String>,
    pub reassigned_from_donor: Option<String>,
    pub gpu_affinity: bool,
    pub reason: String,
    pub title: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct FollowupMailSent {
    pub mail_id: i64,
    pub to_peer: String,
    pub subject: String,
    pub item_ids: Vec<i64>,
    pub via_deepseek: bool,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct ItemCompletionFollowupReport {
    pub closed_item_id: i64,
    pub closed_status: String,
    pub newly_unblocked: Vec<FollowupItemHint>,
    pub partially_unblocked: Vec<FollowupItemHint>,
    pub parent_ready: Option<FollowupItemHint>,
    pub prose_hints: Vec<FollowupItemHint>,
    pub mails_sent: Vec<FollowupMailSent>,
    pub used_deepseek: bool,
}

fn best_non_donor_pacing_peer(
    plan: &SchedulingPokePlan,
    pin: Option<&str>,
    exclude_peer: Option<&str>,
) -> Option<String> {
    let mut eligible: Vec<&PeerPacingSnapshot> = plan
        .peers
        .iter()
        .filter(|p| matches!(p.role.as_str(), "surplus" | "balanced"))
        .filter(|p| exclude_peer.map(|ex| p.peer_id != ex).unwrap_or(true))
        .filter(|p| {
            pin.map(|target| item_matches_peer_pin(target, &p.peer_id, &p.vendor))
                .unwrap_or(true)
        })
        .collect();
    eligible.sort_by(|a, b| {
        let a_surplus = a.role == "surplus";
        let b_surplus = b.role == "surplus";
        let a_busy = !matches!(a.status.as_str(), "idle" | "waiting");
        let b_busy = !matches!(b.status.as_str(), "idle" | "waiting");
        b_surplus
            .cmp(&a_surplus)
            .then_with(|| a_busy.cmp(&b_busy))
            .then_with(|| {
                b.surplus_score
                    .partial_cmp(&a.surplus_score)
                    .unwrap_or(std::cmp::Ordering::Equal)
            })
            .then_with(|| a.live_exec.cmp(&b.live_exec))
            .then_with(|| a.peer_id.cmp(&b.peer_id))
    });
    eligible.first().map(|p| p.peer_id.clone())
}

/// Choose the pacing-aware recipient peer for a follow-up item:
/// - Keep an eligible non-donor owner as-is.
/// - If owned by a DONOR (or ineligible) and NOT pinned exclusively to them, skip the donor and
///   reassign according to pacing (`surplus` -> `balanced`), never blindly overloading `master`.
/// - If unowned, pick the best pacing peer (`surplus` -> `balanced`).
fn pick_pacing_target_for_item(
    plan: &SchedulingPokePlan,
    owner_peer: Option<&str>,
    labels: &str,
) -> (Option<String>, Option<String>) {
    let pin = item_pinned_target(labels);
    if let Some(owner) = owner_peer {
        if let Some(snap) = plan.peers.iter().find(|p| p.peer_id == owner) {
            if matches!(snap.role.as_str(), "surplus" | "balanced") {
                return (Some(owner.to_string()), None);
            }
            // Owner is DONOR or ineligible -> skip donor; reassign by pacing if another non-donor
            // matches any vendor pin (never overload master or wake a donor).
            let alt = best_non_donor_pacing_peer(plan, pin.as_deref(), Some(owner));
            return match alt {
                Some(new_peer) => (Some(new_peer), Some(owner.to_string())),
                None => (None, None),
            };
        }
    }
    (best_non_donor_pacing_peer(plan, pin.as_deref(), None), None)
}

fn text_mentions_item_wait(text: &str, closed_id: i64) -> bool {
    let needle = format!("#{closed_id}");
    let mut found_exact = false;
    for (idx, _) in text.match_indices(&needle) {
        let after = &text[idx + needle.len()..];
        let next_digit = after.chars().next().is_some_and(|c| c.is_ascii_digit());
        if !next_digit {
            found_exact = true;
            break;
        }
    }
    if !found_exact {
        return false;
    }
    let lower = text.to_ascii_lowercase();
    [
        "block", "wait", "await", "pending", "after", "hold", "freeze", "unblock", "depend",
        "pause", "once", "post-",
    ]
    .iter()
    .any(|kw| lower.contains(kw))
}

/// Evaluate SQL dependencies, parent rollups, and prose-linked follow-ups when `closed_item_id`
/// transitions to `done` or `cancelled`.
///
/// - Applies donor-skip pacing reassignment for non-executing newly unblocked items.
/// - Optionally asks the shared DeepSeek utility engine (`area = "followups"`) to decide whether
///   any real direct wake-up message should be sent (preferring none!).
/// - Falls back deterministically to SQL-verified newly-unblocked auto-mail when DeepSeek is
///   unavailable/disabled (never auto-mailing prose-only hints without DeepSeek, and never waking
///   DONOR peers or the `actor` who just closed the item).
pub fn handle_item_completion_followups(
    ws: &Workspace,
    conn: &Connection,
    closed_item_id: i64,
    actor: &str,
    use_llm: bool,
) -> Result<ItemCompletionFollowupReport> {
    let closed = crate::pm::get_item(conn, closed_item_id)?;
    let mut report = ItemCompletionFollowupReport {
        closed_item_id,
        closed_status: closed.status.clone(),
        ..Default::default()
    };
    if !matches!(closed.status.as_str(), "done" | "cancelled") {
        return Ok(report);
    }

    let now = Utc::now();
    let plan = build_scheduling_poke_plan_inner(
        ws,
        conn,
        SchedulingPokeKind::PacingSurplus,
        now,
        None,
        true,
    )?;
    let mut dep_ids_seen: std::collections::HashSet<i64> = std::collections::HashSet::new();
    let mut item_comments_map: std::collections::HashMap<i64, String> = std::collections::HashMap::new();

    let load_latest_cmt = |iid: i64, fallback_body: &str| -> String {
        conn.query_row(
            "SELECT author, body FROM item_comments WHERE item_id = ?1 ORDER BY id DESC LIMIT 1",
            params![iid],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
        )
        .optional()
        .ok()
        .flatten()
        .map(|(a, b)| format!("{a}: {}", compact_snippet(ws, &b, 200)))
        .unwrap_or_else(|| compact_snippet(ws, fallback_body, 160))
    };

    // 1. SQL `item_deps` dependents of `closed_item_id`.
    let mut dstmt = conn.prepare(
        "SELECT i.id, i.status, i.priority, i.kind, i.owner_peer, i.labels, i.title, i.body
         FROM item_deps d
         JOIN items i ON i.id = d.blocked_id
         WHERE d.blocker_id = ?1
           AND i.status NOT IN ('done', 'cancelled')
         ORDER BY i.id ASC",
    )?;
    let dep_rows = dstmt
        .query_map(params![closed_item_id], |r| {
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
        .collect::<Vec<_>>();

    for (id, status, priority, kind, owner_peer, labels, title, body) in dep_rows {
        dep_ids_seen.insert(id);
        if item_is_held(&labels) {
            continue;
        }
        let mut rstmt = conn.prepare(
            "SELECT b.id FROM item_deps d JOIN items b ON b.id = d.blocker_id
             WHERE d.blocked_id = ?1 AND b.status NOT IN ('done', 'cancelled') ORDER BY b.id ASC",
        )?;
        let remaining: Vec<i64> = rstmt
            .query_map(params![id], |r| r.get(0))?
            .filter_map(|r| r.ok())
            .collect();
        let gpu_affinity = item_has_gpu_affinity(&kind, &labels);
        item_comments_map.insert(id, load_latest_cmt(id, &body));

        if remaining.is_empty() {
            let now_s = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
            let mut effective_status = status.clone();
            let mut auto_unblocked = false;
            // Automatically flip `blocked -> open` when the last SQL blocker resolves (unless
            // explicitly marked as externally blocked / held), so cleared tickets never rot in
            // `blocked` waiting for someone to manually flip status.
            if status == "blocked" && !item_is_externally_blocked(&labels) {
                if conn
                    .execute(
                        "UPDATE items SET status = 'open', updated_at = ?1 WHERE id = ?2 AND status = 'blocked'",
                        params![now_s, id],
                    )
                    .unwrap_or(0)
                    > 0
                {
                    let _ = crate::pm::add_comment(
                        conn,
                        id,
                        "system",
                        &format!(
                            "Auto-unblocked (blocked -> open) after last SQL blocker #{closed_item_id} became {}.",
                            closed.status
                        ),
                    );
                    effective_status = "open".to_string();
                    auto_unblocked = true;
                }
            }
            let (rec_peer, reassigned_from) =
                pick_pacing_target_for_item(&plan, owner_peer.as_deref(), &labels);
            let mut effective_owner = owner_peer.clone();
            let mut did_reassign: Option<String> = None;
            // Apply pacing reassignment automatically for non-executing items (`open` / `blocked`)
            // when the previous owner is a DONOR (or ineligible) and a non-donor peer is available.
            if let (Some(ref new_p), Some(ref old_p)) = (&rec_peer, &reassigned_from) {
                if matches!(effective_status.as_str(), "open" | "blocked") {
                    if conn
                        .execute(
                            "UPDATE items SET owner_peer = ?1, updated_at = ?2 WHERE id = ?3 AND status IN ('open', 'blocked')",
                            params![new_p, now_s, id],
                        )
                        .is_ok()
                    {
                        let _ = crate::pm::add_comment(
                            conn,
                            id,
                            "system",
                            &format!(
                                "Auto-reassigned from donor '{old_p}' to '{new_p}' by pacing after #{closed_item_id} became {}.",
                                closed.status
                            ),
                        );
                        effective_owner = Some(new_p.clone());
                        did_reassign = Some(old_p.clone());
                    }
                }
            }
            let reason = if auto_unblocked {
                if let Some(ref old_p) = did_reassign {
                    format!("all SQL blockers resolved (auto-unblocked to open & reassigned from donor '{old_p}')")
                } else {
                    "all SQL blockers resolved (auto-unblocked blocked -> open)".to_string()
                }
            } else if effective_status == "blocked" {
                "all SQL blockers resolved (still marked blocked — external/held label present)"
                    .to_string()
            } else if let Some(ref old_p) = did_reassign {
                format!("all SQL blockers resolved (reassigned from donor '{old_p}' by pacing)")
            } else {
                "all SQL blockers resolved — ready to schedule".to_string()
            };
            report.newly_unblocked.push(FollowupItemHint {
                id,
                status: effective_status,
                priority,
                kind,
                owner_peer: effective_owner,
                recommended_peer: rec_peer,
                reassigned_from_donor: did_reassign,
                gpu_affinity,
                reason,
                title: compact_snippet(ws, &title, 90),
            });
        } else {
            report.partially_unblocked.push(FollowupItemHint {
                id,
                status,
                priority,
                kind,
                owner_peer,
                recommended_peer: None,
                reassigned_from_donor: None,
                gpu_affinity,
                reason: format!("still waiting on SQL blockers {remaining:?}"),
                title: compact_snippet(ws, &title, 90),
            });
        }
    }

    // 2. Parent rollup readiness check (`parent_id`).
    if let Some(pid) = closed.parent_id {
        if let Ok(parent) = crate::pm::get_item(conn, pid) {
            if !matches!(parent.status.as_str(), "done" | "cancelled") && !item_is_held(&parent.labels) {
                let open_kids: i64 = conn
                    .query_row(
                        "SELECT COUNT(*) FROM items WHERE parent_id = ?1 AND status NOT IN ('done', 'cancelled')",
                        params![pid],
                        |r| r.get(0),
                    )
                    .unwrap_or(1);
                if open_kids == 0 {
                    let (rec_peer, reassigned_from) =
                        pick_pacing_target_for_item(&plan, parent.owner_peer.as_deref(), &parent.labels);
                    item_comments_map.insert(pid, load_latest_cmt(pid, &parent.body));
                    report.parent_ready = Some(FollowupItemHint {
                        id: pid,
                        status: parent.status,
                        priority: parent.priority,
                        kind: parent.kind.clone(),
                        owner_peer: parent.owner_peer,
                        recommended_peer: rec_peer,
                        reassigned_from_donor: reassigned_from,
                        gpu_affinity: item_has_gpu_affinity(&parent.kind, &parent.labels),
                        reason: "all child items are done/cancelled — ready to verify & close".to_string(),
                        title: compact_snippet(ws, &parent.title, 90),
                    });
                }
            }
        }
    }

    // 3. Prose-linked follow-up scan (latest comment mentions `#{closed_item_id}` with wait/block cues).
    let like_pat = format!("%#{closed_item_id}%");
    let mut pstmt = conn.prepare(
        "SELECT i.id, i.status, i.priority, i.kind, i.owner_peer, i.labels, i.title, c.author, c.body
         FROM items i
         JOIN item_comments c ON c.id = (
             SELECT id FROM item_comments WHERE item_id = i.id ORDER BY id DESC LIMIT 1
         )
         WHERE i.id != ?1
           AND i.status NOT IN ('done', 'cancelled')
           AND c.body LIKE ?2
         ORDER BY i.id ASC
         LIMIT 12",
    )?;
    let prose_rows = pstmt
        .query_map(params![closed_item_id, like_pat], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, Option<String>>(4)?,
                r.get::<_, String>(5)?,
                r.get::<_, String>(6)?,
                r.get::<_, String>(7)?,
                r.get::<_, String>(8)?,
            ))
        })?
        .filter_map(|r| r.ok())
        .collect::<Vec<_>>();

    for (id, status, priority, kind, owner_peer, labels, title, cauthor, cbody) in prose_rows {
        if dep_ids_seen.contains(&id)
            || report.parent_ready.as_ref().is_some_and(|p| p.id == id)
            || item_is_held(&labels)
            || !text_mentions_item_wait(&cbody, closed_item_id)
        {
            continue;
        }
        let (rec_peer, reassigned_from) =
            pick_pacing_target_for_item(&plan, owner_peer.as_deref(), &labels);
        item_comments_map.insert(id, format!("{cauthor}: {}", compact_snippet(ws, &cbody, 200)));
        report.prose_hints.push(FollowupItemHint {
            id,
            status,
            priority,
            kind: kind.clone(),
            owner_peer,
            recommended_peer: rec_peer,
            reassigned_from_donor: reassigned_from,
            gpu_affinity: item_has_gpu_affinity(&kind, &labels),
            reason: format!("latest comment mentions #{closed_item_id} with a wait/block cue"),
            title: compact_snippet(ws, &title, 90),
        });
    }

    // Collect candidate item IDs and allowed non-donor recipients (excluding `actor`).
    let mut allowed_ids: std::collections::HashSet<i64> = std::collections::HashSet::new();
    for h in &report.newly_unblocked {
        allowed_ids.insert(h.id);
    }
    if let Some(ref p) = report.parent_ready {
        allowed_ids.insert(p.id);
    }
    for h in &report.prose_hints {
        allowed_ids.insert(h.id);
    }
    if allowed_ids.is_empty() {
        return Ok(report);
    }

    let eligible_peers: std::collections::HashSet<String> = plan
        .peers
        .iter()
        .filter(|p| matches!(p.role.as_str(), "surplus" | "balanced") && p.peer_id != actor)
        .map(|p| p.peer_id.clone())
        .collect();

    if eligible_peers.is_empty() {
        return Ok(report);
    }

    // 4. Ask shared DeepSeek utility engine to decide which real direct message(s), if any,
    //    should be sent (explicitly preferring NONE to avoid spam).
    let mut llm_decided = false;
    if use_llm && ws.config.summarizer.enabled {
        let closed_cmt = load_latest_cmt(closed_item_id, &closed.body);
        let mut user_prompt = format!(
            "Closed item: #{closed_item_id} [{}|owner={}] {}\nLatest note: {}\nActor who just closed it (do NOT message this peer): {}\n\n",
            closed.status,
            closed.owner_peer.as_deref().unwrap_or("-"),
            compact_snippet(ws, &closed.title, 100),
            closed_cmt,
            actor
        );
        user_prompt.push_str("Eligible non-donor recipient peers (ONLY message peers in this list; donors and actor are excluded):\n");
        for p in &plan.peers {
            if eligible_peers.contains(&p.peer_id) {
                user_prompt.push_str(&format!(
                    "- {} [{}|{}|weekly={}|exec={}|subs={}|jobs={}]\n",
                    p.peer_id,
                    p.role.to_ascii_uppercase(),
                    p.status,
                    p.weekly_remaining_pct
                        .map(|v| format!("{v:.0}%"))
                        .unwrap_or_else(|| "-".to_string()),
                    p.live_exec,
                    p.running_subagents,
                    p.running_jobs
                ));
            }
        }
        let mut append_section = |heading: &str, list: &[FollowupItemHint]| {
            if list.is_empty() {
                return;
            }
            user_prompt.push_str(&format!("\n{heading}:\n"));
            for h in list {
                let cmt = item_comments_map
                    .get(&h.id)
                    .map(String::as_str)
                    .unwrap_or("");
                user_prompt.push_str(&format!(
                    "- #{} [{}|{}|{}|owner={}|suggested_target={}{}{}]: {}\n  reason: {}\n  latest: {}\n",
                    h.id,
                    h.status,
                    h.priority,
                    h.kind,
                    h.owner_peer.as_deref().unwrap_or("-"),
                    h.recommended_peer.as_deref().unwrap_or("skip"),
                    if h.gpu_affinity { "|GPU" } else { "" },
                    h.reassigned_from_donor
                        .as_deref()
                        .map(|d| format!("|reassigned_from_donor:{d}"))
                        .unwrap_or_default(),
                    h.title,
                    h.reason,
                    cmt
                ));
            }
        };
        append_section("SQL Newly Unblocked Items (0 remaining SQL blockers)", &report.newly_unblocked);
        if let Some(ref p) = report.parent_ready {
            append_section("Parent Rollup Ready (all children done)", std::slice::from_ref(p));
        }
        append_section("Prose-Mentioned Wait Candidates (verify if wait actually cleared)", &report.prose_hints);

        let sys_prompt = "You are PeerSwarm's internal dependency follow-up dispatcher. \
Given one item that just closed and candidate related items from SQL, decide for each eligible non-donor peer whether a real, actionable direct wake-up message should be sent NOW. \
Sending NO messages ({\"messages\": []}) is STRONGLY preferred unless a specific peer genuinely needs to unblock, claim, or resume concrete work right now because the closed item cleared their blocker. \
Never message a donor peer, never message the closing actor, never message on soft-held/already-in-progress/already-handled items, and emit at most ONE concise message per recipient peer. \
Reply ONLY with JSON: {\"messages\": [{\"to_peer\": \"codex\", \"item_ids\": [26], \"subject\": \"short subject\", \"body\": \"1-2 crisp sentences with concrete next step\"}]}.";

        if let Ok(parsed) = crate::summarizer::call_utility_json_with_fallback(
            ws,
            conn,
            "followups",
            "followup",
            sys_prompt,
            &user_prompt,
            520,
            12,
        ) {
            llm_decided = true;
            report.used_deepseek = true;
            let mut sent_peers: std::collections::HashSet<String> = std::collections::HashSet::new();
            if let Some(msgs) = parsed.get("messages").and_then(|m| m.as_array()) {
                for m in msgs {
                    let Some(to_peer) = m.get("to_peer").and_then(|x| x.as_str()).map(str::trim) else {
                        continue;
                    };
                    if !eligible_peers.contains(to_peer) || !sent_peers.insert(to_peer.to_string()) {
                        continue;
                    }
                    let item_ids: Vec<i64> = m
                        .get("item_ids")
                        .and_then(|x| x.as_array())
                        .map(|arr| {
                            arr.iter()
                                .filter_map(|v| v.as_i64())
                                .filter(|id| allowed_ids.contains(id))
                                .collect()
                        })
                        .unwrap_or_default();
                    if item_ids.is_empty() {
                        continue;
                    }
                    let subject = m
                        .get("subject")
                        .and_then(|x| x.as_str())
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(|s| s.chars().take(120).collect::<String>())
                        .unwrap_or_else(|| format!("Unblocked by #{closed_item_id}: {}", item_ids.iter().map(|i| format!("#{i}")).collect::<Vec<_>>().join(", ")));
                    let body = m
                        .get("body")
                        .and_then(|x| x.as_str())
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(|s| s.chars().take(1200).collect::<String>());
                    let Some(body) = body else {
                        continue;
                    };
                    if let Ok(sent) = mail::send_mail(
                        ws,
                        conn,
                        SendMailInput {
                            from_peer: crate::mail::SYSTEM_SENDER,
                            to_target: to_peer,
                            kind: "assign",
                            priority: "normal",
                            subject: &subject,
                            body: &body,
                            item_id: item_ids.first().copied(),
                            tier_hint: None,
                            thread_id: None,
                            artifact_path: None,
                            allow_nudge: true,
                        },
                    ) {
                        let mail_id = sent.messages.first().map(|x| x.id).unwrap_or(0);
                        report.mails_sent.push(FollowupMailSent {
                            mail_id,
                            to_peer: to_peer.to_string(),
                            subject,
                            item_ids,
                            via_deepseek: true,
                        });
                    }
                }
            }
        }
    }

    // 5. Deterministic fallback (only SQL-verified `newly_unblocked` items; never prose-only).
    if !llm_decided && !report.newly_unblocked.is_empty() {
        let mut by_peer: std::collections::BTreeMap<String, Vec<&FollowupItemHint>> =
            std::collections::BTreeMap::new();
        for h in &report.newly_unblocked {
            if let Some(ref target) = h.recommended_peer {
                if eligible_peers.contains(target) {
                    by_peer.entry(target.clone()).or_default().push(h);
                }
            }
        }
        for (to_peer, items) in by_peer {
            let item_ids: Vec<i64> = items.iter().map(|h| h.id).collect();
            let id_list = item_ids
                .iter()
                .map(|i| format!("#{i}"))
                .collect::<Vec<_>>()
                .join(", ");
            let subject = format!("Unblocked by #{closed_item_id}: {id_list}");
            let mut body = format!(
                "Item #{closed_item_id} ({}) just completed, clearing all SQL blockers on:\n",
                closed.status
            );
            for h in &items {
                let re_note = h
                    .reassigned_from_donor
                    .as_deref()
                    .map(|d| format!(" [reassigned from donor {d} by pacing]"))
                    .unwrap_or_default();
                let gpu_note = if h.gpu_affinity { " [GPU]" } else { "" };
                body.push_str(&format!(
                    "- #{} [{}|{}]{}{}: {} ({})\n",
                    h.id, h.status, h.priority, gpu_note, re_note, h.title, h.reason
                ));
            }
            body.push_str("\nSpawn a parallel worker subagent / launch job if ready, or tag `--labels hold` if parked.");
            if let Ok(sent) = mail::send_mail(
                ws,
                conn,
                SendMailInput {
                    from_peer: crate::mail::SYSTEM_SENDER,
                    to_target: &to_peer,
                    kind: "assign",
                    priority: "normal",
                    subject: &subject,
                    body: &body,
                    item_id: item_ids.first().copied(),
                    tier_hint: None,
                    thread_id: None,
                    artifact_path: None,
                    allow_nudge: true,
                },
            ) {
                let mail_id = sent.messages.first().map(|x| x.id).unwrap_or(0);
                report.mails_sent.push(FollowupMailSent {
                    mail_id,
                    to_peer,
                    subject,
                    item_ids,
                    via_deepseek: false,
                });
            }
        }
    }

    let _ = log_event(
        conn,
        "item.followups",
        actor,
        &format!(
            "Item #{closed_item_id} ({}): {} unblocked, {} prose hints, {} follow-up mail(s)",
            closed.status,
            report.newly_unblocked.len(),
            report.prose_hints.len(),
            report.mails_sent.len()
        ),
        serde_json::to_value(&report).ok().as_ref(),
    );

    Ok(report)
}

/// Format concise CLI follow-up lines for stdout on `item update --status done|cancelled` or `merge`.
pub fn format_followup_cli_lines(report: &ItemCompletionFollowupReport) -> Vec<String> {
    let mut lines = Vec::new();
    if report.newly_unblocked.is_empty()
        && report.partially_unblocked.is_empty()
        && report.parent_ready.is_none()
        && report.prose_hints.is_empty()
        && report.mails_sent.is_empty()
    {
        return lines;
    }
    lines.push(format!("Follow-ups unlocked by #{}:", report.closed_item_id));
    for h in &report.newly_unblocked {
        let gpu = if h.gpu_affinity { " [GPU]" } else { "" };
        let re = h
            .reassigned_from_donor
            .as_deref()
            .map(|d| format!(" (reassigned from donor {d} -> {})", h.recommended_peer.as_deref().unwrap_or("-")))
            .unwrap_or_default();
        lines.push(format!(
            "  [UNBLOCKED] #{} [{}|{}|owner={}]{}{}: {} — {}",
            h.id,
            h.status,
            h.priority,
            h.owner_peer.as_deref().unwrap_or("-"),
            gpu,
            re,
            h.title,
            h.reason
        ));
    }
    if let Some(ref p) = report.parent_ready {
        lines.push(format!(
            "  [PARENT READY] #{} [{}|owner={}]: {} — {}",
            p.id,
            p.status,
            p.owner_peer.as_deref().unwrap_or("-"),
            p.title,
            p.reason
        ));
    }
    for h in &report.partially_unblocked {
        lines.push(format!(
            "  [PARTIAL] #{} [{}|owner={}]: {} — {}",
            h.id,
            h.status,
            h.owner_peer.as_deref().unwrap_or("-"),
            h.title,
            h.reason
        ));
    }
    for h in &report.prose_hints {
        lines.push(format!(
            "  [PROSE HINT] #{} [{}|owner={}]: {} — {}",
            h.id,
            h.status,
            h.owner_peer.as_deref().unwrap_or("-"),
            h.title,
            h.reason
        ));
    }
    for m in &report.mails_sent {
        lines.push(format!(
            "  [AUTO-MAIL #{}] -> {} ({}): {}",
            m.mail_id,
            m.to_peer,
            if m.via_deepseek { "DeepSeek" } else { "SQL" },
            m.subject
        ));
    }
    lines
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
        assert!(is_cpu_only_resource_lock("export-mem"));
        assert!(is_cpu_only_resource_lock("EXPORT-MEM"));
        assert!(!is_cpu_only_resource_lock("gpu0"));
        assert!(!is_cpu_only_resource_lock("sparks"));
        assert!(!is_cpu_only_resource_lock("maxq"));
    }

    #[test]
    fn count_active_gpu_or_hw_work_ignores_export_mem_and_cpu_locks() {
        let tmp = tempfile::tempdir().unwrap();
        let toml = r#"[project]
name = "test"
state_dir = "peerswarm.state"
master = "agy"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"
"#;
        std::fs::write(tmp.path().join("peerswarm.toml"), toml).unwrap();
        let ws = Workspace::load_from_root(tmp.path().to_path_buf()).unwrap();
        std::fs::create_dir_all(&ws.work_dir).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();
        let now = Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

        // Held CPU/memory-only locks + running export-mem job must NOT count as GPU/HW work.
        conn.execute(
            "INSERT INTO resource_tickets (seq, resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, created_at, granted_at)
             VALUES (1, '[\"export-mem\",\"build\"]', 0, 0, 'held', 1, 1, 'agy', 'export', ?1, ?1)",
            params![now],
        )
        .unwrap();
        for res in ["build", "cpu-gate", "maxq-build", "export-mem"] {
            conn.execute(
                "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (1, ?1, 0)",
                params![res],
            )
            .unwrap();
        }
        conn.execute(
            "INSERT INTO jobs (id, name, unit_name, host, peer_id, workdir, locks_json, command, log_path, exit_file, status, notify_master, started_at)
             VALUES (1, 'aot-export', 'u1.service', 'local', 'agy', '.', '[\"export-mem\", \"build\"]', 'true', 'l', 'e', 'running', 0, ?1)",
            params![now],
        )
        .unwrap();
        assert_eq!(count_active_gpu_or_hw_work(&conn), (0, 0));

        // Adding a real GPU allocation and GPU-locked running job must count as (1, 1).
        conn.execute(
            "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (1, 'gpu0', 0)",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO jobs (id, name, unit_name, host, peer_id, workdir, locks_json, command, log_path, exit_file, status, notify_master, started_at)
             VALUES (2, 'gpu-bench', 'u2.service', 'local', 'agy', '.', '[\"gpu0\", \"export-mem\"]', 'true', 'l', 'e', 'running', 0, ?1)",
            params![now],
        )
        .unwrap();
        assert_eq!(count_active_gpu_or_hw_work(&conn), (1, 1));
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
        let burst_from: String = conn
            .query_row("SELECT from_peer FROM messages WHERE id = ?1", params![out.mail_id], |r| r.get(0))
            .unwrap();
        assert_eq!(burst_from, "system", "#700: a burst poke is sent from system, not operator");
        assert!(subject.contains("Burst mode for claude"));
        assert!(body.contains("Operator Burst Goal (HIGHEST PRIORITY)"));
        assert!(body.contains("#69 Hy4-flash audit"));
        assert!(body.contains("throttle_override=ON"));
    }

    #[test]
    fn parked_wip_does_not_hide_surplus_and_pokes_surface_stalled_and_overflow_milestones() {
        let tmp = tempfile::tempdir().unwrap();
        let toml = r#"[project]
name = "test"
state_dir = "peerswarm.state"
master = "agy"

[budget]
max_concurrent_wip_per_peer = 6

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-high"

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
        let now_s = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let stale_s = (now - chrono::Duration::minutes(90))
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let reset_codex = (now + chrono::Duration::hours(160))
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let reset_agy = (now + chrono::Duration::hours(120))
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

        // Codex: 98% left, 0 subs, 0 jobs -> massive surplus, even though it owns 8 parked WIP items!
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct = 98.0, five_hour_remaining_pct = 100.0, weekly_resets_at = ?1, last_checked_at = ?2 WHERE peer_id = 'codex' AND account_id = 'default'",
            params![reset_codex, now_s],
        ).unwrap();
        // Agy (master): 4% left -> DONOR!
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct = 4.0, five_hour_remaining_pct = 80.0, weekly_resets_at = ?1, last_checked_at = ?2 WHERE peer_id = 'agy' AND account_id = 'default'",
            params![reset_agy, now_s],
        ).unwrap();
        for peer in ["agy", "codex"] {
            conn.execute(
                "UPDATE peers SET status = 'idle', desired_state = 'running', schedule_state = 'active', last_seen_at = ?2 WHERE id = ?1",
                params![peer, now_s],
            ).unwrap();
        }

        // Create two open milestones: `v8` (active) and `backlog` (non-active open) + one closed `v7`.
        conn.execute(
            "INSERT INTO milestones (title, status, is_active, created_at, updated_at) VALUES ('v8', 'open', 1, ?1, ?1), ('backlog', 'open', 0, ?1, ?1), ('v7', 'closed', 0, ?1, ?1)",
            params![now_s],
        ).unwrap();
        let ms_v8: i64 = conn.query_row("SELECT id FROM milestones WHERE title='v8'", [], |r| r.get(0)).unwrap();
        let ms_backlog: i64 = conn.query_row("SELECT id FROM milestones WHERE title='backlog'", [], |r| r.get(0)).unwrap();
        let ms_v7: i64 = conn.query_row("SELECT id FROM milestones WHERE title='v7'", [], |r| r.get(0)).unwrap();

        // Give codex 7 parked `in_progress` items (including 1 GPU stalled 90m + 1 with a running job) + 2 `review` items => active_wip = 9 > 6!
        conn.execute(
            "INSERT INTO items (title, kind, status, priority, tier, milestone_id, owner_peer, labels, created_at, updated_at) VALUES ('ERNIE E3 GPU stalled', 'feature', 'in_progress', 'p1', 'standard', ?1, 'codex', 'gpu', ?2, ?2)",
            params![ms_v8, stale_s],
        ).unwrap();
        let stalled_gpu_id = conn.last_insert_rowid();

        conn.execute(
            "INSERT INTO items (title, kind, status, priority, tier, milestone_id, owner_peer, labels, created_at, updated_at) VALUES ('Active running job lane', 'task', 'in_progress', 'p1', 'standard', ?1, 'codex', '', ?2, ?2)",
            params![ms_v8, stale_s],
        ).unwrap();
        let active_job_item_id = conn.last_insert_rowid();
        conn.execute(
            "INSERT INTO jobs (name, unit_name, host, peer_id, item_id, workdir, locks_json, command, log_path, exit_file, status, started_at) VALUES ('codex-live', 'unit-live-1', 'local', 'codex', ?1, '/tmp', '[]', 'echo hi', '/tmp/j.log', '/tmp/j.exit', 'running', ?2)",
            params![active_job_item_id, now_s],
        ).unwrap();

        for i in 0..5 {
            conn.execute(
                "INSERT INTO items (title, kind, status, priority, tier, milestone_id, owner_peer, labels, created_at, updated_at) VALUES (?1, 'task', 'in_progress', 'p2', 'standard', ?2, 'codex', '', ?3, ?3)",
                params![format!("Parked lane {i}"), ms_backlog, stale_s],
            ).unwrap();
        }
        for i in 0..2 {
            conn.execute(
                "INSERT INTO items (title, kind, status, priority, tier, milestone_id, owner_peer, labels, created_at, updated_at) VALUES (?1, 'bug', 'review', 'p2', 'standard', ?2, 'codex', '', ?3, ?3)",
                params![format!("In review {i}"), ms_v8, stale_s],
            ).unwrap();
        }

        // Open candidates: 1 in active `v8`, 1 in `backlog` (overflow!), 1 in closed `v7` (must be excluded).
        conn.execute(
            "INSERT INTO items (title, kind, status, priority, tier, milestone_id, owner_peer, labels, created_at, updated_at) VALUES ('Active v8 bug', 'bug', 'open', 'p2', 'standard', ?1, 'codex', '', ?2, ?2)",
            params![ms_v8, now_s],
        ).unwrap();
        let open_v8_id = conn.last_insert_rowid();
        conn.execute(
            "INSERT INTO items (title, kind, status, priority, tier, milestone_id, owner_peer, labels, created_at, updated_at) VALUES ('Backlog P1 feature', 'feature', 'open', 'p1', 'standard', ?1, NULL, '', ?2, ?2)",
            params![ms_backlog, now_s],
        ).unwrap();
        let open_backlog_id = conn.last_insert_rowid();
        conn.execute(
            "INSERT INTO items (title, kind, status, priority, tier, milestone_id, owner_peer, labels, created_at, updated_at) VALUES ('Closed v7 leftover', 'task', 'open', 'p0', 'standard', ?1, NULL, '', ?2, ?2)",
            params![ms_v7, now_s],
        ).unwrap();
        let open_v7_id = conn.last_insert_rowid();

        let gpu_plan = build_scheduling_poke_plan_at(
            &ws,
            &conn,
            SchedulingPokeKind::GpuIdle,
            now,
            Some(45),
        )
        .unwrap();

        // 1. Codex MUST still be SURPLUS & selector (not disqualified by wip=9/6 when live_exec=1 < 6!).
        assert!(
            gpu_plan.surplus_peers.contains(&"codex".to_string()),
            "codex with 9 parked WIP and live_exec=1 must remain SURPLUS: {:?}",
            gpu_plan.peers
        );
        assert_eq!(
            gpu_plan.selector_peer.as_deref(),
            Some("codex"),
            "GPU poke must route to surplus codex, not donor master agy"
        );
        // 2. Stalled GPU in_progress item surfaces #1; item with running job is NOT marked stalled!
        assert!(
            !gpu_plan.stalled_in_progress.is_empty(),
            "stalled in_progress items must be surfaced"
        );
        assert_eq!(
            gpu_plan.stalled_in_progress[0].id, stalled_gpu_id,
            "stalled GPU in_progress item must rank #1 on GpuIdle poke"
        );
        assert!(
            !gpu_plan
                .stalled_in_progress
                .iter()
                .any(|s| s.id == active_job_item_id),
            "in_progress item with an active running job must NOT appear as stalled"
        );
        assert!(gpu_plan.body.contains("### Stalled In-Progress Lanes"));
        assert!(gpu_plan.body.contains("### Action Required (GPU idle"));

        // 3. Candidates include BOTH active `v8` (first!) AND clearly marked `backlog` overflow, excluding closed `v7`.
        let cand_ids: Vec<i64> = gpu_plan.candidates.iter().map(|c| c.id).collect();
        assert_eq!(
            cand_ids,
            vec![open_v8_id, open_backlog_id],
            "active v8 candidate must rank before backlog overflow, and closed v7 must be excluded"
        );
        assert!(!cand_ids.contains(&open_v7_id));
        assert!(gpu_plan.body.contains("ms:v8 (active)"));
        assert!(gpu_plan.body.contains("ms:backlog (other)"));
    }

    #[test]
    fn item_completion_followups_skip_donor_reassign_by_pacing_handle_cancelled_and_prose() {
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
        let now_s = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let reset = (now + chrono::Duration::hours(120))
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        // Codex: 96% left -> SURPLUS (and NOT master!)
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct = 96.0, five_hour_remaining_pct = 100.0, weekly_resets_at = ?1, last_checked_at = ?2 WHERE peer_id = 'codex' AND account_id = 'default'",
            params![reset, now_s],
        ).unwrap();
        // Claude: 3% left -> DONOR!
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct = 3.0, five_hour_remaining_pct = 80.0, weekly_resets_at = ?1, last_checked_at = ?2 WHERE peer_id = 'claude' AND account_id = 'default'",
            params![reset, now_s],
        ).unwrap();
        // Agy (master): 70% left -> balanced/lower surplus than codex
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct = 70.0, five_hour_remaining_pct = 90.0, weekly_resets_at = ?1, last_checked_at = ?2 WHERE peer_id = 'agy' AND account_id = 'default'",
            params![reset, now_s],
        ).unwrap();
        for peer in ["agy", "claude", "codex"] {
            conn.execute(
                "UPDATE peers SET status = 'idle', desired_state = 'running', schedule_state = 'active', last_seen_at = ?2 WHERE id = ?1",
                params![peer, now_s],
            ).unwrap();
        }

        // Parent umbrella + two blockers (one cancelled, one just done!)
        conn.execute(
            "INSERT INTO items (title, kind, status, priority, tier, owner_peer, created_at, updated_at) VALUES ('Umbrella', 'feature', 'blocked', 'p1', 'standard', 'agy', ?1, ?1)",
            params![now_s],
        ).unwrap();
        let parent_id = conn.last_insert_rowid();
        conn.execute(
            "INSERT INTO items (title, kind, status, priority, tier, parent_id, owner_peer, created_at, updated_at) VALUES ('Cancelled dep', 'task', 'cancelled', 'p2', 'standard', ?1, 'agy', ?2, ?2)",
            params![parent_id, now_s],
        ).unwrap();
        let cancelled_id = conn.last_insert_rowid();
        conn.execute(
            "INSERT INTO items (title, kind, status, priority, tier, parent_id, owner_peer, created_at, updated_at) VALUES ('Blocker just merged', 'feature', 'done', 'p1', 'standard', ?1, 'agy', ?2, ?2)",
            params![parent_id, now_s],
        ).unwrap();
        let closed_id = conn.last_insert_rowid();

        // 1. Unpinned dependent owned by DONOR claude (blocked by both `closed_id` and `cancelled_id`):
        //    must be unblocked (cancelled doesn't block!), donor-skipped, auto-reassigned to SURPLUS codex (NOT master agy!), and emailed to codex!
        conn.execute(
            "INSERT INTO items (title, kind, status, priority, tier, owner_peer, labels, created_at, updated_at) VALUES ('Follow-up GPU kernel', 'perf', 'open', 'p1', 'standard', 'claude', 'gpu', ?1, ?1)",
            params![now_s],
        ).unwrap();
        let unpinned_dep = conn.last_insert_rowid();
        conn.execute("INSERT INTO item_deps (blocker_id, blocked_id) VALUES (?1, ?2), (?3, ?2)", params![closed_id, unpinned_dep, cancelled_id]).unwrap();

        // 2. Pinned dependent owned by DONOR claude (`pin:claude`): must NOT be reassigned and must NOT email donor claude!
        conn.execute(
            "INSERT INTO items (title, kind, status, priority, tier, owner_peer, labels, created_at, updated_at) VALUES ('Fable UX tweak', 'feature', 'open', 'p2', 'premium', 'claude', 'pin:claude', ?1, ?1)",
            params![now_s],
        ).unwrap();
        let pinned_dep = conn.last_insert_rowid();
        conn.execute("INSERT INTO item_deps (blocker_id, blocked_id) VALUES (?1, ?2)", params![closed_id, pinned_dep]).unwrap();

        // 3. Prose-linked item mentioning `#{closed_id}` with wait cue (no SQL dep)
        conn.execute(
            "INSERT INTO items (title, kind, status, priority, tier, owner_peer, created_at, updated_at) VALUES ('Informal wait item', 'bug', 'open', 'p2', 'standard', 'codex', ?1, ?1)",
            params![now_s],
        ).unwrap();
        let prose_id = conn.last_insert_rowid();
        crate::pm::add_comment(&conn, prose_id, "codex", &format!("Waiting on #{closed_id} to land before starting.")).unwrap();

        let rep = handle_item_completion_followups(&ws, &conn, closed_id, "agy", false).unwrap();
        assert_eq!(rep.newly_unblocked.len(), 2);
        let u = rep.newly_unblocked.iter().find(|h| h.id == unpinned_dep).unwrap();
        assert_eq!(u.recommended_peer.as_deref(), Some("codex"), "must reassign donor item to surplus codex, not master agy");
        assert_eq!(u.reassigned_from_donor.as_deref(), Some("claude"));
        assert_eq!(crate::pm::get_item(&conn, unpinned_dep).unwrap().owner_peer.as_deref(), Some("codex"));

        let p = rep.newly_unblocked.iter().find(|h| h.id == pinned_dep).unwrap();
        assert_eq!(p.recommended_peer, None, "pinned donor item must stay skipped");
        assert_eq!(crate::pm::get_item(&conn, pinned_dep).unwrap().owner_peer.as_deref(), Some("claude"));

        assert_eq!(rep.parent_ready.as_ref().map(|x| x.id), Some(parent_id), "parent with all children done/cancelled must surface");
        assert_eq!(rep.prose_hints.len(), 1);
        assert_eq!(rep.prose_hints[0].id, prose_id);

        // Exactly 1 auto-mail sent — to `codex` ONLY (never donor `claude`, never actor `agy`)!
        assert_eq!(rep.mails_sent.len(), 1);
        assert_eq!(rep.mails_sent[0].to_peer, "codex");
        let unblocked_from: String = conn
            .query_row("SELECT from_peer FROM messages WHERE id = ?1", params![rep.mails_sent[0].mail_id], |r| r.get(0))
            .unwrap();
        assert_eq!(unblocked_from, "system", "#700: an unblocked notice is sent from system");
        assert_eq!(rep.mails_sent[0].item_ids, vec![unpinned_dep]);
        assert!(mail::inbox(&conn, "claude", true, 10).unwrap().is_empty());
        assert!(mail::inbox(&conn, "agy", true, 10).unwrap().is_empty());
    }

    #[test]
    fn detached_shell_jobs_do_not_disqualify_under_burning_peer_from_surplus() {
        let tmp = tempfile::tempdir().unwrap();
        let toml = r#"[project]
name = "test"
state_dir = "peerswarm.state"
master = "agy"

[budget]
max_concurrent_wip_per_peer = 6
pacing_poke_min_surplus_pct = 5.0

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-high"

[peers.codex]
cli = "codex"
vendor = "openai"
model = "gpt-6.2-sol"
plan_usd = 500
"#;
        std::fs::write(tmp.path().join("peerswarm.toml"), toml).unwrap();
        let ws = crate::config::Workspace::load_from_root(tmp.path().to_path_buf()).unwrap();
        std::fs::create_dir_all(&ws.work_dir).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();

        let now = Utc::now();
        let now_s = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let reset_far = (now + chrono::Duration::hours(160)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

        // Codex is under-burning at 98% weekly with 0 subagents, but has 10 running detached shell jobs (> max_wip=6).
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct = 98.0, weekly_resets_at = ?1, last_checked_at = ?2 WHERE peer_id = 'codex'",
            params![reset_far, now_s],
        ).unwrap();
        // Agy is low/donor at 4% weekly.
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct = 4.0, weekly_resets_at = ?1, last_checked_at = ?2 WHERE peer_id = 'agy'",
            params![reset_far, now_s],
        ).unwrap();
        for i in 0..10 {
            conn.execute(
                "INSERT INTO jobs (name, unit_name, host, peer_id, workdir, locks_json, command, log_path, exit_file, status, started_at)
                 VALUES (?1, ?2, 'maxq', 'codex', '/tmp', '[]', 'sleep 999', '/tmp/j.log', 'maxq:/tmp/j.exit', 'running', ?3)",
                params![format!("detached-{i}"), format!("unit-detached-{i}.service"), now_s],
            ).unwrap();
        }
        conn.execute(
            "INSERT INTO items (title, kind, status, priority, tier, created_at, updated_at) VALUES ('Open feature', 'feature', 'open', 'p1', 'standard', ?1, ?1)",
            params![now_s],
        ).unwrap();

        let plan = build_scheduling_poke_plan_at(&ws, &conn, SchedulingPokeKind::PacingSurplus, now, None).unwrap();
        let cx = plan.peers.iter().find(|p| p.peer_id == "codex").unwrap();
        assert_eq!(cx.running_jobs, 10);
        assert_eq!(cx.running_subagents, 0);
        assert_eq!(cx.live_exec, 0, "detached shell jobs consume 0 LLM tokens and must not inflate live_exec");
        assert_eq!(cx.role, "surplus", "under-burning codex with 0 subagents must remain SURPLUS despite 10 shell jobs: {:?}", cx);
        assert_eq!(plan.selector_peer.as_deref(), Some("codex"));

        // Once codex actually has 6 running LLM subagents (== max_wip), it IS capped out of surplus.
        for i in 0..6 {
            conn.execute(
                "INSERT INTO subagents (id, peer_id, parent_session_id, name, role, model, brief, status, started_at, last_seen_at)
                 VALUES (?1, 'codex', 'main', ?2, 'worker', 'gpt-6.2-sol', 'work', 'running', ?3, ?3)",
                params![format!("codex:sub-{i}"), format!("sub-{i}"), now_s],
            ).unwrap();
        }
        let plan_busy = build_scheduling_poke_plan_at(&ws, &conn, SchedulingPokeKind::PacingSurplus, now, None).unwrap();
        let cx_busy = plan_busy.peers.iter().find(|p| p.peer_id == "codex").unwrap();
        assert_eq!(cx_busy.live_exec, 6);
        assert_eq!(cx_busy.role, "balanced", "codex with 6/6 live subagents must leave SURPLUS");
    }

    #[test]
    fn gpu_payload_labels_and_live_hw_fit_distinguish_rtx_2rtx_sparks_offgrid_and_cpu() {
        assert_eq!(item_gpu_payload("perf", "cpu-only"), GpuPayload::None);
        assert_eq!(item_gpu_payload("feature", ""), GpuPayload::None);
        assert_eq!(item_gpu_payload("feature", "rtx"), GpuPayload::Rtx);
        assert_eq!(item_gpu_payload("perf", ""), GpuPayload::Rtx);
        assert_eq!(item_gpu_payload("feature", "2rtx,v8"), GpuPayload::TwoRtx);
        assert_eq!(item_gpu_payload("perf", "tp2"), GpuPayload::TwoRtx);
        assert_eq!(item_gpu_payload("feature", "sparks"), GpuPayload::Sparks);
        assert_eq!(item_gpu_payload("perf", "sparks-only"), GpuPayload::Sparks);
        assert_eq!(item_gpu_payload("task", "gb10"), GpuPayload::Sparks);

        let tmp = tempfile::tempdir().unwrap();
        let toml = r#"[project]
name = "test"
state_dir = "peerswarm.state"
master = "agy"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-high"

[resources]
order = ["sparks", "gpu0", "gpu1", "kakapo", "cassowary"]

[resources.definitions.sparks]
capacity = 1
description = "Serving Spark pool"

[resources.definitions.gpu0]
capacity = 1
description = "raptor RTX GPU 0"

[resources.definitions.gpu1]
capacity = 1
description = "raptor RTX GPU 1"

[resources.definitions.kakapo]
capacity = 1
description = "LAN-only GB10 build seed"

[resources.definitions.cassowary]
capacity = 2
description = "LAN-only GB10 build seed"

[resources.pools.lan_seeds]
members = ["kakapo", "cassowary"]
"#;
        std::fs::write(tmp.path().join("peerswarm.toml"), toml).unwrap();
        let ws = crate::config::Workspace::load_from_root(tmp.path().to_path_buf()).unwrap();
        std::fs::create_dir_all(&ws.work_dir).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();
        let now_s = Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

        // Hold gpu0, gpu1, sparks, and kakapo — leave only off-grid cassowary free!
        conn.execute(
            "INSERT INTO resource_tickets (seq, owner, pid, pid_start_ticks, resources_json, state, created_at)
             VALUES (1, 'agy', 1, 1, '[\"gpu0\",\"gpu1\",\"sparks\",\"kakapo\"]', 'held', ?1)",
            params![now_s],
        ).unwrap();
        for res in ["gpu0", "gpu1", "sparks", "kakapo"] {
            conn.execute(
                "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (1, ?1, 0)",
                params![res],
            ).unwrap();
        }
        let hw1 = live_hardware_availability(&ws, &conn);
        assert_eq!((hw1.rtx_free, hw1.rtx_total), (0, 2));
        assert!(!hw1.fits_now(GpuPayload::Rtx));
        assert!(!hw1.fits_now(GpuPayload::TwoRtx));
        assert!(hw1.fits_now(GpuPayload::Sparks), "off-grid cassowary free must allow sparks-only work: {:?}", hw1);
        assert_eq!(hw1.sparks_free_locks, vec!["cassowary".to_string()]);
        assert!(hw1.fits_now(GpuPayload::None));

        // Free gpu0 -> 1x RTX fits, 2x RTX still does not.
        conn.execute("DELETE FROM resource_allocations WHERE resource = 'gpu0'", []).unwrap();
        let hw2 = live_hardware_availability(&ws, &conn);
        assert_eq!(hw2.rtx_free, 1);
        assert!(hw2.fits_now(GpuPayload::Rtx));
        assert!(!hw2.fits_now(GpuPayload::TwoRtx));

        // Free gpu1 -> 2x RTX fits, until a queued waiter appears on gpu1.
        conn.execute("DELETE FROM resource_allocations WHERE resource = 'gpu1'", []).unwrap();
        let hw3 = live_hardware_availability(&ws, &conn);
        assert_eq!(hw3.rtx_free, 2);
        assert!(hw3.fits_now(GpuPayload::TwoRtx));
        conn.execute(
            "INSERT INTO resource_tickets (seq, owner, pid, pid_start_ticks, resources_json, state, created_at)
             VALUES (2, 'claude', 2, 2, '[\"gpu1\"]', 'queued', ?1)",
            params![now_s],
        ).unwrap();
        let hw4 = live_hardware_availability(&ws, &conn);
        assert_eq!((hw4.rtx_free, hw4.rtx_queued), (1, 1));
        assert!(hw4.fits_now(GpuPayload::Rtx));
        assert!(!hw4.fits_now(GpuPayload::TwoRtx));
        assert!(
            hw4.hol_blocked.is_empty(),
            "single-resource queued waiter must not flag HOL-blocked: {:?}",
            hw4.hol_blocked
        );

        // Replace single-resource gpu1 waiter with multi-resource sparks+gpu1 head while sparks is held:
        // live_hardware_availability + summary() must surface HOL-blocked!
        let rel_ep = crate::models::now_epoch() + 3600.0;
        conn.execute(
            "UPDATE resource_tickets SET release_by_epoch = ?1 WHERE seq = 1",
            params![rel_ep],
        ).unwrap();
        conn.execute(
            "UPDATE resource_tickets SET resources_json = '[\"sparks\",\"gpu1\"]' WHERE seq = 2",
            [],
        ).unwrap();
        let hw5 = live_hardware_availability(&ws, &conn);
        assert_eq!(hw5.hol_blocked.len(), 1, "expected gpu1 HOL-blocked: {:?}", hw5);
        assert!(
            hw5.hol_blocked[0].starts_with("gpu1(#2->sparks,~"),
            "unexpected hol_blocked tag: {:?}",
            hw5.hol_blocked
        );
        assert!(
            hw5.summary().contains("HOL-blocked=[gpu1(#2->sparks,~"),
            "scheduling poke hw_summary must surface HOL-blocked: {}",
            hw5.summary()
        );

        // Review #3136 NIT #2: counting-pool Spark seed (cassowary cap=3) with a non-exclusive
        // sparks+cassowary waiter still has 2 open bypass slots -> must NOT be reported as
        // HOL-blocked; adding an exclusive cassowary waiter behind it exhausts bypass slots ->
        // now MUST appear in hol_blocked!
        conn.execute(
            "INSERT INTO resource_tickets (seq, owner, pid, pid_start_ticks, resources_json, exclusive, state, created_at)
             VALUES (3, 'wip-distribute', 3, 3, '[\"sparks\",\"cassowary\"]', 0, 'queued', ?1)",
            params![now_s],
        ).unwrap();
        let hw6 = live_hardware_availability(&ws, &conn);
        assert!(
            !hw6.hol_blocked.iter().any(|s| s.starts_with("cassowary(")),
            "counting pool with open bypass slots must not report HOL-blocked in scheduling pokes: {:?}",
            hw6.hol_blocked
        );
        conn.execute(
            "INSERT INTO resource_tickets (seq, owner, pid, pid_start_ticks, resources_json, exclusive, state, created_at)
             VALUES (4, 'codex', 4, 4, '[\"cassowary\"]', 1, 'queued', ?1)",
            params![now_s],
        ).unwrap();
        let hw7 = live_hardware_availability(&ws, &conn);
        assert!(
            hw7.hol_blocked.iter().any(|s| s.starts_with("cassowary(#3->sparks,~")),
            "counting pool with 0 bypass slots must report HOL-blocked in scheduling pokes: {:?}",
            hw7.hol_blocked
        );
    }

    #[test]
    fn soft_pacing_hint_fires_only_for_surplus_peers_and_ranks_by_free_hw() {
        let tmp = tempfile::tempdir().unwrap();
        let toml = r#"[project]
name = "test"
state_dir = "peerswarm.state"
master = "agy"

[budget]
max_concurrent_wip_per_peer = 6
pacing_poke_min_surplus_pct = 5.0

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-high"

[peers.codex]
cli = "codex"
vendor = "openai"
model = "gpt-6.2-sol"
plan_usd = 500

[resources]
order = ["sparks", "gpu0", "gpu1", "cassowary"]

[resources.definitions.sparks]
capacity = 1
description = "Serving Spark pool"

[resources.definitions.gpu0]
capacity = 1
description = "raptor RTX GPU 0"

[resources.definitions.gpu1]
capacity = 1
description = "raptor RTX GPU 1"

[resources.definitions.cassowary]
capacity = 2
description = "LAN-only GB10 build seed"

[resources.pools.lan_seeds]
members = ["cassowary"]
"#;
        std::fs::write(tmp.path().join("peerswarm.toml"), toml).unwrap();
        let ws = crate::config::Workspace::load_from_root(tmp.path().to_path_buf()).unwrap();
        std::fs::create_dir_all(&ws.work_dir).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();

        let now = Utc::now();
        let now_s = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let reset_far = (now + chrono::Duration::hours(160)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct = 98.0, weekly_resets_at = ?1, last_checked_at = ?2 WHERE peer_id = 'codex'",
            params![reset_far, now_s],
        ).unwrap();
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct = 4.0, weekly_resets_at = ?1, last_checked_at = ?2 WHERE peer_id = 'agy'",
            params![reset_far, now_s],
        ).unwrap();

        // Occupy both RTX GPUs; leave cassowary (off-grid Spark) free.
        conn.execute(
            "INSERT INTO resource_tickets (seq, owner, pid, pid_start_ticks, resources_json, state, created_at)
             VALUES (1, 'agy', 1, 1, '[\"gpu0\",\"gpu1\",\"sparks\"]', 'held', ?1)",
            params![now_s],
        ).unwrap();
        for res in ["gpu0", "gpu1", "sparks"] {
            conn.execute(
                "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (1, ?1, 0)",
                params![res],
            ).unwrap();
        }

        // Open candidates: P0 2rtx (busy), P1 sparks-only (fits!), P1 cpu-only (fits!), P0 pinned to agy (excluded).
        conn.execute(
            "INSERT INTO items (title, kind, status, priority, tier, labels, created_at, updated_at) VALUES ('Dual RTX sweep', 'perf', 'open', 'p0', 'standard', '2rtx', ?1, ?1)",
            params![now_s],
        ).unwrap();
        let id_2rtx = conn.last_insert_rowid();
        conn.execute(
            "INSERT INTO items (title, kind, status, priority, tier, labels, created_at, updated_at) VALUES ('Spark off-grid kernel check', 'perf', 'open', 'p1', 'standard', 'sparks', ?1, ?1)",
            params![now_s],
        ).unwrap();
        let id_sparks = conn.last_insert_rowid();
        conn.execute(
            "INSERT INTO items (title, kind, status, priority, tier, labels, created_at, updated_at) VALUES ('CPU parser cleanup', 'feature', 'open', 'p1', 'standard', 'cpu-only', ?1, ?1)",
            params![now_s],
        ).unwrap();
        let id_cpu = conn.last_insert_rowid();
        conn.execute(
            "INSERT INTO items (title, kind, status, priority, tier, labels, created_at, updated_at) VALUES ('Agy exclusive', 'feature', 'open', 'p0', 'standard', 'pin:agy', ?1, ?1)",
            params![now_s],
        ).unwrap();
        let id_agy_pin = conn.last_insert_rowid();

        // Donor peer gets NO soft pacing hint.
        assert!(build_soft_pacing_hint_at(&ws, &conn, "agy", now).unwrap().is_none());

        // Surplus codex gets soft pacing hint with fitting items (sparks + cpu) ranked BEFORE busy 2rtx, excluding pin:agy.
        let hint = build_soft_pacing_hint_at(&ws, &conn, "codex", now)
            .unwrap()
            .expect("surplus codex must receive soft pacing hint");
        let ids: Vec<i64> = hint.candidates.iter().map(|c| c.id).collect();
        assert!(!ids.contains(&id_agy_pin), "pin:agy must not be suggested to codex: {ids:?}");
        assert_eq!(ids, vec![id_sparks, id_cpu, id_2rtx], "fitting sparks+cpu items must rank ahead of busy 2rtx: {:?}", hint.candidates);
        let txt = format_soft_pacing_hint(&hint);
        assert!(txt.contains("[pacing] codex is SURPLUS"), "txt:\n{txt}");
        assert!(txt.contains("|SPARKS]"), "txt:\n{txt}");
        assert!(txt.contains("|CPU]"), "txt:\n{txt}");
        assert!(txt.contains("|2RTX:busy]"), "txt:\n{txt}");

        // Once codex saturates 6/6 subagents, hint disappears cleanly.
        for i in 0..6 {
            conn.execute(
                "INSERT INTO subagents (id, peer_id, parent_session_id, name, role, model, brief, status, started_at, last_seen_at)
                 VALUES (?1, 'codex', 'main', ?2, 'worker', 'gpt-6.2-sol', 'work', 'running', ?3, ?3)",
                params![format!("codex:s-{i}"), format!("s-{i}"), now_s],
            ).unwrap();
        }
        assert!(build_soft_pacing_hint_at(&ws, &conn, "codex", now).unwrap().is_none());
    }

    #[test]
    fn test_codex_subagent_completion_wakeup_debounce_batch_and_pacing() {
        let dir = tempfile::tempdir().unwrap();
        let toml = r#"[project]
name = "subagent-wakeup"
state_dir = "peerswarm.state"
master = "agy"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-high"
plan_usd = 200

[peers.claude]
cli = "claude"
vendor = "anthropic"
model = "opus"
plan_usd = 200

[peers.codex]
cli = "codex"
vendor = "openai"
model = "gpt-6.2-sol"
plan_usd = 500
"#;
        std::fs::write(dir.path().join("peerswarm.toml"), toml).unwrap();
        let ws = crate::config::Workspace::load_from_root(dir.path().to_path_buf()).unwrap();
        std::fs::create_dir_all(&ws.work_dir).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();

        let now = Utc::now();
        let now_s = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let reset_far = (now + chrono::Duration::hours(150))
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

        for peer in ["agy", "claude", "codex"] {
            conn.execute(
                "UPDATE peers SET desired_state = 'running', schedule_state = 'active', status = 'idle', breaker_state = 'closed' WHERE id = ?1",
                params![peer],
            )
            .unwrap();
        }
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct = 97.0, weekly_resets_at = ?1, last_checked_at = ?2 WHERE peer_id = 'codex'",
            params![reset_far, now_s],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO items (title, kind, status, priority, tier, labels, created_at, updated_at)
             VALUES ('CPU parser follow-up', 'feature', 'open', 'p1', 'standard', 'cpu-only', ?1, ?1)",
            params![now_s],
        )
        .unwrap();
        let open_id = conn.last_insert_rowid();

        let make_health = |peer: &str, cli: &str, status: &str, waking: i64, last_nudge: Option<String>| tmux::PeerHealth {
            id: peer.to_string(),
            vendor: if cli == "codex" { "openai" } else { "anthropic" }.to_string(),
            role: "coordinator".to_string(),
            cli: cli.to_string(),
            model: if cli == "codex" { "gpt-6.2-sol" } else { "opus" }.to_string(),
            supported_tiers: vec!["fast".to_string(), "standard".to_string(), "premium".to_string()],
            active_account_id: Some("default".to_string()),
            desired_state: "running".to_string(),
            schedule_state: "active".to_string(),
            schedule_note: None,
            restart_count: 0,
            last_restart_at: None,
            tmux_target: format!("test-{peer}"),
            pane_alive: true,
            pane_pid: Some(12345),
            child_count: 0,
            waiter_alive: false,
            status: status.to_string(),
            breaker_state: "closed".to_string(),
            breaker_reason: None,
            unacked_count: waking,
            waking_unacked_count: waking,
            oldest_unacked_age_secs: if waking > 0 { Some(30) } else { None },
            oldest_unacked_created_at: None,
            last_heartbeat_at: Some(now_s.clone()),
            last_nudge_at: last_nudge,
            nudge_count: 1,
            active_item_id: None,
            diagnostic: None,
            status_evidence: None,
            status_evidence_hash: None,
            status_dismissed: false,
        };

        // Historical completion before initial watermark seed must NOT trigger wakeup.
        let t_old = (now - chrono::Duration::minutes(2)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        conn.execute(
            "INSERT INTO subagents (id, peer_id, parent_session_id, name, role, model, brief, status, started_at, last_seen_at, ended_at)
             VALUES ('codex:old', 'codex', 'main', 'old_worker', 'worker', 'gpt-6.2-sol', 'done', 'completed', ?1, ?1, ?1)",
            params![t_old],
        )
        .unwrap();
        let h_idle = make_health("codex", "codex", "idle", 0, Some(t_old.clone()));
        assert!(
            check_subagent_completion_wakeup_at(&ws, &conn, "codex", &h_idle, now)
                .unwrap()
                .is_none(),
            "first check should seed watermark without waking on historical subagents"
        );

        // Two subagents complete 10s apart AFTER watermark.
        let t1 = now + chrono::Duration::seconds(10);
        let t2 = now + chrono::Duration::seconds(20);
        let t1_s = t1.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let t2_s = t2.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        conn.execute(
            "INSERT INTO subagents (id, peer_id, parent_session_id, name, role, model, brief, status, started_at, last_seen_at, ended_at)
             VALUES ('codex:w1', 'codex', 'main', 'ergo_kernels237', 'worker', 'gpt-6.2-astra', 'done', 'completed', ?1, ?1, ?1)",
            params![t1_s],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO subagents (id, peer_id, parent_session_id, name, role, model, brief, status, started_at, last_seen_at, ended_at)
             VALUES ('codex:w2', 'codex', 'main', 'ernie_union224', 'worker', 'gpt-6.2-sol', 'err', 'failed', ?1, ?1, ?1)",
            params![t2_s],
        )
        .unwrap();

        // Within 25s debounce (t2 + 10s) -> waits cleanly.
        assert!(
            check_subagent_completion_wakeup_at(&ws, &conn, "codex", &h_idle, t2 + chrono::Duration::seconds(10))
                .unwrap()
                .is_none()
        );

        // Non-codex peer (claude) -> never uses Codex wakeup.
        let h_claude = make_health("claude", "claude", "idle", 0, None);
        assert!(
            check_subagent_completion_wakeup_at(&ws, &conn, "claude", &h_claude, t2 + chrono::Duration::seconds(35))
                .unwrap()
                .is_none()
        );

        // Busy coordinator or pending waking mail -> defers cleanly.
        let h_busy = make_health("codex", "codex", "busy", 0, Some(t_old.clone()));
        assert!(
            check_subagent_completion_wakeup_at(&ws, &conn, "codex", &h_busy, t2 + chrono::Duration::seconds(35))
                .unwrap()
                .is_none()
        );
        let h_mail = make_health("codex", "codex", "idle", 1, Some(t_old.clone()));
        assert!(
            check_subagent_completion_wakeup_at(&ws, &conn, "codex", &h_mail, t2 + chrono::Duration::seconds(35))
                .unwrap()
                .is_none()
        );

        // Idle with >=25s debounce elapsed -> batches both workers + attaches single-line [pacing: ...] suffix!
        let cand = check_subagent_completion_wakeup_at(&ws, &conn, "codex", &h_idle, t2 + chrono::Duration::seconds(35))
            .unwrap()
            .expect("idle codex must wake after 25s debounce");
        assert_eq!(cand.completed_names, vec!["ergo_kernels237", "ernie_union224 (failed)"]);
        assert_eq!(cand.newest_ended_at, t2_s);
        assert!(cand.has_pacing_hint);
        assert!(!cand.nudge_text.contains('\n'), "tmux nudge must be single-line: {}", cand.nudge_text);
        assert!(cand.nudge_text.contains("ergo_kernels237, ernie_union224 (failed)"));
        assert!(cand.nudge_text.contains("peerswarm mail send --from codex --to operator --kind chat"), "nudge: {}", cand.nudge_text);
        assert!(cand.nudge_text.contains("peerswarm ask create"), "nudge: {}", cand.nudge_text);
        assert!(cand.nudge_text.contains("request_user_input*"), "nudge: {}", cand.nudge_text);
        assert!(cand.nudge_text.contains(&format!("#{open_id}(")), "nudge: {}", cand.nudge_text);

        // When a plain mail nudge arrives AFTER newest_ended_at while codex is at subs=0 and did
        // NOT start any new subagent/job, it must NOT swallow the completion! Wait 25s after the
        // mail nudge, then still wake codex to collect its completed subagent.
        let t_nudged = (t2 + chrono::Duration::seconds(5)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let h_mail_nudged = make_health("codex", "codex", "idle", 0, Some(t_nudged));
        // Only 10s after the mail nudge -> still inside post-nudge settle debounce.
        assert!(
            check_subagent_completion_wakeup_at(&ws, &conn, "codex", &h_mail_nudged, t2 + chrono::Duration::seconds(15))
                .unwrap()
                .is_none()
        );
        // 30s after the mail nudge with subs=0 -> MUST still wake so completed subagents aren't dropped!
        let still_wakes = check_subagent_completion_wakeup_at(&ws, &conn, "codex", &h_mail_nudged, t2 + chrono::Duration::seconds(35))
            .unwrap()
            .expect("plain mail nudge at subs=0 must not swallow uncollected subagent completion");
        assert_eq!(still_wakes.completed_names, vec!["ergo_kernels237", "ernie_union224 (failed)"]);

        // Once another subagent is running (or codex spawns a new subagent after t2), watermark advances silently.
        let t_spawned = (t2 + chrono::Duration::seconds(8)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        conn.execute(
            "INSERT INTO subagents (id, peer_id, parent_session_id, name, role, model, brief, status, started_at, last_seen_at)
             VALUES ('codex:w3', 'codex', 'main', 'next_worker', 'worker', 'gpt-6.3-astra', 'go', 'running', ?1, ?1)",
            params![t_spawned],
        )
        .unwrap();
        assert!(
            check_subagent_completion_wakeup_at(&ws, &conn, "codex", &h_mail_nudged, t2 + chrono::Duration::seconds(35))
                .unwrap()
                .is_none()
        );
        assert_eq!(get_meta(&conn, &subagent_wakeup_meta_key("codex")).as_deref(), Some(t2_s.as_str()));
    }

    #[test]
    fn empty_idle_full_or_override_peer_qualifies_for_safety_net_while_moderate_stays_donor() {
        let dir = tempfile::tempdir().unwrap();
        let toml = r#"[project]
name = "empty-idle-full"
state_dir = "peerswarm.state"
master = "agy"

[budget]
pacing_poke_cooldown_mins = 30
pacing_poke_min_surplus_pct = 5.0
pacing_poke_idle_mins = 10

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"
plan_usd = 200

[peers.codex]
cli = "codex"
vendor = "openai"
model = "gpt-6.3-astra"
plan_usd = 500
"#;
        std::fs::write(dir.path().join("peerswarm.toml"), toml).unwrap();
        let ws = crate::config::Workspace::load_from_root(dir.path().to_path_buf()).unwrap();
        std::fs::create_dir_all(&ws.work_dir).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();

        let now = Utc::now();
        let now_s = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let reset_codex = (now + chrono::Duration::hours(60)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let reset_agy = (now + chrono::Duration::hours(80)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

        conn.execute(
            "UPDATE peers SET desired_state = 'running', schedule_state = 'active', status = 'idle', breaker_state = 'closed'",
            [],
        )
        .unwrap();
        // Codex: 34% remaining with 60h left, throttle override ON -> FULL even if burn rate is right on target (excess < +5%)!
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct = 34.0, weekly_resets_at = ?1, last_checked_at = ?2 WHERE peer_id = 'codex'",
            params![reset_codex, now_s],
        )
        .unwrap();
        // Agy: low remaining (8% with 80h left -> MODERATE/donor) -> must stay donor even at subs=0!
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct = 8.0, weekly_resets_at = ?1, last_checked_at = ?2 WHERE peer_id = 'agy'",
            params![reset_agy, now_s],
        )
        .unwrap();
        crate::usage::set_throttle_override(&ws, &conn, "codex", true, Some("test override")).unwrap();

        conn.execute(
            "INSERT INTO items (title, kind, status, priority, tier, labels, created_at, updated_at)
             VALUES ('Ready CPU task', 'task', 'open', 'p1', 'standard', 'cpu-only', ?1, ?1)",
            params![now_s],
        )
        .unwrap();

        let plan = build_scheduling_poke_plan_at(&ws, &conn, SchedulingPokeKind::PacingSurplus, now, None).unwrap();
        let codex = plan.peers.iter().find(|p| p.peer_id == "codex").unwrap();
        let agy = plan.peers.iter().find(|p| p.peer_id == "agy").unwrap();
        assert_eq!(codex.role, "surplus", "empty-idle FULL/override codex must qualify for safety-net wakeup: {}", codex.note);
        assert_eq!(agy.role, "donor", "throttled/MODERATE agy must stay donor even at subs=0: {}", agy.note);

        // With 1 running subagent mid-week (60h to reset) and no real projected surplus,
        // throttle override keeps codex FULL (`balanced`, not `donor`) without firing aggressive
        // burn-down surplus pokes!
        conn.execute(
            "INSERT INTO subagents (id, peer_id, parent_session_id, name, role, model, brief, status, started_at, last_seen_at)
             VALUES ('codex:w-active', 'codex', 'main', 'active_worker', 'worker', 'gpt-6.3-astra', 'go', 'running', ?1, ?1)",
            params![now_s],
        )
        .unwrap();
        let plan_busy1 = build_scheduling_poke_plan_at(&ws, &conn, SchedulingPokeKind::PacingSurplus, now, None).unwrap();
        let codex_busy1 = plan_busy1.peers.iter().find(|p| p.peer_id == "codex").unwrap();
        assert_eq!(
            codex_busy1.role, "balanced",
            "mid-week throttle override with subs=1 and no real surplus must stay balanced/FULL without surplus poke spam: {}",
            codex_busy1.note
        );
        assert_eq!(codex_busy1.routing_status, "FULL");

        // Within <=24h of reset (and with low remaining % so natural surplus wouldn't fire),
        // throttle override DOES enter burn-down `surplus` mode!
        let reset_soon = (now + chrono::Duration::hours(18)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct = 8.0, weekly_resets_at = ?1 WHERE peer_id = 'codex'",
            params![reset_soon],
        )
        .unwrap();
        // Refresh override baseline so the reset-window shift doesn't look like a reset.
        crate::usage::set_throttle_override(&ws, &conn, "codex", true, Some("burn down <24h")).unwrap();
        let plan_burndown = build_scheduling_poke_plan_at(&ws, &conn, SchedulingPokeKind::PacingSurplus, now, None).unwrap();
        let codex_bd = plan_burndown.peers.iter().find(|p| p.peer_id == "codex").unwrap();
        assert_eq!(
            codex_bd.role, "surplus",
            "throttle override within <=24h of reset must enter surplus burn-down mode: {}",
            codex_bd.note
        );
        assert!(
            codex_bd.note.contains("throttle override active (<24h to reset)"),
            "expected override burn-down reason, got: {}",
            codex_bd.note
        );

        // Automated OCR reviews must NOT count as reviewer load in `recommend_peer`, while peer reviews DO.
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, status, review_engine, created_at, updated_at)
             VALUES ('code', 'agy', 'codex', 'standard', 'in_progress', 'ocr', ?1, ?1)",
            params![now_s],
        )
        .unwrap();
        let rec_ocr = recommend_peer_with_excludes(&ws, &conn, "review", "standard", Some("ocr check"), true, &["agy".to_string()]).unwrap();
        let codex_ocr = rec_ocr.candidates.iter().find(|c| c.peer_id == "codex").unwrap();
        assert!(
            !codex_ocr.reasons.iter().any(|r| r.contains("open_reviews=")),
            "automated OCR review must not penalize reviewer load: {:?}",
            codex_ocr.reasons
        );

        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, status, review_engine, created_at, updated_at)
             VALUES ('design', 'agy', 'codex', 'standard', 'pending', 'peer', ?1, ?1)",
            params![now_s],
        )
        .unwrap();
        let rec_peer = recommend_peer_with_excludes(&ws, &conn, "review", "standard", Some("peer check"), true, &["agy".to_string()]).unwrap();
        let codex_peer = rec_peer.candidates.iter().find(|c| c.peer_id == "codex").unwrap();
        assert!(
            codex_peer.reasons.iter().any(|r| r.contains("open_reviews=1 (-10)")),
            "human/peer review must still penalize reviewer load: {:?}",
            codex_peer.reasons
        );
    }

    #[test]
    fn test_pacing_poke_zero_subagent_idle_safety_net_cooldown() {
        let dir = tempfile::tempdir().unwrap();
        let toml = r#"[project]
name = "poke-empty-safety"
state_dir = "peerswarm.state"
master = "agy"

[budget]
pacing_poke_cooldown_mins = 30
pacing_poke_idle_mins = 10

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-high"
plan_usd = 200

[peers.codex]
cli = "codex"
vendor = "openai"
model = "gpt-6.2-sol"
plan_usd = 500
"#;
        std::fs::write(dir.path().join("peerswarm.toml"), toml).unwrap();
        let ws = crate::config::Workspace::load_from_root(dir.path().to_path_buf()).unwrap();
        std::fs::create_dir_all(&ws.work_dir).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();

        let now = Utc::now();
        let now_s = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let reset_far = (now + chrono::Duration::hours(150))
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

        conn.execute(
            "UPDATE peers SET desired_state = 'running', schedule_state = 'active', status = 'idle', breaker_state = 'closed' WHERE id = 'codex'",
            [],
        )
        .unwrap();
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct = 98.0, weekly_resets_at = ?1, last_checked_at = ?2 WHERE peer_id = 'codex'",
            params![reset_far, now_s],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO items (title, kind, status, priority, tier, labels, created_at, updated_at)
             VALUES ('CPU backlog work', 'feature', 'open', 'p1', 'standard', 'cpu-only', ?1, ?1)",
            params![now_s],
        )
        .unwrap();

        // Simulate a prior pacing poke dispatched 16m ago (with 30m default cooldown) and already acked.
        let t_prev = (now - chrono::Duration::minutes(16)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        set_meta(&conn, "scheduling_poke_last_sent_at", &t_prev).unwrap();
        let t_since = (now - chrono::Duration::minutes(12)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        set_meta(&conn, "pacing_surplus_since", &t_since).unwrap();

        // With 1 running subagent, full 30m cooldown still holds at 16m.
        conn.execute(
            "INSERT INTO subagents (id, peer_id, parent_session_id, name, role, model, brief, status, started_at, last_seen_at)
             VALUES ('codex:busy-1', 'codex', 'main', 'worker-1', 'worker', 'gpt-6.2-sol', 'work', 'running', ?1, ?1)",
            params![now_s],
        )
        .unwrap();
        assert!(
            evaluate_pacing_poke_at(&ws, &conn, now).unwrap().is_none(),
            "with running subagent, full 30m cooldown must hold at 16m"
        );

        // Once subagent finishes (0 running subagents & idle), 15m safety net allows firing at 16m!
        conn.execute("UPDATE subagents SET status = 'completed', ended_at = ?1 WHERE id = 'codex:busy-1'", params![now_s])
            .unwrap();
        let fired = evaluate_pacing_poke_at(&ws, &conn, now)
            .unwrap()
            .expect("empty idle SURPLUS peer must fire after 15m safety-net cooldown");
        assert_eq!(fired.selector_peer.as_deref(), Some("codex"));
    }

    #[test]
    fn test_cpu_prep_blocked_surfacing_lane_filtering_noop_escalation_and_2h_master_throttle() {
        let dir = tempfile::tempdir().unwrap();
        let toml = r#"
[project]
name = "test"
integration_branch = "dev"
state_dir = "peerswarm.state"
master = "agy"

[budget]
pacing_poke_cooldown_mins = 30
pacing_poke_idle_mins = 5

[health]
auto_nudge_on_mail = false

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"
plan_usd = 200

[peers.codex]
cli = "codex"
vendor = "openai"
model = "gpt-6.2-sol"
plan_usd = 500
"#;
        std::fs::write(dir.path().join("peerswarm.toml"), toml).unwrap();
        let ws = crate::config::Workspace::load_from_root(dir.path().to_path_buf()).unwrap();
        std::fs::create_dir_all(&ws.work_dir).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();

        let t0 = Utc::now();
        let t0_s = t0.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let old_s = (t0 - chrono::Duration::hours(3)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let reset_far = (t0 + chrono::Duration::hours(150)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

        conn.execute(
            "UPDATE peers SET desired_state='running', schedule_state='active', status='idle', breaker_state='closed'",
            [],
        )
        .unwrap();
        // agy balanced (tight weekly: 9% left vs 5% reserve -> 4% excess < 5% min_surplus),
        // codex strongly SURPLUS (92% left, 0 subs)
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct=9.0, weekly_resets_at=?1, last_checked_at=?2 WHERE peer_id='agy'",
            params![(t0 + chrono::Duration::hours(24)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true), t0_s],
        )
        .unwrap();
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct=92.0, weekly_resets_at=?1, last_checked_at=?2 WHERE peer_id='codex'",
            params![reset_far, t0_s],
        )
        .unwrap();

        // 1. agy has an already-landed in_progress item + a sealed duel awaiting exchange: BOTH must be filtered out of stalled_in_progress.
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
             VALUES (206, '[Backlog Duel] ERNIE MoE', 'feature', 'in_progress', 'p2', 'standard', 'agy', '', ?1, ?1),
                    (241, '[Duel #9] MLA-DSA prefill', 'perf', 'in_progress', 'p1', 'premium', 'agy', '', ?1, ?1)",
            params![old_s],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO item_comments (item_id, author, body, created_at)
             VALUES (206, 'agy', 'Landed Duel #5 (#206) onto sparkinfer-glmrt origin/master @ abc123', ?1),
                    (241, 'codex', 'Astra R2 sealed SHA123; hold private until Neon sealed for symmetric exchange', ?1)",
            params![old_s],
        )
        .unwrap();

        // 2. Open backlog has only 1 p3 item; codex owns 1 CPU-preparable blocked item + 1 hard-blocked item.
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
             VALUES (162, 'Tiny p3 follow-up', 'bug', 'open', 'p3', 'standard', 'agy', '', ?1, ?1),
                    (237, '[Ergo E2] Native MXFP4 FFN kernels', 'feature', 'blocked', 'p1', 'premium', 'codex', '', ?1, ?1),
                    (90,  'Kimi K3.1 MC feasibility', 'research', 'blocked', 'p1', 'premium', 'codex', 'hard-blocked', ?1, ?1)",
            params![old_s],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO item_comments (item_id, author, body, created_at)
             VALUES (237, 'codex', 'Waiting on GPU qualification; CPU tests ready', ?1),
                    (90,  'agy',   'Blocked on: waiting for the community checkpoint release', ?1)",
            params![old_s],
        )
        .unwrap();

        // Verify filtering & CPU-prep surfacing in plan + soft pacing hint.
        let plan = build_scheduling_poke_plan_at(&ws, &conn, SchedulingPokeKind::PacingSurplus, t0, None).unwrap();
        assert!(plan.stalled_in_progress.is_empty(), "landed #206 and sealed duel #241 must be filtered out: {:?}", plan.stalled_in_progress);
        assert_eq!(plan.stale_landed_items.len(), 1);
        assert_eq!(plan.stale_landed_items[0].id, 206);
        assert!(plan.body.contains("CPU-Preparable Work Inside Blocked Lanes"), "body should surface CPU-prep blocked items:\n{}", plan.body);
        assert!(plan.body.contains("#237") && !plan.body.contains("#90 [p1|ms:none|owner=codex|CPU-prep]"));

        let hint = build_soft_pacing_hint_at(&ws, &conn, "codex", t0).unwrap().expect("soft hint for codex");
        assert_eq!(hint.cpu_prep.len(), 1);
        assert_eq!(hint.cpu_prep[0].id, 237);
        let formatted = format_soft_pacing_hint(&hint);
        assert!(formatted.contains("cpu-prep: #237"), "{formatted}");
        let compact = format_compact_wakeup_pacing_suffix(&hint);
        assert!(compact.contains("#237(p1,cpu-prep)"), "{compact}");

        let master_alerts = |c: &Connection| -> i64 {
            c.query_row(
                "SELECT COUNT(*) FROM messages WHERE to_peer='agy' AND subject LIKE 'Backlog starved:%'",
                [],
                |r| r.get(0),
            )
            .unwrap()
        };

        let ack_and_idle = |c: &Connection, at: DateTime<Utc>| {
            let s = at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
            c.execute("UPDATE messages SET acked_at=?1", params![s]).unwrap();
            c.execute(
                "UPDATE peers SET status='idle', breaker_state='closed'",
                [],
            )
            .unwrap();
        };

        // Poke #1 (subs=0): fires to codex, NO escalation yet, NO master alert yet.
        set_meta(&conn, "pacing_surplus_since", &(t0 - chrono::Duration::minutes(10)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true)).unwrap();
        let p1 = evaluate_pacing_poke_at(&ws, &conn, t0).unwrap().expect("poke #1");
        assert_eq!(p1.selector_peer.as_deref(), Some("codex"));
        assert!(!p1.body.contains("Escalation (empty-idle poke"), "first poke must not escalate");
        assert_eq!(master_alerts(&conn), 0, "master must NOT be alerted on poke #1");

        // Ack poke #1; 20m later codex STILL has subs=0 -> Poke #2 escalates AND sends 1 master alert!
        ack_and_idle(&conn, t0);
        let t2 = t0 + chrono::Duration::minutes(20);
        set_meta(&conn, "pacing_surplus_since", &(t2 - chrono::Duration::minutes(10)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true)).unwrap();
        let p2 = evaluate_pacing_poke_at(&ws, &conn, t2).unwrap().expect("poke #2");
        assert!(p2.body.contains("Escalation (empty-idle poke #2"), "poke #2 must escalate:\n{}", p2.body);
        assert_eq!(master_alerts(&conn), 1, "master must get 1 backlog-starved alert on poke #2");
        let master_body: String = conn
            .query_row(
                "SELECT body FROM messages WHERE to_peer='agy' AND subject LIKE 'Backlog starved:%' ORDER BY id DESC LIMIT 1",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(master_body.contains("#237"), "master alert lists splittable blocked item #237");
        assert!(master_body.contains("#206"), "master alert mentions landed item #206 for cleanup");

        // Ack both messages; 30m later (still < 2h cooldown!) -> Poke #3 escalates to #3, but master is NOT poked again!
        ack_and_idle(&conn, t2);
        let t3 = t2 + chrono::Duration::minutes(30);
        set_meta(&conn, "pacing_surplus_since", &(t3 - chrono::Duration::minutes(10)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true)).unwrap();
        let p3 = evaluate_pacing_poke_at(&ws, &conn, t3).unwrap().expect("poke #3");
        assert!(p3.body.contains("Escalation (empty-idle poke #3"));
        assert_eq!(master_alerts(&conn), 1, "2-hour cooldown must prevent poking master again after 30m");

        // 125m after t2 (> 2h cooldown!) -> master gets notified again.
        ack_and_idle(&conn, t3);
        let t4 = t2 + chrono::Duration::minutes(125);
        set_meta(&conn, "pacing_surplus_since", &(t4 - chrono::Duration::minutes(10)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true)).unwrap();
        let _p4 = evaluate_pacing_poke_at(&ws, &conn, t4).unwrap().expect("poke #4");
        assert_eq!(master_alerts(&conn), 2, "master may be alerted again once >=2h cooldown elapsed");

        // Once codex launches a running subagent, no-op streak resets cleanly.
        conn.execute(
            "INSERT INTO subagents (id, peer_id, parent_session_id, name, role, model, brief, status, started_at, last_seen_at)
             VALUES ('codex:w1', 'codex', 'main', 'ergo_cpu', 'worker', 'gpt-6.2-sol', 'work', 'running', ?1, ?1)",
            params![t4.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)],
        )
        .unwrap();
        let _ = evaluate_pacing_poke_at(&ws, &conn, t4 + chrono::Duration::minutes(1)).unwrap();
        assert!(get_meta(&conn, &noop_surplus_pokes_key("codex")).is_none(), "running subagent must clear noop streak");
    }

    #[test]
    fn orphaned_review_items_surfaced_only_when_no_open_review_or_merge() {
        crate::tmux::enable_process_test_tmux_isolation();
        let tmp = tempfile::tempdir().unwrap();
        let toml = r#"
[project]
name = "orphan-rev"
state_dir = "peerswarm.state"
master = "agy"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon"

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

        let t0 = DateTime::parse_from_rfc3339("2026-12-04T06:00:00Z").unwrap().with_timezone(&Utc);
        let old = (t0 - chrono::Duration::hours(2)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let fresh = (t0 - chrono::Duration::minutes(5)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

        // #1: orphaned review item (2h old, last review approved, 0 open merges) -> MUST surface.
        conn.execute(
            "INSERT INTO items (id, title, body, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
             VALUES (1, 'Orphaned parked review', '', 'feature', 'review', 'p0', 'standard', 'claude', '', ?1, ?1)",
            params![old],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO reviews (id, kind, item_id, author_peer, reviewer_peer, requested_tier, round, status, summary, created_at, updated_at)
             VALUES (101, 'code', 1, 'claude', 'codex', 'standard', 1, 'approved', 'ok', ?1, ?1)",
            params![old],
        )
        .unwrap();

        // #2: genuinely in review (has a pending review) -> must NOT surface.
        conn.execute(
            "INSERT INTO items (id, title, body, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
             VALUES (2, 'Active pending review', '', 'feature', 'review', 'p0', 'standard', 'claude', '', ?1, ?1)",
            params![old],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO reviews (id, kind, item_id, author_peer, reviewer_peer, requested_tier, round, status, summary, created_at, updated_at)
             VALUES (102, 'code', 2, 'claude', 'codex', 'standard', 1, 'pending', 'waiting', ?1, ?1)",
            params![old],
        )
        .unwrap();

        // #3: waiting on an open merge -> must NOT surface.
        conn.execute(
            "INSERT INTO items (id, title, body, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
             VALUES (3, 'Waiting on merge queue', '', 'feature', 'review', 'p0', 'standard', 'claude', '', ?1, ?1)",
            params![old],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO merges (id, item_id, branch, base_branch, submitted_by, status, summary, created_at, updated_at)
             VALUES (201, 3, 'work/claude/m3', 'dev', 'claude', 'approved', 'ready', ?1, ?1)",
            params![old],
        )
        .unwrap();

        // #4: freshly moved to review (5m ago < 30m grace) -> must NOT surface.
        conn.execute(
            "INSERT INTO items (id, title, body, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
             VALUES (4, 'Fresh review item', '', 'feature', 'review', 'p1', 'standard', 'claude', '', ?1, ?1)",
            params![fresh],
        )
        .unwrap();

        // #5: held review item -> must NOT surface.
        conn.execute(
            "INSERT INTO items (id, title, body, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
             VALUES (5, 'Held review item', '', 'feature', 'review', 'p1', 'standard', 'claude', 'hold', ?1, ?1)",
            params![old],
        )
        .unwrap();

        let plan = build_scheduling_poke_plan_at(&ws, &conn, SchedulingPokeKind::PacingSurplus, t0, None).unwrap();
        assert_eq!(plan.orphaned_review_items.len(), 1, "only #1 is orphaned: {:?}", plan.orphaned_review_items);
        assert_eq!(plan.orphaned_review_items[0].id, 1);
        assert_eq!(plan.orphaned_review_items[0].latest_review.as_deref(), Some("#101 approved"));
        assert!(plan.body.contains("### Orphaned Review Items"), "{}", plan.body);
        assert!(plan.body.contains("#1 [p0|owner=claude|idle=120m|last_rev=#101 approved]"), "{}", plan.body);
    }

    #[test]
    fn pacing_poke_is_compact_actionable_and_rotates_lowest_concurrency_surplus_peers() {
        let tmp = tempfile::tempdir().unwrap();
        let toml = r#"[project]
name = "test"
state_dir = "peerswarm.state"
master = "agy"

[budget]
pacing_poke_cooldown_mins = 30
pacing_poke_idle_mins = 10

[health]
auto_nudge_on_mail = false

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"
plan_usd = 200

[peers.claude]
cli = "claude"
vendor = "anthropic"
model = "opus"
plan_usd = 200

[peers.codex]
cli = "codex"
vendor = "openai"
model = "gpt-6.2-sol"
plan_usd = 500
"#;
        std::fs::write(tmp.path().join("peerswarm.toml"), toml).unwrap();
        let ws = Workspace::load_from_root(tmp.path().to_path_buf()).unwrap();
        std::fs::create_dir_all(&ws.work_dir).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();

        let t0 = Utc::now();
        let t0_s = t0.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let old_s = (t0 - chrono::Duration::hours(4)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let reset_soon = (t0 + chrono::Duration::hours(60)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let reset_far = (t0 + chrono::Duration::hours(120)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

        conn.execute(
            "UPDATE peers SET desired_state='running', schedule_state='active', status='idle', breaker_state='closed'",
            [],
        )
        .unwrap();
        // All 3 peers are SURPLUS: agy has higher surplus_score (sooner reset) + 3 subs,
        // claude has 1 sub, codex has 0 subs.
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct=85.0, weekly_resets_at=?1, last_checked_at=?2 WHERE peer_id='agy'",
            params![reset_soon, t0_s],
        )
        .unwrap();
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct=88.0, weekly_resets_at=?1, last_checked_at=?2 WHERE peer_id='claude'",
            params![reset_far, t0_s],
        )
        .unwrap();
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct=70.0, weekly_resets_at=?1, last_checked_at=?2 WHERE peer_id='codex'",
            params![reset_far, t0_s],
        )
        .unwrap();
        for i in 0..3 {
            conn.execute(
                "INSERT INTO subagents (id, peer_id, parent_session_id, name, role, model, brief, status, started_at, last_seen_at)
                 VALUES (?1, 'agy', 'main', ?2, 'worker', 'neon', 'w', 'running', ?3, ?3)",
                params![format!("agy:s{i}"), format!("s{i}"), t0_s],
            )
            .unwrap();
        }
        conn.execute(
            "INSERT INTO subagents (id, peer_id, parent_session_id, name, role, model, brief, status, started_at, last_seen_at)
             VALUES ('claude:s0', 'claude', 'main', 's0', 'worker', 'opus', 'w', 'running', ?1, ?1)",
            params![t0_s],
        )
        .unwrap();

        // Populate 6 open items, 5 stalled in_progress items, and 5 blocked items (including 2 hard-blocked)
        // each with verbose 200-char comments that must NOT bloat the poke body.
        let noisy_comment = "VERBOSE_COMMENT_WALL ".repeat(12);
        for i in 1..=6 {
            conn.execute(
                "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
                 VALUES (?1, ?2, 'feature', 'open', 'p1', 'standard', 'codex', '', ?3, ?3)",
                params![100 + i, format!("Open task {i}"), old_s],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO item_comments (item_id, author, body, created_at) VALUES (?1, 'agy', ?2, ?3)",
                params![100 + i, noisy_comment, old_s],
            )
            .unwrap();
        }
        for i in 1..=5 {
            conn.execute(
                "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
                 VALUES (?1, ?2, 'task', 'in_progress', 'p1', 'standard', 'agy', '', ?3, ?3)",
                params![200 + i, format!("Stalled lane {i}"), old_s],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO item_comments (item_id, author, body, created_at) VALUES (?1, 'agy', ?2, ?3)",
                params![200 + i, noisy_comment, old_s],
            )
            .unwrap();
        }
        for i in 1..=3 {
            conn.execute(
                "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
                 VALUES (?1, ?2, 'feature', 'blocked', 'p1', 'standard', 'codex', '', ?3, ?3)",
                params![300 + i, format!("Checkable blocked {i}"), old_s],
            )
            .unwrap();
        }
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
             VALUES (399, 'Permanent external checkpoint wait', 'research', 'blocked', 'p1', 'premium', 'agy', 'hard-blocked', ?1, ?1)",
            params![old_s],
        )
        .unwrap();

        // 1. Lowest-concurrency SURPLUS peer (codex, subs=0) is poked FIRST, NOT agy (subs=3)!
        set_meta(&conn, "pacing_surplus_since", &(t0 - chrono::Duration::minutes(12)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true)).unwrap();
        let p1 = evaluate_pacing_poke_at(&ws, &conn, t0).unwrap().expect("poke #1 -> codex");
        assert_eq!(p1.selector_peer.as_deref(), Some("codex"));
        assert!(p1.body.len() < 2600, "pacing poke must stay compact (<2.6KB), got {} chars:\n{}", p1.body.len(), p1.body);
        let action_idx = p1.body.find("### Action Required").expect("action block must be present");
        let appendix_idx = p1.body.find("### Reference & Candidates (Appendix)").expect("appendix must be present");
        assert!(action_idx < appendix_idx, "action requirement must appear BEFORE appendix:\n{}", p1.body);
        assert!(p1.body.contains("end-to-end engineering workers"), "{}", p1.body);
        assert!(p1.body.contains("do NOT spawn 1–2m read-only"), "{}", p1.body);
        assert!(p1.body.contains("peerswarm watch add"), "{}", p1.body);
        assert!(!p1.body.contains("VERBOSE_COMMENT_WALL"), "must not spam comment walls:\n{}", p1.body);
        assert!(!p1.body.contains("#399"), "must omit hard-blocked noise from shortlist:\n{}", p1.body);

        // 2. 11m later, even while codex's poke is still UNREAD, claude (subs=1) gets poked next!
        let t1 = t0 + chrono::Duration::minutes(11);
        set_meta(&conn, "pacing_surplus_since", &(t1 - chrono::Duration::minutes(11)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true)).unwrap();
        let p2 = evaluate_pacing_poke_at(&ws, &conn, t1).unwrap().expect("poke #2 -> claude");
        assert_eq!(p2.selector_peer.as_deref(), Some("claude"));
        assert!(p2.body.contains("Pacing surplus on **`claude`**"), "body must re-render for rotated peer:\n{}", p2.body);

        // 3. 11m later, agy (subs=3) gets poked third — clean rotation across all SURPLUS peers!
        let t2 = t1 + chrono::Duration::minutes(11);
        set_meta(&conn, "pacing_surplus_since", &(t2 - chrono::Duration::minutes(11)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true)).unwrap();
        let p3 = evaluate_pacing_poke_at(&ws, &conn, t2).unwrap().expect("poke #3 -> agy");
        assert_eq!(p3.selector_peer.as_deref(), Some("agy"));
        assert!(p3.body.contains("Pacing surplus on **`agy`**"), "{}", p3.body);
    }

    #[test]
    fn scheduling_pokes_exclude_live_work_foreign_worktrees_and_active_owners() {
        let tmp = tempfile::tempdir().unwrap();
        let toml = r#"[project]
name = "live-filter"
state_dir = "peerswarm.state"
master = "agy"

[budget]
pacing_poke_cooldown_mins = 30
pacing_poke_idle_mins = 10

[health]
auto_nudge_on_mail = false

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"
plan_usd = 200

[peers.claude]
cli = "claude"
vendor = "anthropic"
model = "opus"
plan_usd = 200

[peers.codex]
cli = "codex"
vendor = "openai"
model = "gpt-6.2-sol"
plan_usd = 500
"#;
        std::fs::write(tmp.path().join("peerswarm.toml"), toml).unwrap();
        let ws = Workspace::load_from_root(tmp.path().to_path_buf()).unwrap();
        std::fs::create_dir_all(&ws.work_dir).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();

        let t0 = Utc::now();
        let t0_s = t0.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let old_s = (t0 - chrono::Duration::hours(3)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let reset_far = (t0 + chrono::Duration::hours(150)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

        conn.execute(
            "UPDATE peers SET desired_state='running', schedule_state='active', status='idle', breaker_state='closed'",
            [],
        )
        .unwrap();
        // codex & claude are both SURPLUS (claude has 2 subs, codex has 0 subs -> codex is selector); agy is DONOR (3%).
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct=94.0, weekly_resets_at=?1, last_checked_at=?2 WHERE peer_id='codex'",
            params![reset_far, t0_s],
        )
        .unwrap();
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct=88.0, weekly_resets_at=?1, last_checked_at=?2 WHERE peer_id='claude'",
            params![reset_far, t0_s],
        )
        .unwrap();
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct=3.0, weekly_resets_at=?1, last_checked_at=?2 WHERE peer_id='agy'",
            params![reset_far, t0_s],
        )
        .unwrap();
        for i in 0..2 {
            conn.execute(
                "INSERT INTO subagents (id, peer_id, parent_session_id, name, role, model, brief, status, started_at, last_seen_at)
                 VALUES (?1, 'claude', 'main', ?2, 'worker', 'opus', 'w', 'running', ?3, ?3)",
                params![format!("claude:s{i}"), format!("s{i}"), t0_s],
            )
            .unwrap();
        }

        let fresh_s = (t0 - chrono::Duration::minutes(10)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        // #601: open item freshly assigned to non-donor `claude` (10m ago, inside 30m grace) -> MUST NOT appear in codex shortlist.
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
             VALUES (601, 'Claude freshly assigned open item', 'feature', 'open', 'p1', 'standard', 'claude', '', ?1, ?1)",
            params![fresh_s],
        )
        .unwrap();
        // #608: open item owned by non-donor `claude` untouched 3h (0 live work/worktrees, unpinned) -> cross-claimable!
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
             VALUES (608, 'Claude untouched idle open item', 'feature', 'open', 'p1', 'standard', 'claude', '', ?1, ?1)",
            params![old_s],
        )
        .unwrap();
        // #609: pinned `pin:claude` open item untouched 3h -> MUST NOT appear for codex!
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
             VALUES (609, 'Claude pinned UX item', 'feature', 'open', 'p0', 'standard', 'claude', 'pin:claude', ?1, ?1)",
            params![old_s],
        )
        .unwrap();
        // #602: open item (unowned) with a RUNNING durable job -> MUST be excluded globally.
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
             VALUES (602, 'Open item with running job', 'feature', 'open', 'p0', 'standard', NULL, '', ?1, ?1)",
            params![old_s],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO jobs (name, unit_name, host, peer_id, item_id, workdir, locks_json, command, log_path, exit_file, status, started_at)
             VALUES ('live-602', 'unit-602.service', 'local', 'claude', 602, '/tmp', '[]', 'true', '/tmp/602.log', '/tmp/602.exit', 'running', ?1)",
            params![t0_s],
        )
        .unwrap();
        // #603: open item (unowned) with an OPEN review -> MUST be excluded globally.
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
             VALUES (603, 'Open item under active review', 'feature', 'open', 'p0', 'standard', NULL, '', ?1, ?1)",
            params![old_s],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO reviews (id, kind, item_id, author_peer, reviewer_peer, requested_tier, round, status, summary, created_at, updated_at)
             VALUES (6030, 'code', 603, 'claude', 'codex', 'standard', 1, 'pending', 'checking', ?1, ?1)",
            params![t0_s],
        )
        .unwrap();
        // #604: donor-owned (`agy`) open item WITH an active `agy` worktree -> MUST NOT be suggested to codex!
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
             VALUES (604, 'Donor item with live agy worktree', 'feature', 'open', 'p0', 'standard', 'agy', '', ?1, ?1)",
            params![old_s],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO worktrees (path, peer_id, task_slug, branch, item_id, created_at)
             VALUES ('/tmp/wt-agy-604', 'agy', 'wt604', 'work/agy/wt604', 604, ?1)",
            params![old_s],
        )
        .unwrap();
        // #605: clean donor-owned (`agy`) open item with 0 worktrees -> MUST appear FIRST for codex as reclaimable!
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
             VALUES (605, 'Clean reclaimable donor item', 'feature', 'open', 'p1', 'standard', 'agy', '', ?1, ?1)",
            params![old_s],
        )
        .unwrap();
        // #606: in_progress item owned by codex with a QUEUED job -> MUST NOT be flagged as stalled!
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
             VALUES (606, 'Codex queued job lane', 'task', 'in_progress', 'p1', 'standard', 'codex', '', ?1, ?1)",
            params![old_s],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO jobs (name, unit_name, host, peer_id, item_id, workdir, locks_json, command, log_path, exit_file, status, started_at)
             VALUES ('queued-606', 'unit-606.service', 'local', 'codex', 606, '/tmp', '[]', 'true', '/tmp/606.log', '/tmp/606.exit', 'queued', ?1)",
            params![t0_s],
        )
        .unwrap();
        // #607: recently claimed in_progress item owned by `claude` (10m ago) -> MUST NOT show in codex's Stalled section!
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
             VALUES (607, 'Claude active recent lane', 'task', 'in_progress', 'p1', 'standard', 'claude', '', ?1, ?1)",
            params![fresh_s],
        )
        .unwrap();
        // #610: idle 3h in_progress item owned by `claude` with 0 live jobs/subagents/worktrees -> cross-claimable!
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
             VALUES (610, 'Claude unstarted idle in_progress lane', 'task', 'in_progress', 'p1', 'standard', 'claude', '', ?1, ?1)",
            params![old_s],
        )
        .unwrap();

        let plan = build_scheduling_poke_plan_at(&ws, &conn, SchedulingPokeKind::PacingSurplus, t0, None).unwrap();
        assert_eq!(plan.selector_peer.as_deref(), Some("codex"));
        assert!(!plan.candidates.iter().any(|c| c.id == 602), "#602 with running job must be excluded");
        assert!(!plan.candidates.iter().any(|c| c.id == 603), "#603 with open review must be excluded");
        assert!(!plan.stalled_in_progress.iter().any(|s| s.id == 606), "#606 with queued job is not stalled");
        assert!(plan.body.contains("#605"), "clean donor item #605 must appear for codex:\n{}", plan.body);
        assert!(plan.body.contains("#608") && plan.body.contains("cross-claimable:claude"), "3h untouched open #608 must appear as cross-claimable:\n{}", plan.body);
        assert!(plan.body.contains("#610") && plan.body.contains("cross-claimable from claude"), "3h idle in_progress #610 with 0 live work must appear as cross-claimable:\n{}", plan.body);
        assert!(!plan.body.contains("#601"), "freshly assigned (10m) non-donor claude item #601 must NOT appear for codex:\n{}", plan.body);
        assert!(!plan.body.contains("#609"), "pinned claude item #609 must NOT appear for codex:\n{}", plan.body);
        assert!(!plan.body.contains("#604"), "donor item #604 with active agy worktree must NOT appear for codex:\n{}", plan.body);
        assert!(!plan.body.contains("#607"), "freshly claimed (10m) claude lane #607 must NOT appear in codex poke:\n{}", plan.body);

        // Soft pacing hint for codex ranks donor #605 ahead of non-donor cross-claimable #608, and excludes protected items.
        let hint = build_soft_pacing_hint_at(&ws, &conn, "codex", t0).unwrap().expect("codex hint");
        let hint_ids: Vec<i64> = hint.candidates.iter().map(|c| c.id).collect();
        assert_eq!(hint_ids, vec![605, 608], "donor #605 must rank before cross-claimable #608; protected items excluded: {hint_ids:?}");
        let stalled_ids: Vec<i64> = hint.stalled.iter().map(|s| s.id).collect();
        assert_eq!(stalled_ids, vec![610], "only cross-claimable idle #610 may appear in codex stalled hints: {stalled_ids:?}");
    }

    #[test]
    fn scheduling_pokes_rotate_suggestions_repromote_on_comment_and_flag_exhausted_pool() {
        let tmp = tempfile::tempdir().unwrap();
        let toml = r#"[project]
name = "poke-rotate"
state_dir = "peerswarm.state"
master = "agy"

[budget]
pacing_poke_cooldown_mins = 30
pacing_poke_idle_mins = 10

[health]
auto_nudge_on_mail = false

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"
plan_usd = 200

[peers.codex]
cli = "codex"
vendor = "openai"
model = "gpt-6.2-sol"
plan_usd = 500
"#;
        std::fs::write(tmp.path().join("peerswarm.toml"), toml).unwrap();
        let ws = Workspace::load_from_root(tmp.path().to_path_buf()).unwrap();
        std::fs::create_dir_all(&ws.work_dir).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();

        let t0 = Utc::now();
        let t0_s = t0.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let reset_far = (t0 + chrono::Duration::hours(150)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        conn.execute(
            "UPDATE peers SET desired_state='running', schedule_state='active', status='idle', breaker_state='closed'",
            [],
        )
        .unwrap();
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct=94.0, weekly_resets_at=?1, last_checked_at=?2 WHERE peer_id='codex'",
            params![reset_far, t0_s],
        )
        .unwrap();
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct=4.0, weekly_resets_at=?1, last_checked_at=?2 WHERE peer_id='agy'",
            params![reset_far, t0_s],
        )
        .unwrap();

        // Seed 8 equal-priority unowned open items (#501..#508).
        for id in 501..=508 {
            conn.execute(
                "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
                 VALUES (?1, ?2, 'feature', 'open', 'p1', 'standard', NULL, '', ?3, ?3)",
                params![id, format!("Unowned task {id}"), t0_s],
            )
            .unwrap();
        }

        let ack_codex = |conn: &Connection| {
            conn.execute(
                "UPDATE messages SET read_at = ?1, acked_at = ?1 WHERE to_peer = 'codex' AND acked_at IS NULL",
                params![t0_s],
            )
            .unwrap();
            conn.execute(
                "UPDATE peers SET status = 'idle', breaker_state = 'closed'",
                [],
            )
            .unwrap();
        };

        // Poke #1: shows 4 items (#501..#504); must NOT alert master yet because 4 more unseen items remain!
        set_meta(&conn, "pacing_surplus_since", &(t0 - chrono::Duration::minutes(12)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true)).unwrap();
        let p1 = evaluate_pacing_poke_at(&ws, &conn, t0).unwrap().expect("poke #1");
        let shown1: Vec<i64> = p1.suggested_items.iter().map(|(id, _)| *id).collect();
        assert_eq!(shown1, vec![501, 502, 503, 504], "first poke shows deterministic top 4: {shown1:?}");
        assert!(!p1.body.contains("all recently suggested unchanged"));

        // Poke #2 (20m later): demotes unchanged #501..#504 and surfaces the OTHER 4 unseen items (#505..#508)!
        // Must NOT trigger master backlog-starved alert because 4 fresh items were available before dispatch!
        ack_codex(&conn);
        let t1 = t0 + chrono::Duration::minutes(20);
        set_meta(&conn, "pacing_surplus_since", &(t1 - chrono::Duration::minutes(12)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true)).unwrap();
        let p2 = evaluate_pacing_poke_at(&ws, &conn, t1).unwrap().expect("poke #2");
        let shown2: Vec<i64> = p2.suggested_items.iter().map(|(id, _)| *id).collect();
        let mut shown2_sorted = shown2.clone();
        shown2_sorted.sort();
        assert_eq!(shown2_sorted, vec![505, 506, 507, 508], "poke #2 must rotate to unseen #505..#508: {shown2:?}");
        assert!(!p2.body.contains("[shown earlier]"), "fresh items must not be tagged shown earlier:\n{}", p2.body);
        let starved_after_p2: i64 = conn
            .query_row("SELECT COUNT(*) FROM messages WHERE to_peer='agy' AND subject LIKE 'Backlog starved:%'", [], |r| r.get(0))
            .unwrap();
        assert_eq!(starved_after_p2, 0, "must not alert master while fresh unseen items were just delivered");

        // Poke #3 (40m later): ALL 8 items were already suggested unchanged -> flags exhausted pool,
        // LRU-shows poke #1's batch tagged `[shown earlier]`, AND alerts master `agy` (`Backlog starved:`)!
        ack_codex(&conn);
        let t2 = t1 + chrono::Duration::minutes(20);
        set_meta(&conn, "pacing_surplus_since", &(t2 - chrono::Duration::minutes(12)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true)).unwrap();
        let p3 = evaluate_pacing_poke_at(&ws, &conn, t2).unwrap().expect("poke #3");
        assert!(p3.body.contains("all recently suggested unchanged"), "exhausted pool must call out unchanged suggestions:\n{}", p3.body);
        assert!(p3.body.contains("[shown earlier]"), "re-shown items must be tagged:\n{}", p3.body);
        let starved_after_p3: i64 = conn
            .query_row("SELECT COUNT(*) FROM messages WHERE to_peer='agy' AND subject LIKE 'Backlog starved:%'", [], |r| r.get(0))
            .unwrap();
        assert_eq!(starved_after_p3, 1, "master must be alerted once all eligible open items were passed unchanged");

        // Add a fresh comment on #502 -> its activity fingerprint changes -> #502 immediately jumps back to #1 as fresh!
        ack_codex(&conn);
        conn.execute(
            "INSERT INTO item_comments (item_id, author, body, created_at) VALUES (502, 'agy', 'Unblocked — ready now!', ?1)",
            params![t2.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)],
        )
        .unwrap();
        let p4 = build_scheduling_poke_plan_at(&ws, &conn, SchedulingPokeKind::PacingSurplus, t2 + chrono::Duration::minutes(1), None).unwrap();
        assert_eq!(p4.selector_peer.as_deref(), Some("codex"));
        assert_eq!(p4.suggested_items.first().map(|(id, _)| *id), Some(502), "commented #502 must jump back to front: {:?}", p4.suggested_items);
        assert!(!p4.body.contains("all recently suggested unchanged"), "freshly updated #502 must clear exhausted banner:\n{}", p4.body);

        // Verify peer-distinct deterministic tie jitter when poke_count > 0.
        let codex_order: Vec<i64> = {
            let mut ids: Vec<i64> = (501..=508).collect();
            ids.sort_by_key(|&id| splitmix64_tie_key(id, 2, "codex"));
            ids
        };
        let claude_order: Vec<i64> = {
            let mut ids: Vec<i64> = (501..=508).collect();
            ids.sort_by_key(|&id| splitmix64_tie_key(id, 2, "claude"));
            ids
        };
        assert_ne!(codex_order, claude_order, "different peers should fan out across different tie orders");
    }

    #[test]
    fn multi_account_scheduler_and_pokes_use_pool_capacity_and_survive_high_rebase_risk() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = r#"
[project]
name = "multi-acct-sched"
master = "agy"

[budget]
pacing_poke_cooldown_mins = 30
pacing_poke_idle_mins = 5
pacing_poke_min_surplus_pct = 5.0
max_concurrent_wip_per_peer = 6
max_pending_merges_before_throttle = 5

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"
[[peers.agy.accounts]]
id = "tpurtell"
plan_usd = 200
[[peers.agy.accounts]]
id = "birdwhiz"
plan_usd = 200

[peers.claude]
cli = "claude"
vendor = "anthropic"
model = "opus"
[[peers.claude.accounts]]
id = "tpurtell"
plan_usd = 200
[[peers.claude.accounts]]
id = "vimoin"
plan_usd = 200
"#;
        std::fs::write(dir.path().join("peerswarm.toml"), cfg).unwrap();
        let ws = Workspace::discover(Some(dir.path())).unwrap();
        crate::state::init_workspace(&ws, true).unwrap();
        let conn = crate::db::open_db(&ws.db_path).unwrap();

        let now = Utc::now();
        let now_s = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let old_s = (now - chrono::Duration::hours(24)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let r_cl1 = (now + chrono::Duration::hours(36)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let r_cl2 = (now + chrono::Duration::hours(50)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let r_ag1 = (now + chrono::Duration::hours(130)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let r_ag2 = (now + chrono::Duration::hours(56)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

        conn.execute(
            "UPDATE peers SET desired_state='running', schedule_state='active', status='idle', breaker_state='closed'",
            [],
        )
        .unwrap();
        // Claude: active tpurtell low (10%, negative active pace) + standby vimoin 100% -> strong positive pool!
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct=10.0, weekly_resets_at=?1, last_checked_at=?2 WHERE peer_id='claude' AND account_id='tpurtell'",
            params![r_cl1, now_s],
        )
        .unwrap();
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct=100.0, weekly_resets_at=?1, last_checked_at=?2 WHERE peer_id='claude' AND account_id='vimoin'",
            params![r_cl2, now_s],
        )
        .unwrap();
        // Agy: active tpurtell 53.9% + nearly-empty standby birdwhiz 3.8% (below 5% floor -> 0 standby bonus!)
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct=53.9, weekly_resets_at=?1, last_checked_at=?2 WHERE peer_id='agy' AND account_id='tpurtell'",
            params![r_ag1, now_s],
        )
        .unwrap();
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct=3.8, weekly_resets_at=?1, last_checked_at=?2 WHERE peer_id='agy' AND account_id='birdwhiz'",
            params![r_ag2, now_s],
        )
        .unwrap();

        // Give Claude 17 parked `in_progress` tickets (0 running subagents) vs Agy 10 parked tickets.
        for i in 1..=17 {
            conn.execute(
                "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
                 VALUES (?1, 'Claude parked', 'feature', 'in_progress', 'p2', 'standard', 'claude', '', ?2, ?2)",
                params![100 + i, old_s],
            )
            .unwrap();
        }
        for i in 1..=10 {
            conn.execute(
                "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
                 VALUES (?1, 'Agy parked', 'feature', 'in_progress', 'p2', 'standard', 'agy', '', ?2, ?2)",
                params![200 + i, old_s],
            )
            .unwrap();
        }
        // Plus one open item for pacing poke candidates.
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
             VALUES (301, 'Fresh feature work', 'feature', 'open', 'p1', 'standard', NULL, '', ?1, ?1)",
            params![old_s],
        )
        .unwrap();

        // Check execution_bias: Claude gets positive pool pace bonus & full +8 standby bonus,
        // while Agy gets 0.0 standby bonus (birdwhiz 3.8% <= 5% floor) and negative pool pace!
        let rep = usage::compute_budget_report(&ws, &conn).unwrap();
        let cl_b = rep.peers.iter().find(|p| p.peer_id == "claude").unwrap();
        let ag_b = rep.peers.iter().find(|p| p.peer_id == "agy").unwrap();
        assert!(cl_b.execution_bias.pace_bonus > 0.0, "claude pool pace must be positive: {:?}", cl_b.execution_bias);
        assert_eq!(cl_b.execution_bias.standby_bonus, 8.0);
        assert_eq!(ag_b.execution_bias.standby_bonus, 0.0, "3.8% standby must get 0 bonus: {:?}", ag_b.execution_bias);
        assert!(ag_b.execution_bias.pace_bonus < 0.0, "agy pool pace must be negative: {:?}", ag_b.execution_bias);

        // `peerswarm schedule` must recommend Claude over Agy despite 17 vs 10 parked tickets!
        let adv = recommend_peer_with_excludes(&ws, &conn, "feature", "standard", None, true, &[]).unwrap();
        assert_eq!(adv.recommended_peer.as_deref(), Some("claude"), "advice={adv:?}");

        // Seed 6 pending merges -> rebase_risk == "high".
        for i in 1..=6 {
            conn.execute(
                "INSERT INTO merges (branch, head_sha, submitted_by, status, summary, created_at, updated_at)
                 VALUES (?1, 'deadbeef', 'agy', 'pending', 'm', ?2, ?2)",
                params![format!("work/agy/m-{i}"), old_s],
            )
            .unwrap();
        }
        set_meta(
            &conn,
            "pacing_surplus_since",
            &(now - chrono::Duration::minutes(15)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        )
        .unwrap();
        let poke = evaluate_pacing_poke_at(&ws, &conn, now)
            .unwrap()
            .expect("pacing poke must still fire under high rebase_risk");
        assert_eq!(poke.selector_peer.as_deref(), Some("claude"));
        assert_eq!(poke.rebase_risk, "high");
        assert!(
            poke.body.contains("10.0% active + 100.0% standby"),
            "poke must disclose full multi-account pool:\n{}",
            poke.body
        );
        assert!(
            poke.body.contains("High merge queue"),
            "poke under high rebase_risk must steer toward merge draining / non-overlapping work:\n{}",
            poke.body
        );
    }

    #[test]
    fn day1_low_confidence_burst_full_peer_not_donor_and_per_peer_5m_empty_idle_grace() {
        let dir = tempfile::tempdir().unwrap();
        let toml = r#"[project]
name = "day1-burst-and-5m-grace"
state_dir = "peerswarm.state"
master = "agy"

[budget]
pacing_poke_cooldown_mins = 30
pacing_poke_min_surplus_pct = 5.0
pacing_poke_idle_mins = 10

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"
plan_usd = 200

[peers.claude]
cli = "claude"
vendor = "anthropic"
model = "opus"
plan_usd = 200

[peers.codex]
cli = "codex"
vendor = "openai"
model = "gpt-6.3-astra"
plan_usd = 500
"#;
        std::fs::write(dir.path().join("peerswarm.toml"), toml).unwrap();
        let ws = Workspace::load_from_root(dir.path().to_path_buf()).unwrap();
        std::fs::create_dir_all(&ws.work_dir).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();

        let t0 = Utc::now();
        let t0_s = t0.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let t_40m_ago = (t0 - chrono::Duration::minutes(40)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let t_20m_ago = (t0 - chrono::Duration::minutes(20)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let t_5m_ago = (t0 - chrono::Duration::minutes(5)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let reset_codex = (t0 + chrono::Duration::hours(164)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let reset_claude = (t0 + chrono::Duration::hours(120)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let reset_agy = (t0 + chrono::Duration::hours(80)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

        conn.execute(
            "UPDATE peers SET desired_state = 'running', schedule_state = 'active', status = 'idle', breaker_state = 'closed'",
            [],
        )
        .unwrap();
        // Agy: 4% left -> CONSERVE/donor (must stay donor).
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct = 4.0, five_hour_remaining_pct = 90.0, weekly_resets_at = ?1, last_checked_at = ?2 WHERE peer_id = 'agy'",
            params![reset_agy, t0_s],
        )
        .unwrap();
        // Claude: 95% left with 120h left & 1 running subagent -> SURPLUS (busy idle grace = 10m).
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct = 95.0, five_hour_remaining_pct = 95.0, weekly_resets_at = ?1, last_checked_at = ?2 WHERE peer_id = 'claude'",
            params![reset_claude, t0_s],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO subagents (id, peer_id, parent_session_id, name, role, model, brief, status, started_at, last_seen_at)
             VALUES ('claude:w-1', 'claude', 'main', 'claude_worker', 'worker', 'opus', 'work', 'running', ?1, ?1)",
            params![t_40m_ago],
        )
        .unwrap();
        // Codex: fresh Day-1 reset (97% left, 164h to reset) right after a 35m xhigh burst (100% -> 97%):
        // low confidence keeps usage.rs `routing_status == FULL`, even though raw 1h projection < -5%.
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct = 97.0, five_hour_remaining_pct = 88.0, weekly_resets_at = ?1, last_checked_at = ?2 WHERE peer_id = 'codex'",
            params![reset_codex, t0_s],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO usage_snapshots (peer_id, account_id, weekly_remaining_pct, five_hour_remaining_pct, weekly_resets_at, source, created_at)
             VALUES ('codex', 'default', 100.0, 100.0, ?1, 'usage_cmd', ?2),
                    ('codex', 'default', 97.0, 88.0, ?1, 'usage_cmd', ?3)",
            params![reset_codex, t_40m_ago, t_5m_ago],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO token_deltas (peer_id, account_id, model, session_id, is_subagent, input_tokens, cache_read_tokens, cache_write_tokens, output_tokens, thinking_tokens, created_at)
             VALUES ('codex', 'default', 'gpt-6.3-astra', 's1', 1, 2000000, 45000000, 0, 500000, 0, ?1),
                    ('codex', 'default', 'gpt-6.3-astra', 's2', 1, 2000000, 40000000, 0, 500000, 0, ?2)",
            params![t_20m_ago, t_5m_ago],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, labels, created_at, updated_at)
             VALUES (701, 'Ready engineering task', 'feature', 'open', 'p1', 'standard', 'cpu-only', ?1, ?1)",
            params![t_40m_ago],
        )
        .unwrap();

        // Confirm fixture reproduces exact Day-1 state: FULL routing_status AND raw projected excess <= -5%.
        let rep = usage::compute_budget_report(&ws, &conn).unwrap();
        let codex_b = rep.peers.iter().find(|p| p.peer_id == "codex").unwrap();
        assert_eq!(codex_b.routing_status, "FULL", "Day-1 low-confidence burst must remain FULL: {:?}", codex_b.routing_reason);
        let codex_excess = codex_b
            .pacing
            .as_ref()
            .and_then(|p| p.projected_excess_above_reserve_pct)
            .expect("codex pacing projection");
        assert!(
            codex_excess <= -5.0,
            "fixture must produce noisy negative raw projection <= -5%, got {codex_excess}"
        );

        // 1. Codex must NOT be misclassified as DONOR, and at subs=0/jobs=0/idle qualifies as SURPLUS!
        let plan = build_scheduling_poke_plan_at(&ws, &conn, SchedulingPokeKind::PacingSurplus, t0, None).unwrap();
        let codex_p = plan.peers.iter().find(|p| p.peer_id == "codex").unwrap();
        let agy_p = plan.peers.iter().find(|p| p.peer_id == "agy").unwrap();
        assert_eq!(codex_p.role, "surplus", "Day-1 FULL empty-idle codex must be surplus, not donor: {}", codex_p.note);
        assert!(!plan.donor_peers.contains(&"codex".to_string()));
        assert_eq!(agy_p.role, "donor", "hard-floor agy must stay donor: {}", agy_p.note);

        // Duty steward must also trust FULL routing_status (codex is NOT a donor).
        let steward = select_duty_steward(&ws, &conn, &["claude"]).unwrap();
        assert_eq!(steward.peer_id, "codex");
        assert!(!steward.steward_is_donor, "Day-1 FULL codex must not be marked donor steward: {steward:?}");

        // 2. While Codex is awake (`status='busy'`) reading a review approval mail with subs=0 & jobs=0,
        // `build_soft_pacing_hint_at` must STILL attach the [pacing] hint!
        conn.execute("UPDATE peers SET status = 'busy' WHERE id = 'codex'", []).unwrap();
        let hint_while_busy = build_soft_pacing_hint_at(&ws, &conn, "codex", t0)
            .unwrap()
            .expect("busy FULL peer with subs=0/jobs=0 must receive soft pacing hint on inbox read");
        assert!(hint_while_busy.candidates.iter().any(|c| c.id == 701));
        conn.execute("UPDATE peers SET status = 'idle' WHERE id = 'codex'", []).unwrap();

        // 3. Per-peer sustain timers + 5m empty-idle grace (with NO global legacy `pacing_surplus_since`):
        // t0: starts independent timers for codex and claude, neither fires yet.
        assert!(evaluate_pacing_poke_at(&ws, &conn, t0).unwrap().is_none());
        assert!(get_meta(&conn, &pacing_surplus_since_key("codex")).is_some());
        assert!(get_meta(&conn, &pacing_surplus_since_key("claude")).is_some());

        // t0 + 4m: still < 5m empty-idle grace -> neither fires.
        assert!(evaluate_pacing_poke_at(&ws, &conn, t0 + chrono::Duration::minutes(4)).unwrap().is_none());

        // t0 + 5m: empty-idle codex fires right at 5m! Claude's timer MUST remain untouched at t0.
        let p_codex = evaluate_pacing_poke_at(&ws, &conn, t0 + chrono::Duration::minutes(5))
            .unwrap()
            .expect("empty-idle FULL codex must fire after 5m grace");
        assert_eq!(p_codex.selector_peer.as_deref(), Some("codex"));
        assert!(get_meta(&conn, &pacing_surplus_since_key("codex")).is_none());
        assert_eq!(
            get_meta(&conn, &pacing_surplus_since_key("claude")).as_deref(),
            Some(t0_s.as_str()),
            "poking codex must NOT reset claude's per-peer surplus timer"
        );

        // t0 + 9m: codex has unread poke, claude has 9m < 10m -> None.
        assert!(evaluate_pacing_poke_at(&ws, &conn, t0 + chrono::Duration::minutes(9)).unwrap().is_none());

        // t0 + 10m: claude (subs=1) matures at 10m and fires immediately without waiting an extra 5m!
        let p_claude = evaluate_pacing_poke_at(&ws, &conn, t0 + chrono::Duration::minutes(10))
            .unwrap()
            .expect("claude's independent 10m timer must mature right at t0+10m");
        assert_eq!(p_claude.selector_peer.as_deref(), Some("claude"));
    }

    /// Workspace with the live CuteAFD lock registry (raptor RTX, Spark pool, LAN seeds, maxq,
    /// CPU/export locks) and idle GPU telemetry, for the #708 queue-split tests.
    fn queue_split_ws() -> (tempfile::TempDir, Workspace, Connection) {
        let tmp = tempfile::tempdir().unwrap();
        let toml = r#"[project]
name = "test"
state_dir = "peerswarm.state"
master = "agy"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"

[resources]
order = ["sparks", "gpu0", "gpu1", "rhea", "moa", "kakapo", "cassowary", "maxq", "maxq-build", "build", "export-mem", "cpu-gate"]

[resources.definitions.sparks]
capacity = 1
description = "Serving Spark pool"

[resources.definitions.gpu0]
capacity = 1
description = "raptor RTX PRO 6000 GPU 0"

[resources.definitions.gpu1]
capacity = 1
description = "raptor RTX PRO 6000 GPU 1"

[resources.definitions.rhea]
capacity = 1
description = "Spark rank 4 (rhea, serving + fallback build seed)"

[resources.definitions.moa]
capacity = 1
description = "Spark rank 5 (moa, serving + fallback build seed)"

[resources.definitions.kakapo]
capacity = 3
description = "LAN-only GB10 build seed"

[resources.definitions.cassowary]
capacity = 3
description = "LAN-only GB10 build seed"

[resources.definitions.maxq]
capacity = 1
description = "maxq WSL2 SM120 GPU lock"

[resources.definitions.maxq-build]
capacity = 3
description = "maxq concurrent CPU compile/gate slots"

[resources.definitions.build]
capacity = 5
description = "raptor concurrent CPU compile slots"

[resources.definitions.export-mem]
capacity = 1
description = "raptor heavy export memory lock"

[resources.definitions.cpu-gate]
capacity = 3
description = "raptor concurrent full CPU gate leases"

[resources.pools.lan_seeds]
members = ["kakapo", "cassowary"]
fallback = ["rhea", "moa"]
"#;
        std::fs::write(tmp.path().join("peerswarm.toml"), toml).unwrap();
        let ws = Workspace::load_from_root(tmp.path().to_path_buf()).unwrap();
        std::fs::create_dir_all(&ws.work_dir).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();
        let now_s = Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        for idx in 0..2 {
            conn.execute(
                "INSERT INTO gpu_snapshots (host, gpu_index, name, util_pct, mem_used_mb, mem_total_mb, temp_c, power_w, created_at)
                 VALUES ('local', ?1, 'RTX PRO 6000', 0.0, 0, 98304, 30.0, 20.0, ?2)",
                params![idx, now_s],
            )
            .unwrap();
        }
        (tmp, ws, conn)
    }

    fn add_ticket(conn: &Connection, seq: i64, locks: &str, state: &str, age_mins: i64) {
        let created = (Utc::now() - chrono::Duration::minutes(age_mins))
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        conn.execute(
            "INSERT INTO resource_tickets (seq, resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, created_at, granted_at)
             VALUES (?1, ?2, 0, 0, ?3, ?1, 1, 'wip', 'x', ?4, CASE WHEN ?3 = 'held' THEN ?4 END)",
            params![seq, locks, state, created],
        )
        .unwrap();
        if state == "held" {
            for l in serde_json::from_str::<Vec<String>>(locks).unwrap() {
                conn.execute(
                    "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (?1, ?2, 0)",
                    params![seq, l],
                )
                .unwrap();
            }
        }
    }

    #[test]
    fn gpu_spark_backlog_lock_classification() {
        let (_tmp, ws, _conn) = queue_split_ws();
        let set = gpu_spark_backlog_locks(&ws);
        for l in ["gpu0", "gpu1", "sparks", "rhea", "moa", "kakapo", "cassowary"] {
            assert!(set.contains(l), "{l} must be a GPU/Spark backlog lock: {set:?}");
        }
        for l in ["maxq", "maxq-build", "build", "export-mem", "cpu-gate"] {
            assert!(!set.contains(l), "{l} must not be a GPU/Spark backlog lock: {set:?}");
        }
        let v = |xs: &[&str]| xs.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        assert!(is_gpu_spark_backlog_ticket(&v(&["gpu0", "export-mem"]), &set));
        assert!(is_gpu_spark_backlog_ticket(&v(&["gpu7"]), &set), "unregistered gpuN still counts");
        assert!(!is_gpu_spark_backlog_ticket(&v(&["build", "export-mem"]), &set));
        assert!(!is_gpu_spark_backlog_ticket(&v(&["maxq"]), &set));
        assert!(!is_gpu_spark_backlog_ticket(&[], &set));
    }

    #[test]
    fn export_mem_and_maxq_waiters_do_not_hold_gpu_spark_dispatch() {
        // #708 incident: export job holds build+export-mem for ~2h; two wip-native jobs queue on
        // build+export-mem, one job queues on maxq; every GPU and Spark is free and idle.
        let (_tmp, ws, conn) = queue_split_ws();
        add_ticket(&conn, 1, r#"["build","export-mem"]"#, "held", 140);
        add_ticket(&conn, 2, r#"["build","export-mem"]"#, "queued", 130);
        add_ticket(&conn, 3, r#"["build","export-mem"]"#, "queued", 10);
        add_ticket(&conn, 4, r#"["maxq"]"#, "queued", 5);

        let rep = crate::usage::compute_budget_report(&ws, &conn).unwrap();
        let cl = &rep.cluster;
        assert_eq!(cl.queued_hw_tickets, 3);
        assert_eq!(cl.oldest_queued_hw_mins, Some(130));
        assert_eq!(cl.queued_gpu_spark_tickets, 0);
        assert_eq!(cl.hw_queue_pressure, "low");
        assert_eq!(cl.queued_gate_build_tickets, 3);
        assert_eq!(cl.oldest_queued_gate_build_mins, Some(130));
        assert_eq!(cl.gate_build_queue_pressure, "high");
        assert_eq!(crate::usage::fmt_lock_counts(&cl.queued_gate_build_by_lock), "build=2, export-mem=2, maxq=1");
        assert!(
            !rep.recommendations.iter().any(|r| r.contains("GPU/Spark queue backlog")),
            "no GPU/Spark hold advice: {:?}",
            rep.recommendations
        );
        assert!(
            rep.recommendations.iter().any(|r| r.starts_with("Gate/build queue backlog HIGH: 3 waiter(s)")
                && r.contains("export-mem=2")
                && r.contains("maxq=1")),
            "gate/build queue must be reported: {:?}",
            rep.recommendations
        );
        assert!(
            rep.recommendations.iter().any(|r| r.starts_with("Local GPUs underutilized")),
            "idle GPUs must still be advertised: {:?}",
            rep.recommendations
        );

        let adv = recommend_peer(&ws, &conn, "perf", "standard", Some("bench"), true).unwrap();
        assert!(adv.hw_queue_warning.is_none(), "{:?}", adv.hw_queue_warning);
        let gb = adv.gate_build_queue.as_deref().unwrap_or("");
        assert!(
            gb.starts_with("3 gate/build waiter(s) queued (build=2, export-mem=2, maxq=1; oldest 130m, pressure=high)"),
            "{gb}"
        );
        assert!(adv.gpu_advisory.is_some(), "GPU nudge must not be suppressed by gate/build waiters");

        let hw = live_hardware_availability(&ws, &conn);
        assert!(hw.fits_now(GpuPayload::TwoRtx) && hw.fits_now(GpuPayload::Sparks), "{hw:?}");
    }

    #[test]
    fn real_gpu_spark_waiters_still_hold_dispatch() {
        let (_tmp, ws, conn) = queue_split_ws();
        add_ticket(&conn, 1, r#"["gpu0","gpu1"]"#, "held", 60);
        add_ticket(&conn, 2, r#"["gpu0"]"#, "queued", 50);
        add_ticket(&conn, 3, r#"["gpu1"]"#, "queued", 5);
        add_ticket(&conn, 4, r#"["sparks","gpu1"]"#, "queued", 3);

        let rep = crate::usage::compute_budget_report(&ws, &conn).unwrap();
        let cl = &rep.cluster;
        assert_eq!((cl.queued_gpu_spark_tickets, cl.queued_gate_build_tickets), (3, 0));
        assert_eq!(cl.hw_queue_pressure, "high");
        assert_eq!(cl.gate_build_queue_pressure, "low");
        assert_eq!(crate::usage::fmt_lock_counts(&cl.queued_gpu_spark_by_lock), "gpu0=1, gpu1=2, sparks=1");
        assert!(
            rep.recommendations.iter().any(|r| r.starts_with("GPU/Spark queue backlog HIGH: 3 waiter(s) queued (gpu0=1, gpu1=2, sparks=1; oldest 50m)")),
            "{:?}",
            rep.recommendations
        );
        assert!(!rep.recommendations.iter().any(|r| r.starts_with("Local GPUs underutilized")));

        let adv = recommend_peer(&ws, &conn, "perf", "standard", Some("bench"), true).unwrap();
        assert!(
            adv.hw_queue_warning.as_deref().unwrap_or("").starts_with("HIGH GPU/Spark queue backlog: 3 waiter(s)"),
            "{:?}",
            adv.hw_queue_warning
        );
        assert!(adv.gate_build_queue.is_none());
        assert!(adv.gpu_advisory.is_none());
    }

    #[test]
    fn mixed_gpu_and_export_waiters_are_split_per_ticket() {
        let (_tmp, ws, conn) = queue_split_ws();
        // Export holds export-mem; a job holding gpu0 waits on export-mem in a second ticket.
        add_ticket(&conn, 1, r#"["build","export-mem"]"#, "held", 90);
        add_ticket(&conn, 2, r#"["gpu0"]"#, "held", 80);
        add_ticket(&conn, 3, r#"["build","export-mem"]"#, "queued", 70);
        // A GPU+export ticket counts once, as GPU/Spark (it takes gpu1 when granted).
        add_ticket(&conn, 4, r#"["gpu1","export-mem"]"#, "queued", 15);
        // Off-grid Spark seed waiter counts as Spark; maxq and cpu-gate waiters do not.
        add_ticket(&conn, 5, r#"["kakapo"]"#, "queued", 2);
        add_ticket(&conn, 6, r#"["maxq"]"#, "queued", 1);
        add_ticket(&conn, 7, r#"["cpu-gate"]"#, "queued", 1);

        let rep = crate::usage::compute_budget_report(&ws, &conn).unwrap();
        let cl = &rep.cluster;
        assert_eq!(cl.queued_hw_tickets, 5);
        assert_eq!(cl.queued_gpu_spark_tickets, 2);
        assert_eq!(cl.oldest_queued_gpu_spark_mins, Some(15));
        assert_eq!(crate::usage::fmt_lock_counts(&cl.queued_gpu_spark_by_lock), "gpu1=1, kakapo=1");
        assert_eq!(cl.hw_queue_pressure, "elevated");
        assert_eq!(cl.queued_gate_build_tickets, 3);
        assert_eq!(cl.oldest_queued_gate_build_mins, Some(70));
        assert_eq!(
            crate::usage::fmt_lock_counts(&cl.queued_gate_build_by_lock),
            "build=1, cpu-gate=1, export-mem=1, maxq=1"
        );
        assert_eq!(cl.gate_build_queue_pressure, "high");
        assert!(!rep.recommendations.iter().any(|r| r.contains("GPU/Spark queue backlog HIGH")));
        assert!(rep.recommendations.iter().any(|r| r.starts_with("Gate/build queue backlog HIGH: 3 waiter(s)")));
        // Real GPU/Spark waiters exist, so the idle-GPU nudge stays quiet.
        assert!(!rep.recommendations.iter().any(|r| r.starts_with("Local GPUs underutilized")));

        let adv = recommend_peer(&ws, &conn, "perf", "standard", Some("bench"), true).unwrap();
        assert!(
            adv.hw_queue_warning.as_deref().unwrap_or("").starts_with("Elevated GPU/Spark queue backlog: 2 waiter(s) queued (gpu1=1, kakapo=1; oldest 15m)"),
            "{:?}",
            adv.hw_queue_warning
        );
        assert!(adv.gate_build_queue.as_deref().unwrap_or("").starts_with("3 gate/build waiter(s) queued"));
        assert!(adv.gpu_advisory.is_none());
    }

    #[test]
    fn live_hardware_availability_handles_pool_allow_and_corrupt_allow_json() {
        let dir = tempfile::tempdir().unwrap();
        let toml = r#"[project]
name = "test"
state_dir = "peerswarm.state"
master = "agy"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"

[resources]
pools_active = true
order = ["gpu0", "gpu1", "moa", "rhea", "kakapo"]

[resources.definitions.gpu0]
capacity = 1
description = "GPU 0"

[resources.definitions.gpu1]
capacity = 1
description = "GPU 1"

[resources.definitions.moa]
capacity = 1
description = "moa"

[resources.definitions.rhea]
capacity = 1
description = "rhea"

[resources.definitions.kakapo]
capacity = 3
description = "kakapo"

[resources.pools.gpu]
allocatable = true
members = ["gpu0", "gpu1"]
export_env = "PEERSWARM_GPU_DEVICES"
export_locks_env = "PEERSWARM_GPU_LOCKS"

[resources.pools.sparks]
allocatable = true
exclusive_members = true
members = ["moa", "rhea", "kakapo"]
export_env = "PEERSWARM_SPARK_HOSTS"
"#;
        std::fs::write(dir.path().join("peerswarm.toml"), toml).unwrap();
        let ws = Workspace::load_from_root(dir.path().to_path_buf()).unwrap();
        std::fs::create_dir_all(&ws.work_dir).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();
        crate::db::set_meta(&conn, "pools_active", "1").unwrap();
        let now_s = Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        for idx in 0..2 {
            conn.execute(
                "INSERT INTO gpu_snapshots (host, gpu_index, name, util_pct, mem_used_mb, mem_total_mb, temp_c, power_w, created_at)
                 VALUES ('local', ?1, 'RTX PRO 6000', 0.0, 0, 98304, 30.0, 20.0, ?2)",
                params![idx, now_s],
            )
            .unwrap();
        }
        // 1. Corrupt pool_allow_json on queued gpu:1 ticket: counted in rtx_queued, reserves 0 rtx_free.
        conn.execute(
            "INSERT INTO resource_tickets (seq, resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, stop_grace_secs, created_at, no_backfill, pool_allow_json)
             VALUES (1, '[\"gpu:1\"]', 0, 0, 'queued', 1, 1, 'grok', 'corrupt-gpu', 10, ?1, 0, '{bad')",
            params![now_s],
        )
        .unwrap();
        // 2. Feasible allowlisted sparks:1 ticket restricted to kakapo while moa, rhea, kakapo are free.
        conn.execute(
            "INSERT INTO resource_tickets (seq, resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, stop_grace_secs, created_at, no_backfill, pool_allow_json)
             VALUES (2, '[\"sparks:1\"]', 0, 0, 'queued', 1, 1, 'grok', 'allow-kakapo', 10, ?1, 0, '{\"sparks\":[\"kakapo\"]}')",
            params![now_s],
        )
        .unwrap();
        // 3. Also drain kakapo so ticket #2 becomes infeasible -> reserves 0 sparks demand.
        conn.execute(
            "INSERT INTO resource_drains (resource, reason, drained_by, drained_at)
             VALUES ('kakapo', 'maint', 'grok', ?1)",
            params![now_s],
        )
        .unwrap();
        let avail_drained = live_hardware_availability(&ws, &conn);
        assert_eq!(avail_drained.rtx_queued, 1);
        assert_eq!(
            avail_drained.rtx_free, 2,
            "corrupt pool_allow_json must fail closed and reserve 0 rtx_free demand"
        );
        assert_eq!(
            avail_drained.sparks_free_locks,
            vec!["moa".to_string(), "rhea".to_string()],
            "infeasible drained-allowlist sparks ticket must reserve 0 sparks demand"
        );

        // Undrain kakapo, hold moa and rhea so only 1 eligible spark (kakapo) remains; feasible
        // ticket #2 now reserves that 1 spark and empties sparks_free_locks.
        conn.execute("DELETE FROM resource_drains WHERE resource = 'kakapo'", [])
            .unwrap();
        for (seq, host) in [(10, "moa"), (11, "rhea")] {
            conn.execute(
                "INSERT INTO resource_tickets (seq, resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, stop_grace_secs, created_at, no_backfill)
                 VALUES (?1, ?2, 1, 0, 'held', 1, 1, 'grok', 'hold', 10, ?3, 0)",
                params![seq, format!("[\"{host}\"]"), now_s],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (?1, ?2, 0)",
                params![seq, host],
            )
            .unwrap();
        }
        let avail_live = live_hardware_availability(&ws, &conn);
        assert!(
            avail_live.sparks_free_locks.is_empty(),
            "feasible allowlisted sparks:1 must reserve remaining kakapo: {:?}",
            avail_live.sparks_free_locks
        );
    }

    #[test]
    fn armed_watches_satisfy_surplus_floor_and_suppress_pokes_and_hints() {
        let dir = tempfile::tempdir().unwrap();
        let toml = r#"[project]
name = "watch-floor"
state_dir = "peerswarm.state"
master = "agy"

[budget]
pacing_poke_cooldown_mins = 30
pacing_poke_min_surplus_pct = 5.0
pacing_poke_idle_mins = 10

[health]
auto_nudge_on_mail = false

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"
plan_usd = 200

[peers.codex]
cli = "codex"
vendor = "openai"
model = "gpt-6.3-astra"
plan_usd = 500
"#;
        std::fs::write(dir.path().join("peerswarm.toml"), toml).unwrap();
        let ws = Workspace::load_from_root(dir.path().to_path_buf()).unwrap();
        std::fs::create_dir_all(&ws.work_dir).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();

        let now = Utc::now();
        let now_s = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let exp_s = (now + chrono::Duration::hours(4)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let reset_far = (now + chrono::Duration::hours(120)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

        conn.execute(
            "UPDATE peers SET desired_state='running', schedule_state='active', status='idle', breaker_state='closed'",
            [],
        )
        .unwrap();
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct=80.0, weekly_resets_at=?1, last_checked_at=?2 WHERE peer_id='codex'",
            params![reset_far, now_s],
        )
        .unwrap();
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct=3.0, weekly_resets_at=?1, last_checked_at=?2 WHERE peer_id='agy'",
            params![reset_far, now_s],
        )
        .unwrap();
        for i in 1..=5 {
            conn.execute(
                "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
                 VALUES (?1, ?2, 'task', 'open', 'p1', 'standard', 'codex', '', ?3, ?3)",
                params![100 + i, format!("Held v10 item {i}"), now_s],
            )
            .unwrap();
        }

        // Before watches: codex (subs=0, watches=0) is SURPLUS and gets explicit full-backlog, cross-claim, idle+watch & anti-busywork guidance.
        let p0 = build_scheduling_poke_plan_at(&ws, &conn, SchedulingPokeKind::PacingSurplus, now, None).unwrap();
        let c0 = p0.peers.iter().find(|p| p.peer_id == "codex").unwrap();
        assert_eq!(c0.role, "surplus");
        assert_eq!(c0.armed_watches, 0);
        assert!(p0.body.contains("peerswarm item list --claimable"), "{}", p0.body);
        assert!(p0.body.contains("Cross-claim unstarted items freely"), "{}", p0.body);
        assert!(p0.body.contains("It is 100% okay to launch 0 new workers"), "{}", p0.body);
        assert!(p0.body.contains("No busywork / clean PRs"), "{}", p0.body);
        assert!(build_soft_pacing_hint_at(&ws, &conn, "codex", now).unwrap().is_some());

        // Arm 4 wake watches covering ALL 5 open items (#101..#104 intended + #105 target) -> 0 unwatched ready items remain -> surplus poke & soft hint both back off!
        for i in 1..=4 {
            conn.execute(
                "INSERT INTO wake_watches (peer_id, predicate, predicate_kind, target_item_id, intended_item_id, reason, status, created_at, expires_at)
                 VALUES ('codex', 'item_change:105:done', 'item_change', 105, ?1, 'waiting for v9 release', 'armed', ?2, ?3)",
                params![100 + i, now_s, exp_s],
            )
            .unwrap();
        }
        let p1 = build_scheduling_poke_plan_at(&ws, &conn, SchedulingPokeKind::PacingSurplus, now, None).unwrap();
        let c1 = p1.peers.iter().find(|p| p.peer_id == "codex").unwrap();
        assert_eq!(c1.armed_watches, 4);
        assert_eq!(c1.unwatched_ready_count, 0);
        assert!(c1.watch_covered);
        assert_eq!(c1.role, "balanced", "4 armed watches with 0 unwatched ready items must back off: {}", c1.note);
        assert!(c1.note.contains("watches=4"), "{}", c1.note);
        assert!(build_soft_pacing_hint_at(&ws, &conn, "codex", now).unwrap().is_none());
        set_meta(&conn, "pacing_surplus_since", &(now - chrono::Duration::minutes(20)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true)).unwrap();
        assert!(evaluate_pacing_poke_at(&ws, &conn, now).unwrap().is_none());

        // Add an unwatched independent ready open item #106 while codex still has subs=0 and watches=4:
        // watches MUST NOT mute subs=0 when ready open work exists!
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
             VALUES (106, 'Independent ready v10 feature', 'feature', 'open', 'p1', 'standard', 'codex', '', ?1, ?1)",
            params![now_s],
        )
        .unwrap();
        let p2 = build_scheduling_poke_plan_at(&ws, &conn, SchedulingPokeKind::PacingSurplus, now, None).unwrap();
        let c2 = p2.peers.iter().find(|p| p.peer_id == "codex").unwrap();
        assert_eq!(c2.unwatched_ready_count, 1);
        assert!(!c2.watch_covered, "watches must NOT silence subs=0 while unwatched ready work exists");
        assert_eq!(c2.role, "surplus", "{}", c2.note);
        assert!(c2.note.contains("open_ready=1"), "{}", c2.note);
        assert!(build_soft_pacing_hint_at(&ws, &conn, "codex", now).unwrap().is_some());

        // Once codex launches >= 2 real workers (subs=2 + watches=4 >= 4), watch_covered engages cleanly.
        for i in 1..=2 {
            conn.execute(
                "INSERT INTO subagents (id, peer_id, parent_session_id, name, role, model, brief, status, started_at, last_seen_at)
                 VALUES (?1, 'codex', 'main', ?2, 'worker', 'astra', 'w', 'running', ?3, ?3)",
                params![format!("codex:w{i}"), format!("worker-{i}"), now_s],
            )
            .unwrap();
        }
        let p3 = build_scheduling_poke_plan_at(&ws, &conn, SchedulingPokeKind::PacingSurplus, now, None).unwrap();
        let c3 = p3.peers.iter().find(|p| p.peer_id == "codex").unwrap();
        assert!(c3.watch_covered, "subs=2 + watches=4 should back off surplus pokes");
        assert_eq!(c3.role, "balanced", "{}", c3.note);
        assert!(build_soft_pacing_hint_at(&ws, &conn, "codex", now).unwrap().is_none());
    }

    #[test]
    fn cross_claim_guards_and_claimable_list_protect_live_work_and_allow_unstarted_takeover() {
        let dir = tempfile::tempdir().unwrap();
        let toml = r#"[project]
name = "cross-claim"
state_dir = "peerswarm.state"
master = "agy"

[budget]
pacing_poke_cooldown_mins = 30
pacing_poke_min_surplus_pct = 5.0
pacing_poke_idle_mins = 10

[health]
auto_nudge_on_mail = false

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"
plan_usd = 200

[peers.claude]
cli = "claude"
vendor = "anthropic"
model = "claude-opus-4-6"
plan_usd = 200

[peers.codex]
cli = "codex"
vendor = "openai"
model = "gpt-6.3-astra"
plan_usd = 500
"#;
        std::fs::write(dir.path().join("peerswarm.toml"), toml).unwrap();
        let ws = Workspace::load_from_root(dir.path().to_path_buf()).unwrap();
        std::fs::create_dir_all(&ws.work_dir).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();

        let now = Utc::now();
        let now_s = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let t10m = (now - chrono::Duration::minutes(10)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let t45m = (now - chrono::Duration::minutes(45)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let t75m = (now - chrono::Duration::minutes(75)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let reset_far = (now + chrono::Duration::hours(120)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

        conn.execute(
            "UPDATE peers SET desired_state='running', schedule_state='active', status='idle', breaker_state='closed'",
            [],
        )
        .unwrap();
        // codex & claude FULL (non-donor); agy DONOR (3%).
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct=85.0, weekly_resets_at=?1, last_checked_at=?2 WHERE peer_id IN ('codex','claude')",
            params![reset_far, now_s],
        )
        .unwrap();
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct=3.0, weekly_resets_at=?1, last_checked_at=?2 WHERE peer_id='agy'",
            params![reset_far, now_s],
        )
        .unwrap();

        // #701: claude open, 10m old (within 30m grace) -> Blocked
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
             VALUES (701, 'Fresh claude open', 'feature', 'open', 'p1', 'standard', 'claude', '', ?1, ?1)",
            params![t10m],
        ).unwrap();
        // #702: claude open, 45m old, 0 live work -> CrossClaim allowed!
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
             VALUES (702, 'Idle claude open', 'feature', 'open', 'p1', 'standard', 'claude', '', ?1, ?1)",
            params![t45m],
        ).unwrap();
        // #703: agy (donor) open, 10m old -> CrossClaim allowed immediately!
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
             VALUES (703, 'Donor agy open', 'feature', 'open', 'p1', 'standard', 'agy', '', ?1, ?1)",
            params![t10m],
        ).unwrap();
        // #704: claude in_progress, 45m idle (< 60m) -> Blocked
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
             VALUES (704, 'Recent claude in_progress', 'feature', 'in_progress', 'p1', 'standard', 'claude', '', ?1, ?1)",
            params![t45m],
        ).unwrap();
        // #705: claude in_progress, 75m idle, 0 live work/worktrees -> CrossClaim allowed!
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
             VALUES (705, 'Abandoned claude in_progress', 'feature', 'in_progress', 'p1', 'standard', 'claude', '', ?1, ?1)",
            params![t75m],
        ).unwrap();
        // #706: claude in_progress, 75m idle, BUT has a running subagent mentioning #706 -> Blocked!
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
             VALUES (706, 'Live subagent claude in_progress', 'feature', 'in_progress', 'p1', 'standard', 'claude', '', ?1, ?1)",
            params![t75m],
        ).unwrap();
        conn.execute(
            "INSERT INTO subagents (id, peer_id, parent_session_id, name, role, model, brief, status, started_at, last_seen_at)
             VALUES ('claude:s706', 'claude', 'main', '#706 live worker', 'worker', 'opus', 'working on #706', 'running', ?1, ?1)",
            params![now_s],
        ).unwrap();
        // #707: claude open, 75m idle, pinned `pin:claude` -> Blocked!
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
             VALUES (707, 'Pinned claude open', 'feature', 'open', 'p0', 'standard', 'claude', 'pin:claude', ?1, ?1)",
            params![t75m],
        ).unwrap();
        // #708: agy (donor) in_progress, 45m idle (>= 30m donor threshold), 0 live work -> CrossClaim allowed!
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
             VALUES (708, 'Donor agy idle in_progress', 'feature', 'in_progress', 'p1', 'standard', 'agy', '', ?1, ?1)",
            params![t45m],
        ).unwrap();

        let check = |id: i64| {
            let it = crate::pm::get_item(&conn, id).unwrap();
            check_cross_claim_eligibility(&ws, &conn, &it, "codex", now).unwrap()
        };
        assert!(matches!(check(701), CrossClaimDecision::Blocked { .. }), "#701 within 30m grace must block");
        assert!(matches!(check(702), CrossClaimDecision::CrossClaim { ref prev_owner, .. } if prev_owner == "claude"));
        assert!(matches!(check(703), CrossClaimDecision::CrossClaim { ref prev_owner, .. } if prev_owner == "agy"));
        assert!(matches!(check(704), CrossClaimDecision::Blocked { .. }), "#704 <60m non-donor in_progress must block");
        assert!(matches!(check(705), CrossClaimDecision::CrossClaim { ref prev_owner, .. } if prev_owner == "claude"));
        assert!(matches!(check(706), CrossClaimDecision::Blocked { ref reason } if reason.contains("running subagent")));
        assert!(matches!(check(707), CrossClaimDecision::Blocked { ref reason } if reason.contains("pinned")));
        assert!(matches!(check(708), CrossClaimDecision::CrossClaim { ref prev_owner, .. } if prev_owner == "agy"));

        // `list_claimable_items_for_peer` returns only the safely claimable items in priority/ownership order.
        let claimable = list_claimable_items_for_peer(&ws, &conn, "codex", now, None).unwrap();
        let got: Vec<(i64, String)> = claimable.iter().map(|c| (c.id, c.claim_kind.clone())).collect();
        assert_eq!(
            got,
            vec![
                (703, "donor_reclaimable".to_string()),
                (702, "cross_claim_open".to_string()),
                (705, "cross_claim_stalled".to_string()),
                (708, "cross_claim_stalled".to_string()),
            ],
            "unexpected claimable list: {got:?}"
        );
    }

    #[test]
    fn wip_overload_fires_4h_hygiene_soft_poke_for_non_surplus_peer_and_overload_wakeup_suffix() {
        let dir = tempfile::tempdir().unwrap();
        let toml = r#"[project]
name = "wip-hygiene"
state_dir = "peerswarm.state"
master = "agy"

[budget]
pacing_poke_cooldown_mins = 30
pacing_poke_min_surplus_pct = 5.0
pacing_poke_idle_mins = 10
max_concurrent_wip_per_peer = 6

[health]
auto_nudge_on_mail = false

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"
plan_usd = 200

[peers.codex]
cli = "codex"
vendor = "openai"
model = "gpt-6.3-astra"
plan_usd = 500
"#;
        std::fs::write(dir.path().join("peerswarm.toml"), toml).unwrap();
        let ws = Workspace::load_from_root(dir.path().to_path_buf()).unwrap();
        std::fs::create_dir_all(&ws.work_dir).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();

        let now = Utc::now();
        let now_s = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let old_s = (now - chrono::Duration::hours(6)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let reset_far = (now + chrono::Duration::hours(120)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

        conn.execute(
            "UPDATE peers SET desired_state='running', schedule_state='active', status='idle', breaker_state='closed'",
            [],
        )
        .unwrap();
        // Both peers are throttled/donor (neither is in surplus), so only WIP hygiene should fire for codex.
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct=8.0, weekly_resets_at=?1, last_checked_at=?2",
            params![reset_far, now_s],
        )
        .unwrap();
        for i in 1..=9 {
            conn.execute(
                "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
                 VALUES (?1, ?2, 'task', 'in_progress', 'p2', 'standard', 'codex', '', ?3, ?3)",
                params![200 + i, format!("Held v10 lane {i}"), old_s],
            )
            .unwrap();
        }

        // 1. Soft hint and compact wakeup suffix warn OVERLOADED instead of pushing new workers.
        let hint = build_soft_pacing_hint_at(&ws, &conn, "codex", now).unwrap().expect("wip overload hint");
        assert!(hint.wip_overloaded);
        assert_eq!(hint.in_progress_items, 9);
        let suffix = format_compact_wakeup_pacing_suffix(&hint);
        assert!(suffix.contains("wip=9/6 OVERLOADED"), "{suffix}");
        assert!(!suffix.contains("LAUNCH end-to-end"), "{suffix}");

        // 2. evaluate_pacing_poke_at emits a rate-limited WipHygiene poke for codex!
        let p1 = evaluate_pacing_poke_at(&ws, &conn, now).unwrap().expect("wip hygiene poke");
        assert_eq!(p1.kind, SchedulingPokeKind::WipHygiene);
        assert_eq!(p1.selector_peer.as_deref(), Some("codex"));
        assert!(p1.subject.contains("WIP hygiene poke: codex has 9/6"), "{}", p1.subject);
        assert!(p1.body.contains("Bring `in_progress` down to `<= 6`"), "{}", p1.body);

        // 3. Mark mail read (and keep synthetic test peer alive without a tmux session);
        //    within 4h cooldown it must NOT repeat; after 4h+ it fires again.
        conn.execute("UPDATE messages SET read_at = ?1, acked_at = ?1", params![now_s]).unwrap();
        conn.execute("UPDATE peers SET status='idle', breaker_state='closed' WHERE id='codex'", []).unwrap();
        assert!(evaluate_pacing_poke_at(&ws, &conn, now + chrono::Duration::hours(2)).unwrap().is_none());
        let t_later = now + chrono::Duration::hours(4) + chrono::Duration::minutes(5);
        let p2 = evaluate_pacing_poke_at(&ws, &conn, t_later)
            .unwrap()
            .expect("wip hygiene poke repeats after 4h if still overloaded");
        assert_eq!(p2.kind, SchedulingPokeKind::WipHygiene);
    }

    #[test]
    fn wip_saturated_idle_with_watches_instructs_parking_escalates_and_alerts_master() {
        crate::tmux::enable_process_test_tmux_isolation();
        let dir = tempfile::tempdir().unwrap();
        let toml = r#"[project]
name = "wip-sat-deadlock"
state_dir = "peerswarm.state"
master = "agy"

[budget]
pacing_poke_cooldown_mins = 30
pacing_poke_min_surplus_pct = 5.0
pacing_poke_idle_mins = 10
max_concurrent_wip_per_peer = 6

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"
plan_usd = 200

[peers.codex]
cli = "codex"
vendor = "openai"
model = "gpt-6.3-astra"
plan_usd = 500
"#;
        std::fs::write(dir.path().join("peerswarm.toml"), toml).unwrap();
        let ws = crate::config::Workspace::load_from_root(dir.path().to_path_buf()).unwrap();
        std::fs::create_dir_all(&ws.work_dir).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();

        let t0 = DateTime::parse_from_rfc3339("2026-12-22T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let iso = |dt: DateTime<Utc>| dt.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let reset_far = iso(t0 + chrono::Duration::hours(120));
        let old = iso(t0 - chrono::Duration::hours(3));

        conn.execute(
            "UPDATE peers SET desired_state='running', schedule_state='active', status='idle', breaker_state='closed'",
            [],
        )
        .unwrap();
        // Agy busy/donor, Codex heavily surplus (74% weekly left) with 6/6 stalled in_progress items,
        // 3 unwatched ready open items, and 4 armed GPU watches (NOT watch_covered!).
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct=12.0, weekly_resets_at=?1, last_checked_at=?2 WHERE peer_id='agy'",
            params![reset_far, iso(t0)],
        )
        .unwrap();
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct=74.0, weekly_resets_at=?1, last_checked_at=?2 WHERE peer_id='codex'",
            params![reset_far, iso(t0)],
        )
        .unwrap();
        for i in 1..=6 {
            conn.execute(
                "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
                 VALUES (?1, ?2, 'task', 'in_progress', 'p2', 'standard', 'codex', '', ?3, ?3)",
                params![300 + i, format!("Parked GPU lane {i}"), old],
            )
            .unwrap();
        }
        for i in 1..=6 {
            conn.execute(
                "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
                 VALUES (?1, ?2, 'task', 'open', 'p2', 'standard', 'codex', 'cpu-only', ?3, ?3)",
                params![400 + i, format!("Ready CPU ticket {i}"), old],
            )
            .unwrap();
        }
        for i in 1..=4 {
            conn.execute(
                "INSERT INTO wake_watches (peer_id, predicate, predicate_kind, target_resource, threshold, intended_item_id, reason, status, created_at, expires_at)
                 VALUES ('codex', 'resource_queue_le:gpu0:0', 'resource_queue_le', 'gpu0', 0, ?1, 'wait gpu0', 'armed', ?2, ?3)",
                params![300 + i, old, iso(t0 + chrono::Duration::hours(12))],
            )
            .unwrap();
        }

        // Soft pacing hint & compact wakeup suffix must flag 6/6 WIP saturation!
        let hint = build_soft_pacing_hint_at(&ws, &conn, "codex", t0).unwrap().expect("hint");
        assert!(!hint.wip_overloaded);
        assert!(hint.guidance.contains("WIP slots are full (6/6)"), "{}", hint.guidance);
        let suffix = format_compact_wakeup_pacing_suffix(&hint);
        assert!(suffix.contains("wip=6/6 full — park paused/watched items to open first"), "{suffix}");

        let ack_and_idle = |c: &Connection, dt: DateTime<Utc>| {
            c.execute("UPDATE messages SET read_at = ?1, acked_at = ?1 WHERE acked_at IS NULL", params![iso(dt)]).unwrap();
            c.execute("UPDATE peers SET status='idle', breaker_state='closed'", []).unwrap();
        };
        let master_alerts = |c: &Connection| -> i64 {
            c.query_row("SELECT COUNT(*) FROM messages WHERE to_peer='agy' AND subject LIKE 'Backlog starved:%'", [], |r| r.get(0)).unwrap()
        };

        // Poke #1: immediately instructs freeing 6/6 stalled WIP slots back to open.
        set_meta(&conn, &pacing_surplus_since_key("codex"), &iso(t0 - chrono::Duration::minutes(10))).unwrap();
        let p1 = evaluate_pacing_poke_at(&ws, &conn, t0).unwrap().expect("poke #1");
        assert!(p1.body.contains("Free stalled WIP slots first (`6/6` `in_progress`"), "{}", p1.body);
        assert!(p1.body.contains("park paused/watched/landed items to `open`"), "{}", p1.body);
        assert!(!p1.body.contains("Escalation (empty-idle poke"), "poke #1 should not escalate yet");
        assert_eq!(master_alerts(&conn), 0);

        // Poke #2 (20m later): armed watches MUST NOT wipe noop_surplus_pokes while unwatched ready items exist!
        ack_and_idle(&conn, t0);
        let t2 = t0 + chrono::Duration::minutes(20);
        set_meta(&conn, &pacing_surplus_since_key("codex"), &iso(t2 - chrono::Duration::minutes(10))).unwrap();
        let p2 = evaluate_pacing_poke_at(&ws, &conn, t2).unwrap().expect("poke #2");
        assert!(p2.body.contains("Escalation (empty-idle poke #2, `subs=0`, `in_progress=6/6`, `watches=4`"), "{}", p2.body);
        assert!(p2.body.contains("Break the WIP deadlock now"), "{}", p2.body);
        assert!(p2.body.contains("armed wake watches do **not** excuse `subs=0`"), "{}", p2.body);
        assert_eq!(master_alerts(&conn), 0, "master not alerted until poke #3 when matching_open > 1");

        // Poke #3 (40m later): still stuck idle despite 3 ready items -> alerts master agy!
        ack_and_idle(&conn, t2);
        let t3 = t2 + chrono::Duration::minutes(20);
        set_meta(&conn, &pacing_surplus_since_key("codex"), &iso(t3 - chrono::Duration::minutes(10))).unwrap();
        let p3 = evaluate_pacing_poke_at(&ws, &conn, t3).unwrap().expect("poke #3");
        assert!(p3.body.contains("Escalation (empty-idle poke #3"), "{}", p3.body);
        assert_eq!(master_alerts(&conn), 1, "master must be alerted on poke #3 when peer stays stuck despite ready backlog");
    }

    #[test]
    fn test_scheduling_budget_cache_reuse_and_fixed_clock_isolation() {
        crate::tmux::enable_process_test_tmux_isolation();
        crate::serve_cache::with_enabled_for_test(|| {
            let dir = tempfile::tempdir().unwrap();
            let toml = r#"[project]
name = "schedule-budget-cache"
state_dir = "peerswarm.state"
master = "agy"

[budget]
pacing_poke_cooldown_mins = 30
pacing_poke_idle_mins = 5
pacing_poke_min_surplus_pct = 5.0

[health]
auto_nudge_on_mail = false

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-high"
plan_usd = 200

[peers.codex]
cli = "codex"
vendor = "openai"
model = "gpt-6.3-astra"
plan_usd = 200
"#;
            std::fs::write(dir.path().join("peerswarm.toml"), toml).unwrap();
            let ws = crate::config::Workspace::load_from_root(dir.path().to_path_buf()).unwrap();
            std::fs::create_dir_all(&ws.work_dir).unwrap();
            let conn = crate::db::open_workspace_db(&ws).unwrap();
            struct CacheResetGuard;
            impl Drop for CacheResetGuard {
                fn drop(&mut self) {
                    crate::usage::invalidate_budget_cache();
                }
            }
            let _cache_guard = CacheResetGuard;
            crate::usage::invalidate_budget_cache();

            let iso = |dt: DateTime<Utc>| dt.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
            let live_now = Utc::now();
            let live_reset = iso(live_now + chrono::Duration::hours(120));

            conn.execute(
                "UPDATE peers SET desired_state='running', schedule_state='active', status='idle', breaker_state='closed'",
                [],
            )
            .unwrap();
            conn.execute(
                "UPDATE accounts SET weekly_remaining_pct=15.0, weekly_resets_at=?1, last_checked_at=?2 WHERE peer_id='agy'",
                params![live_reset, iso(live_now)],
            )
            .unwrap();
            conn.execute(
                "UPDATE accounts SET weekly_remaining_pct=95.0, weekly_resets_at=?1, last_checked_at=?2 WHERE peer_id='codex'",
                params![live_reset, iso(live_now)],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO items (id, title, kind, status, priority, tier, labels, created_at, updated_at)
                 VALUES (101, 'Ready CPU task', 'task', 'open', 'p1', 'standard', 'cpu-only', ?1, ?1)",
                params![iso(live_now - chrono::Duration::hours(2))],
            )
            .unwrap();

            // 1. Production build_scheduling_poke_plan populates BUDGET_CACHE on first call.
            let plan1 = build_scheduling_poke_plan(&ws, &conn, SchedulingPokeKind::PacingSurplus, None).unwrap();
            assert_eq!(plan1.selector_peer.as_deref(), Some("codex"));
            let codex1 = plan1.peers.iter().find(|p| p.peer_id == "codex").unwrap();
            assert_eq!(codex1.weekly_remaining_pct, Some(95.0));

            // 2. Mutate accounts directly in SQLite WITHOUT invalidating BUDGET_CACHE.
            //    Consecutive production calls (`build_scheduling_poke_plan` and `evaluate_pacing_poke`)
            //    must reuse the cached 8s report instead of running a fresh ~300ms DB scan.
            conn.execute(
                "UPDATE accounts SET weekly_remaining_pct=2.0 WHERE peer_id='codex'",
                [],
            )
            .unwrap();
            conn.execute(
                "UPDATE accounts SET weekly_remaining_pct=95.0 WHERE peer_id='agy'",
                [],
            )
            .unwrap();

            let plan2 = build_scheduling_poke_plan(&ws, &conn, SchedulingPokeKind::PacingSurplus, None).unwrap();
            assert_eq!(
                plan2.selector_peer.as_deref(),
                Some("codex"),
                "consecutive build_scheduling_poke_plan must reuse BUDGET_CACHE"
            );
            let codex2 = plan2.peers.iter().find(|p| p.peer_id == "codex").unwrap();
            assert_eq!(codex2.weekly_remaining_pct, Some(95.0));

            set_meta(
                &conn,
                &pacing_surplus_since_key("codex"),
                &iso(live_now - chrono::Duration::minutes(10)),
            )
            .unwrap();
            let live_poke = evaluate_pacing_poke(&ws, &conn)
                .unwrap()
                .expect("evaluate_pacing_poke must reuse BUDGET_CACHE and fire for cached codex surplus");
            assert_eq!(live_poke.selector_peer.as_deref(), Some("codex"));
            assert_eq!(
                live_poke.peers.iter().find(|p| p.peer_id == "codex").unwrap().weekly_remaining_pct,
                Some(95.0)
            );

            // 3. Invalidating BUDGET_CACHE forces the next production call to pick up the DB mutation.
            crate::usage::invalidate_budget_cache();
            let plan3 = build_scheduling_poke_plan(&ws, &conn, SchedulingPokeKind::PacingSurplus, None).unwrap();
            assert_eq!(plan3.selector_peer.as_deref(), Some("agy"));
            assert_eq!(
                plan3.peers.iter().find(|p| p.peer_id == "codex").unwrap().weekly_remaining_pct,
                Some(2.0)
            );

            // 4. Deterministic fixed-timestamp scheduling (`t0 = 2026-12-22T00:00:00Z`) bypasses
            //    the warm wall-clock BUDGET_CACHE and evaluates cleanly against injected `t0` even
            //    though `t0 + 120h` (`2026-12-27`) is already past wall clock.
            let t0 = DateTime::parse_from_rfc3339("2026-12-22T00:00:00Z")
                .unwrap()
                .with_timezone(&Utc);
            let reset_t0 = iso(t0 + chrono::Duration::hours(120));
            conn.execute("DELETE FROM messages", []).unwrap();
            conn.execute(
                "UPDATE peers SET desired_state='running', schedule_state='active', status='idle', breaker_state='closed'",
                [],
            )
            .unwrap();
            let _ = delete_meta(&conn, "scheduling_poke_last_sent_at");
            let _ = delete_meta(&conn, &pacing_poke_last_sent_key("codex"));
            conn.execute(
                "UPDATE accounts SET weekly_remaining_pct=12.0, weekly_resets_at=?1, last_checked_at=?2 WHERE peer_id='agy'",
                params![reset_t0, iso(t0)],
            )
            .unwrap();
            conn.execute(
                "UPDATE accounts SET weekly_remaining_pct=74.0, weekly_resets_at=?1, last_checked_at=?2 WHERE peer_id='codex'",
                params![reset_t0, iso(t0)],
            )
            .unwrap();

            let fixed_plan = build_scheduling_poke_plan_at(&ws, &conn, SchedulingPokeKind::PacingSurplus, t0, None).unwrap();
            assert_eq!(fixed_plan.selector_peer.as_deref(), Some("codex"));
            let fixed_codex = fixed_plan.peers.iter().find(|p| p.peer_id == "codex").unwrap();
            assert_eq!(fixed_codex.weekly_remaining_pct, Some(74.0));
            assert_eq!(fixed_codex.role, "surplus");
            assert!(
                fixed_codex.hours_to_reset.is_some_and(|h| (h - 120.0).abs() < 0.2),
                "expected ~120h to reset at t0, got {:?}",
                fixed_codex.hours_to_reset
            );

            set_meta(
                &conn,
                &pacing_surplus_since_key("codex"),
                &iso(t0 - chrono::Duration::minutes(10)),
            )
            .unwrap();
            let fixed_poke = evaluate_pacing_poke_at(&ws, &conn, t0)
                .unwrap()
                .expect("evaluate_pacing_poke_at must pass deterministically at t0 = 2026-12-22");
            assert_eq!(fixed_poke.selector_peer.as_deref(), Some("codex"));

            crate::usage::invalidate_budget_cache();
        });
    }

    #[test]
    fn test_supported_tiers_gating_across_schedule_steward_claimable_and_pokes() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path();
        std::fs::write(
            repo.join("peerswarm.toml"),
            r#"
[project]
name = "tier-gate-test"
master = "agy"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"

[peers.agy.tiers]
fast = "gemini-4-helium-high"
standard = "gemini-4-neon-xhigh"
premium = "gemini-4-hydrogen-tiered-xhigh"

[peers.grok]
cli = "grok"
vendor = "xai"
model = "grok-4.7"
effort = "xhigh"
supported_tiers = ["fast"]

[peers.grok.tiers]
fast = "grok-4.7 (xhigh)"
"#,
        )
        .unwrap();
        let ws = Workspace::load_from_root(repo.to_path_buf()).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();

        let t0 = DateTime::parse_from_rfc3339("2026-12-22T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let now_s = t0.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let reset_s = (t0 + chrono::Duration::hours(100))
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        conn.execute(
            "UPDATE peers SET desired_state='running', schedule_state='active', status='idle', breaker_state='closed'",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT OR REPLACE INTO accounts (peer_id, account_id, is_active, weekly_remaining_pct, weekly_resets_at, last_checked_at)
             VALUES ('agy', 'default', 1, 20.0, ?1, ?2), ('grok', 'default', 1, 95.0, ?1, ?2)",
            params![reset_s, now_s],
        )
        .unwrap();

        // 1. `recommend_peer_with_excludes` excludes fast-only grok on standard/premium, includes on fast.
        let std_adv = recommend_peer_with_excludes(&ws, &conn, "task", "standard", None, true, &[]).unwrap();
        let grok_std = std_adv.candidates.iter().find(|c| c.peer_id == "grok").unwrap();
        assert!(!grok_std.eligible, "grok must be ineligible for standard tier");
        assert_eq!(grok_std.tier_model, "-");
        assert!(grok_std.reasons.iter().any(|r| r.contains("UNSUPPORTED TIER 'standard'")));
        assert_eq!(std_adv.recommended_peer.as_deref(), Some("agy"));

        let prem_adv = recommend_peer_with_excludes(&ws, &conn, "task", "premium", None, true, &[]).unwrap();
        assert!(!prem_adv.candidates.iter().find(|c| c.peer_id == "grok").unwrap().eligible);

        let fast_adv = recommend_peer_with_excludes(&ws, &conn, "task", "fast", None, true, &[]).unwrap();
        let grok_fast = fast_adv.candidates.iter().find(|c| c.peer_id == "grok").unwrap();
        assert!(grok_fast.eligible, "grok must be eligible for fast tier");
        assert_eq!(grok_fast.tier_model, "grok-4.7 (xhigh)");

        // 2. Duty steward skips fast-only grok even when agy is excluded.
        let steward = select_duty_steward(&ws, &conn, &["agy"]).unwrap();
        assert_eq!(steward.peer_id, "agy", "fast-only peer must not become duty steward");

        // 3. `list_claimable_items_for_peer` and pacing pokes respect supported_tiers.
        let std_item = crate::pm::create_item(
            &conn,
            crate::pm::CreateItemInput {
                title: "Standard feature",
                body: "",
                kind: "feature",
                priority: "p1",
                tier: "standard",
                milestone: None,
                parent_id: None,
                owner_peer: None,
                created_by: "operator",
                branch: None,
                labels: "",
                gh_issue_number: None,
                gh_pr_number: None,
            },
        )
        .unwrap();

        let claimable_before = list_claimable_items_for_peer(&ws, &conn, "grok", t0, None).unwrap();
        assert!(claimable_before.is_empty(), "grok must see 0 claimable items when only standard items exist");

        let plan_no_fast =
            build_scheduling_poke_plan_at(&ws, &conn, SchedulingPokeKind::PacingSurplus, t0, None)
                .unwrap();
        assert!(
            !plan_no_fast.surplus_peers.iter().any(|p| p == "grok"),
            "fast-only grok must not be treated as surplus when 0 fast items exist"
        );

        let fast_item = crate::pm::create_item(
            &conn,
            crate::pm::CreateItemInput {
                title: "Fast doc cleanup",
                body: "",
                kind: "task",
                priority: "p2",
                tier: "fast",
                milestone: None,
                parent_id: None,
                owner_peer: None,
                created_by: "operator",
                branch: None,
                labels: "",
                gh_issue_number: None,
                gh_pr_number: None,
            },
        )
        .unwrap();

        let claimable_after = list_claimable_items_for_peer(&ws, &conn, "grok", t0, None).unwrap();
        assert_eq!(claimable_after.len(), 1);
        assert_eq!(claimable_after[0].id, fast_item.id);
        assert_ne!(claimable_after[0].id, std_item.id);

        let plan_with_fast =
            build_scheduling_poke_plan_at(&ws, &conn, SchedulingPokeKind::PacingSurplus, t0, None)
                .unwrap();
        assert_eq!(plan_with_fast.selector_peer.as_deref(), Some("grok"));
        assert!(plan_with_fast.body.contains("TIER-RESTRICTED"), "{}", plan_with_fast.body);
        assert!(plan_with_fast.body.contains(&format!("#{}", fast_item.id)), "{}", plan_with_fast.body);
        assert!(!plan_with_fast.body.contains(&format!("#{}", std_item.id)), "{}", plan_with_fast.body);
    }

    #[test]
    fn test_fast_only_peer_pacing_poke_requires_claimable_fast_items() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path();
        std::fs::write(
            repo.join("peerswarm.toml"),
            r#"
[project]
name = "fast-only-poke-test"
master = "agy"

[budget]
pacing_poke_cooldown_mins = 30
pacing_poke_min_surplus_pct = 5.0
pacing_poke_idle_mins = 10
pacing_poke_max_candidates = 12

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"

[peers.codex]
cli = "codex"
vendor = "openai"
model = "gpt-6.3-astra"

[peers.grok]
cli = "grok"
vendor = "xai"
model = "grok-4.7"
effort = "xhigh"
supported_tiers = ["fast"]

[peers.grok.tiers]
fast = "grok-4.7 (xhigh)"
"#,
        )
        .unwrap();
        let ws = Workspace::load_from_root(repo.to_path_buf()).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();

        let t0 = DateTime::parse_from_rfc3339("2026-12-22T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let now_s = t0.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let stale_s = (t0 - chrono::Duration::hours(3))
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let reset_s = (t0 + chrono::Duration::hours(100))
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        conn.execute(
            "UPDATE peers SET desired_state='running', schedule_state='active', status='idle', breaker_state='closed'",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT OR REPLACE INTO accounts (peer_id, account_id, is_active, weekly_remaining_pct, weekly_resets_at, last_checked_at)
             VALUES ('agy', 'default', 1, 4.0, ?1, ?2),
                    ('codex', 'default', 1, 4.0, ?1, ?2),
                    ('grok', 'default', 1, 95.0, ?1, ?2)",
            params![reset_s, now_s],
        )
        .unwrap();

        let mk_item = |title: &str, tier: &str, owner: Option<&str>| {
            crate::pm::create_item(
                &conn,
                crate::pm::CreateItemInput {
                    title,
                    body: "",
                    kind: "task",
                    priority: "p2",
                    tier,
                    milestone: None,
                    parent_id: None,
                    owner_peer: owner,
                    created_by: "operator",
                    branch: None,
                    labels: "",
                    gh_issue_number: None,
                    gh_pr_number: None,
                },
            )
            .unwrap()
        };
        let std_owned = mk_item("Standard leftover owned by codex", "standard", Some("codex"));
        let prem_open = mk_item("Premium planner work", "premium", None);
        conn.execute(
            "UPDATE items SET updated_at = ?1, created_at = ?1 WHERE id IN (?2, ?3)",
            params![stale_s, std_owned.id, prem_open.id],
        )
        .unwrap();

        let grok_pokes = |conn: &Connection| -> i64 {
            conn.query_row(
                "SELECT COUNT(*) FROM messages WHERE to_peer = 'grok' AND subject LIKE 'Scheduling poke:%'",
                [],
                |r| r.get(0),
            )
            .unwrap()
        };

        assert!(
            list_claimable_items_for_peer(&ws, &conn, "grok", t0, None)
                .unwrap()
                .is_empty(),
            "fast-only grok must see 0 claimable items when only standard/premium work exists"
        );
        assert!(
            evaluate_pacing_poke_at(&ws, &conn, t0).unwrap().is_none(),
            "first evaluate seeds surplus timers and must not fire"
        );
        let fired_none = evaluate_pacing_poke_at(&ws, &conn, t0 + chrono::Duration::minutes(12)).unwrap();
        assert!(
            fired_none.is_none(),
            "fast-only grok must not receive a pacing-surplus poke when 0 claimable fast items exist: {:?}",
            fired_none.as_ref().map(|p| (&p.selector_peer, &p.body))
        );
        assert_eq!(grok_pokes(&conn), 0, "0 pacing-surplus pokes must be emitted to grok");

        let fast_item = mk_item("Fast doc cleanup", "fast", None);
        let claimable = list_claimable_items_for_peer(&ws, &conn, "grok", t0, None).unwrap();
        assert_eq!(claimable.len(), 1);
        assert_eq!(claimable[0].id, fast_item.id);

        assert!(
            evaluate_pacing_poke_at(&ws, &conn, t0 + chrono::Duration::minutes(12))
                .unwrap()
                .is_none(),
            "adding a fast item re-seeds grok surplus persistence before the poke fires"
        );
        let fired = evaluate_pacing_poke_at(&ws, &conn, t0 + chrono::Duration::minutes(24))
            .unwrap()
            .expect("pacing poke should fire once a claimable fast item exists");
        assert_eq!(fired.selector_peer.as_deref(), Some("grok"));
        assert!(
            fired.body.contains(&format!("#{}", fast_item.id)),
            "poke highlights must include the claimable fast item:\n{}",
            fired.body
        );
        assert!(
            !fired.body.contains(&format!("#{}", std_owned.id)),
            "poke highlights must exclude standard items owned by another peer:\n{}",
            fired.body
        );
        assert!(
            !fired.body.contains(&format!("#{}", prem_open.id)),
            "poke highlights must exclude premium items:\n{}",
            fired.body
        );
        assert_eq!(grok_pokes(&conn), 1);
        for item in &fired.suggested_items {
            assert_eq!(
                item.0, fast_item.id,
                "suggested highlight items must be only the fast claimable item: {:?}",
                fired.suggested_items
            );
        }
    }

    fn fast_only_tier_workspace(name: &str) -> (tempfile::TempDir, Workspace, Connection) {
        crate::tmux::enable_process_test_tmux_isolation();
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path();
        std::fs::write(
            repo.join("peerswarm.toml"),
            format!(
                r#"
[project]
name = "{name}"
master = "agy"

[budget]
pacing_poke_cooldown_mins = 30
pacing_poke_min_surplus_pct = 5.0
pacing_poke_idle_mins = 10
pacing_poke_max_candidates = 12

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"

[peers.claude]
cli = "claude"
vendor = "anthropic"
model = "opus"

[peers.grok]
cli = "grok"
vendor = "xai"
model = "grok-4.7"
effort = "xhigh"
supported_tiers = ["fast"]

[peers.grok.tiers]
fast = "grok-4.7 (xhigh)"
"#
            ),
        )
        .unwrap();
        let ws = Workspace::load_from_root(repo.to_path_buf()).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();
        (dir, ws, conn)
    }

    fn seed_fast_only_peers(conn: &Connection, t0: DateTime<Utc>, grok_pct: f64, other_pct: f64) {
        let now_s = t0.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let reset_s = (t0 + chrono::Duration::hours(100))
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        conn.execute(
            "UPDATE peers SET desired_state='running', schedule_state='active', status='idle', breaker_state='closed'",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT OR REPLACE INTO accounts (peer_id, account_id, is_active, weekly_remaining_pct, weekly_resets_at, last_checked_at)
             VALUES ('agy', 'default', 1, ?3, ?1, ?2),
                    ('claude', 'default', 1, ?3, ?1, ?2),
                    ('grok', 'default', 1, ?4, ?1, ?2)",
            params![reset_s, now_s, other_pct, grok_pct],
        )
        .unwrap();
    }

    #[test]
    fn test_restricted_peer_with_zero_claimable_tier_work_is_not_surplus() {
        let (_dir, ws, conn) = fast_only_tier_workspace("restricted-not-surplus");
        let t0 = DateTime::parse_from_rfc3339("2026-12-22T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        seed_fast_only_peers(&conn, t0, 95.0, 4.0);
        let stale_s = (t0 - chrono::Duration::hours(3))
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
             VALUES (1, 'Standard leftover', 'task', 'open', 'p1', 'standard', NULL, '', ?1, ?1),
                    (2, 'Premium leftover', 'task', 'open', 'p1', 'premium', NULL, '', ?1, ?1)",
            params![stale_s],
        )
        .unwrap();

        assert!(
            list_claimable_items_for_peer(&ws, &conn, "grok", t0, None)
                .unwrap()
                .is_empty(),
            "fast-only grok must have 0 claimable matching-tier items"
        );
        let plan =
            build_scheduling_poke_plan_at(&ws, &conn, SchedulingPokeKind::PacingSurplus, t0, None)
                .unwrap();
        let grok = plan.peers.iter().find(|p| p.peer_id == "grok").unwrap();
        assert_ne!(
            grok.role, "surplus",
            "restricted peer with 0 claimable matching items must not be surplus: {:?}",
            grok
        );
        assert!(
            !plan.surplus_peers.iter().any(|p| p == "grok"),
            "surplus_peers must exclude grok: {:?}",
            plan.surplus_peers
        );
        // Unrestricted peers still treat the global open backlog as surplus-eligible work.
        assert!(
            plan.candidates.iter().any(|c| c.id == 1),
            "standard open work must remain a candidate for unrestricted peers"
        );
    }

    #[test]
    fn test_fast_only_peer_sees_matching_orphaned_review_after_first_eight() {
        let (_dir, ws, conn) = fast_only_tier_workspace("orphan-tier-filter");
        let t0 = DateTime::parse_from_rfc3339("2026-12-22T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        seed_fast_only_peers(&conn, t0, 95.0, 4.0);
        let old = (t0 - chrono::Duration::hours(2))
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        for id in 1..=8 {
            conn.execute(
                "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
                 VALUES (?1, ?2, 'task', 'review', 'p0', 'standard', 'claude', '', ?3, ?3)",
                params![id, format!("Standard orphaned review {id}"), old],
            )
            .unwrap();
        }
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
             VALUES (9, 'Fast orphaned review', 'task', 'review', 'p3', 'fast', NULL, '', ?1, ?1)",
            params![old],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
             VALUES (10, 'Fast claimable cleanup', 'task', 'open', 'p2', 'fast', NULL, '', ?1, ?1)",
            params![old],
        )
        .unwrap();

        let plan =
            build_scheduling_poke_plan_at(&ws, &conn, SchedulingPokeKind::PacingSurplus, t0, None)
                .unwrap();
        assert_eq!(
            plan.orphaned_review_items.len(),
            9,
            "plan must keep the full orphaned-review pool until per-peer filtering: {:?}",
            plan.orphaned_review_items
        );
        assert_eq!(plan.orphaned_review_items[8].id, 9);
        assert_eq!(plan.selector_peer.as_deref(), Some("grok"));
        assert!(
            plan.body.contains("### Orphaned Review Items"),
            "fast-only selector must still see the matching 9th orphaned review:\n{}",
            plan.body
        );
        assert!(
            plan.body.contains("#9 [p3|owner=-|"),
            "matching fast orphaned review #9 must appear after filtering:\n{}",
            plan.body
        );
        assert!(
            !plan.body.contains("Standard orphaned review"),
            "standard orphaned reviews must stay hidden from a fast-only peer:\n{}",
            plan.body
        );
    }

    #[test]
    fn test_fast_only_owner_sees_or_is_notified_about_own_stalled_standard_item() {
        let (_dir, ws, conn) = fast_only_tier_workspace("owned-stalled-tier");
        let t0 = DateTime::parse_from_rfc3339("2026-12-22T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        seed_fast_only_peers(&conn, t0, 95.0, 4.0);
        let stalled_s = (t0 - chrono::Duration::minutes(20))
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let old = (t0 - chrono::Duration::hours(2))
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
             VALUES (50, 'Grok owned stalled standard lane', 'task', 'in_progress', 'p1', 'standard', 'grok', '', ?1, ?1),
                    (51, 'Claude stalled standard lane', 'task', 'in_progress', 'p1', 'standard', 'claude', '', ?2, ?2)",
            params![stalled_s, old],
        )
        .unwrap();

        // No matching-tier claimable work: grok is not surplus, but must still be notified.
        assert!(
            evaluate_pacing_poke_at(&ws, &conn, t0).unwrap().is_none(),
            "restricted owner with only unmatched stalled work must not get a surplus poke"
        );
        let notice: String = conn
            .query_row(
                "SELECT body FROM messages
                 WHERE to_peer = 'grok' AND subject LIKE 'Owned stalled work outside supported tiers:%'
                 ORDER BY id DESC LIMIT 1",
                [],
                |r| r.get(0),
            )
            .expect("fast-only owner must be notified about its own stalled standard item");
        assert!(
            notice.contains("#50"),
            "owner notice must name the stalled standard item:\n{notice}"
        );
        let grok_plan =
            build_scheduling_poke_plan_at(&ws, &conn, SchedulingPokeKind::PacingSurplus, t0, None)
                .unwrap();
        assert!(
            !grok_plan.surplus_peers.iter().any(|p| p == "grok"),
            "owned unmatched stalled work must not make the restricted peer surplus"
        );
        // Mail nudge can open the breaker in tests; restore a selectable idle peer.
        seed_fast_only_peers(&conn, t0, 95.0, 4.0);

        // With a claimable fast item, grok is selected and must still see its own stalled standard item.
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
             VALUES (52, 'Fast claimable cleanup', 'task', 'open', 'p2', 'fast', NULL, '', ?1, ?1)",
            params![old],
        )
        .unwrap();
        let plan =
            build_scheduling_poke_plan_at(&ws, &conn, SchedulingPokeKind::PacingSurplus, t0, None)
                .unwrap();
        assert_eq!(plan.selector_peer.as_deref(), Some("grok"));
        assert!(
            plan.body.contains("#50"),
            "fast-only owner must still see its own stalled standard item:\n{}",
            plan.body
        );
        assert!(
            plan.body.contains("Grok owned stalled standard lane"),
            "owned stalled standard title must remain visible:\n{}",
            plan.body
        );
        assert!(
            !plan.body.contains("#51") && !plan.body.contains("Claude stalled standard lane"),
            "other peers' unsupported-tier stalled items must stay hidden:\n{}",
            plan.body
        );
        let hint = build_soft_pacing_hint_at(&ws, &conn, "grok", t0)
            .unwrap()
            .expect("fast-only grok with claimable fast work should get a hint");
        assert!(
            hint.stalled.iter().any(|s| s.id == 50),
            "soft hint must keep owner visibility of stalled standard #50: {:?}",
            hint.stalled
        );
        assert!(
            hint.stalled.iter().all(|s| s.id != 51),
            "soft hint must hide claude's unsupported-tier stalled item: {:?}",
            hint.stalled
        );
    }

    fn grok_unsupported_stalled_notice_count(conn: &Connection) -> i64 {
        conn.query_row(
            "SELECT COUNT(*) FROM messages
             WHERE to_peer = 'grok' AND subject LIKE 'Owned stalled work outside supported tiers:%'",
            [],
            |r| r.get(0),
        )
        .unwrap()
    }

    fn ack_grok_unsupported_stalled_notices(conn: &Connection, at: DateTime<Utc>) {
        let at_s = at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        conn.execute(
            "UPDATE messages SET read_at = ?1, acked_at = ?1
             WHERE to_peer = 'grok' AND subject LIKE 'Owned stalled work outside supported tiers:%'",
            params![at_s],
        )
        .unwrap();
    }

    fn seed_grok_owned_stalled_standard_item(
        conn: &Connection,
        id: i64,
        title: &str,
        stalled_s: &str,
    ) {
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
             VALUES (?1, ?2, 'task', 'in_progress', 'p1', 'standard', 'grok', '', ?3, ?3)",
            params![id, title, stalled_s],
        )
        .unwrap();
    }

    #[test]
    fn test_unsupported_stalled_notice_same_set_skips_hourly_repeat() {
        let (_dir, ws, conn) = fast_only_tier_workspace("unsupported-stalled-same-set");
        let t0 = DateTime::parse_from_rfc3339("2026-12-22T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        seed_fast_only_peers(&conn, t0, 95.0, 4.0);
        let stalled_s = (t0 - chrono::Duration::minutes(20))
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        seed_grok_owned_stalled_standard_item(
            &conn,
            50,
            "Grok owned stalled standard lane",
            &stalled_s,
        );

        assert!(evaluate_pacing_poke_at(&ws, &conn, t0).unwrap().is_none());
        assert_eq!(
            grok_unsupported_stalled_notice_count(&conn),
            1,
            "first evaluation must notify the restricted owner"
        );
        assert_eq!(
            get_meta(&conn, &unsupported_stalled_notice_ids_key("grok")).as_deref(),
            Some("50")
        );

        // Unread notice of the same kind must suppress a repeat even after the old 60-minute window.
        seed_fast_only_peers(&conn, t0, 95.0, 4.0);
        assert!(
            evaluate_pacing_poke_at(&ws, &conn, t0 + chrono::Duration::minutes(60))
                .unwrap()
                .is_none()
        );
        assert_eq!(
            grok_unsupported_stalled_notice_count(&conn),
            1,
            "unread unsupported-tier stalled notice must not be stacked"
        );

        ack_grok_unsupported_stalled_notices(&conn, t0 + chrono::Duration::minutes(60));
        seed_fast_only_peers(&conn, t0, 95.0, 4.0);
        assert!(
            evaluate_pacing_poke_at(&ws, &conn, t0 + chrono::Duration::minutes(61))
                .unwrap()
                .is_none()
        );
        assert_eq!(
            grok_unsupported_stalled_notice_count(&conn),
            1,
            "same stalled item set must not re-notify after 60 minutes"
        );

        seed_fast_only_peers(&conn, t0, 95.0, 4.0);
        assert!(
            evaluate_pacing_poke_at(&ws, &conn, t0 + chrono::Duration::hours(24))
                .unwrap()
                .is_none()
        );
        assert_eq!(
            grok_unsupported_stalled_notice_count(&conn),
            2,
            "same stalled item set may re-notify after the 24-hour cooldown"
        );
    }

    #[test]
    fn test_unsupported_stalled_notice_changed_set_sends_again() {
        let (_dir, ws, conn) = fast_only_tier_workspace("unsupported-stalled-changed-set");
        let t0 = DateTime::parse_from_rfc3339("2026-12-22T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        seed_fast_only_peers(&conn, t0, 95.0, 4.0);
        let stalled_s = (t0 - chrono::Duration::minutes(20))
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        seed_grok_owned_stalled_standard_item(
            &conn,
            50,
            "Grok owned stalled standard lane",
            &stalled_s,
        );

        assert!(evaluate_pacing_poke_at(&ws, &conn, t0).unwrap().is_none());
        assert_eq!(grok_unsupported_stalled_notice_count(&conn), 1);
        ack_grok_unsupported_stalled_notices(&conn, t0);
        seed_fast_only_peers(&conn, t0, 95.0, 4.0);

        seed_grok_owned_stalled_standard_item(
            &conn,
            53,
            "Second grok owned stalled standard lane",
            &stalled_s,
        );
        assert!(
            evaluate_pacing_poke_at(&ws, &conn, t0 + chrono::Duration::minutes(5))
                .unwrap()
                .is_none()
        );
        assert_eq!(
            grok_unsupported_stalled_notice_count(&conn),
            2,
            "a changed stalled item set must re-notify immediately"
        );
        let latest: String = conn
            .query_row(
                "SELECT body FROM messages
                 WHERE to_peer = 'grok' AND subject LIKE 'Owned stalled work outside supported tiers:%'
                 ORDER BY id DESC LIMIT 1",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(
            latest.contains("#50") && latest.contains("#53"),
            "changed-set notice must name the new stalled item set:\n{latest}"
        );
        assert_eq!(
            get_meta(&conn, &unsupported_stalled_notice_ids_key("grok")).as_deref(),
            Some("50,53")
        );
    }

    #[test]
    fn test_unsupported_stalled_notice_mail_failure_does_not_abort_pacing() {
        let (_dir, ws, conn) = fast_only_tier_workspace("unsupported-stalled-mail-fail");
        let t0 = DateTime::parse_from_rfc3339("2026-12-22T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        seed_fast_only_peers(&conn, t0, 95.0, 4.0);
        let stalled_s = (t0 - chrono::Duration::minutes(20))
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        seed_grok_owned_stalled_standard_item(
            &conn,
            50,
            "Grok owned stalled standard lane",
            &stalled_s,
        );
        conn.execute_batch(
            "CREATE TRIGGER fail_unsupported_stalled_notice
             BEFORE INSERT ON messages
             WHEN NEW.subject LIKE 'Owned stalled work outside supported tiers:%'
             BEGIN
               SELECT RAISE(ABORT, 'forced unsupported stalled notice send failure');
             END;",
        )
        .unwrap();

        let failed = evaluate_pacing_poke_at(&ws, &conn, t0);
        assert!(
            failed.is_ok(),
            "send_mail failure on the unsupported-tier notice must not abort pacing evaluation: {failed:?}"
        );
        assert_eq!(
            grok_unsupported_stalled_notice_count(&conn),
            0,
            "forced send failure must not persist a notice"
        );
        assert!(
            get_meta(&conn, &unsupported_stalled_notice_key("grok")).is_none(),
            "failed send must not record the notice cooldown timestamp"
        );
        assert!(
            get_meta(&conn, &unsupported_stalled_notice_ids_key("grok")).is_none(),
            "failed send must not record the notified item set"
        );

        conn.execute_batch("DROP TRIGGER fail_unsupported_stalled_notice;")
            .unwrap();
        seed_fast_only_peers(&conn, t0, 95.0, 4.0);
        assert!(
            evaluate_pacing_poke_at(&ws, &conn, t0 + chrono::Duration::minutes(1))
                .unwrap()
                .is_none()
        );
        assert_eq!(
            grok_unsupported_stalled_notice_count(&conn),
            1,
            "later evaluation must retry the notice after a transient send failure"
        );
        assert_eq!(
            get_meta(&conn, &unsupported_stalled_notice_ids_key("grok")).as_deref(),
            Some("50")
        );
    }

    #[test]
    fn test_drain_status_winddown_poke_and_completion_notice() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path();
        std::fs::write(
            repo.join("peerswarm.toml"),
            r#"
[project]
name = "drain-test"
master = "agy"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"

[peers.grok]
cli = "grok"
vendor = "xai"
model = "grok-4.7"
"#,
        )
        .unwrap();
        let ws = Workspace::load_from_root(repo.to_path_buf()).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();

        let t0 = DateTime::parse_from_rfc3339("2026-12-22T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let now_s = t0.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        conn.execute(
            "UPDATE peers SET desired_state='running', schedule_state='active', status='idle', breaker_state='closed'",
            [],
        )
        .unwrap();

        let owned = crate::pm::create_item(
            &conn,
            crate::pm::CreateItemInput {
                title: "In-flight ticket",
                body: "",
                kind: "task",
                priority: "p1",
                tier: "fast",
                milestone: None,
                parent_id: None,
                owner_peer: Some("grok"),
                created_by: "operator",
                branch: Some("work/grok/inflight"),
                labels: "",
                gh_issue_number: None,
                gh_pr_number: None,
            },
        )
        .unwrap();
        crate::pm::claim_item(&conn, owned.id, "grok").unwrap();

        let unowned = crate::pm::create_item(
            &conn,
            crate::pm::CreateItemInput {
                title: "New ticket",
                body: "",
                kind: "task",
                priority: "p2",
                tier: "fast",
                milestone: None,
                parent_id: None,
                owner_peer: None,
                created_by: "operator",
                branch: None,
                labels: "",
                gh_issue_number: None,
                gh_pr_number: None,
            },
        )
        .unwrap();

        conn.execute(
            "INSERT INTO subagents (id, peer_id, parent_session_id, name, role, model, brief, status, started_at, last_seen_at)
             VALUES ('grok:pane:inflight', 'grok', 'live-pane', 'In-flight worker', 'subagent', 'gemini-helium', '', 'running', ?1, ?1)",
            params![now_s],
        )
        .unwrap();

        set_schedule_state(&ws, &conn, "grok", "draining", Some("switching to fast-only")).unwrap();

        // 1. Draining peer cannot claim new items without --force, and sees 0 claimable items.
        assert!(crate::pm::claim_item(&conn, unowned.id, "grok").is_err());
        assert!(list_claimable_items_for_peer(&ws, &conn, "grok", t0, None)
            .unwrap()
            .is_empty());

        // 2. Initial wind-down poke reports active owned item + running subagent and sends DRAIN mail.
        let st = send_drain_winddown_poke_at(
            &ws,
            &conn,
            "grok",
            Some("switching to fast-only"),
            true,
            t0,
        )
        .unwrap();
        assert!(!st.is_drained);
        assert_eq!(st.owned_active_items.len(), 1);
        assert_eq!(st.running_subagents, 1);

        let drain_mail_count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM messages WHERE to_peer = 'grok' AND subject LIKE 'DRAIN %'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(drain_mail_count, 1);

        // 3. Periodic evaluator does NOT stack duplicate unread DRAIN pokes.
        let actions_dup = evaluate_drain_winddown_pokes_at(&ws, &conn, t0 + chrono::Duration::hours(2)).unwrap();
        assert_eq!(actions_dup, 0);

        // 4. Once owned item is released and subagent finishes, evaluator emits one-time peer.drained + operator chat.
        crate::pm::update_item(
            &conn,
            owned.id,
            crate::pm::UpdateItemInput {
                status: Some("open"),
                owner_peer: Some("none"),
                actor: "grok",
                ..Default::default()
            },
        )
        .unwrap();
        conn.execute(
            "UPDATE subagents SET status = 'completed', ended_at = ?1 WHERE id = 'grok:pane:inflight'",
            params![now_s],
        )
        .unwrap();

        // An approved merge submitted by grok (waiting on master to land) must NOT block drain,
        // whereas a pending merge submitted by grok DOES block drain until approved/merged.
        conn.execute(
            "INSERT INTO merges (item_id, branch, base_branch, submitted_by, status, review_tier, summary, created_at, updated_at)
             VALUES (?1, 'work/grok/approved', 'dev', 'grok', 'approved', 'standard', 'approved merge', ?2, ?2)",
            params![owned.id, now_s],
        )
        .unwrap();

        let st_clear = compute_peer_drain_status(&conn, "grok").unwrap();
        assert!(st_clear.is_drained, "approved merge waiting on master must not block drain");
        assert!(st_clear.open_merges.is_empty());

        let actions_done = evaluate_drain_winddown_pokes_at(&ws, &conn, t0 + chrono::Duration::minutes(30)).unwrap();
        assert_eq!(actions_done, 1);
        let actions_done_again = evaluate_drain_winddown_pokes_at(&ws, &conn, t0 + chrono::Duration::minutes(60)).unwrap();
        assert_eq!(actions_done_again, 0, "peer.drained notice must fire only once per drain cycle");

        let op_chat_count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM messages WHERE from_peer = 'grok' AND to_peer = 'operator' AND kind = 'chat' AND subject LIKE '%fully drained%'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(op_chat_count, 1);
    }
}
