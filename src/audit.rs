use crate::config::Workspace;
use crate::db::{append_swarm_log, get_meta, log_event, set_meta};
use crate::mail::{self, SendMailInput};
use crate::schedule::{
    compact_snippet, item_is_externally_blocked, item_is_held, item_pinned_target, priority_rank,
    running_subagent_item_ids, select_duty_steward, stalled_item_non_actionable_reason,
};
use crate::tmux;
use crate::usage;
use anyhow::Result;
use chrono::{DateTime, Utc};
use rusqlite::{params, Connection};
use serde::Serialize;
use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};

#[derive(Debug, Clone, Serialize)]
pub struct BoardAuditCounts {
    pub open: usize,
    pub in_progress_total: usize,
    pub in_progress_live: usize,
    pub in_progress_parked: usize,
    pub review: usize,
    pub blocked: usize,
    pub pending_merges: usize,
    pub open_reviews: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct AuditBottleneckItem {
    pub id: i64,
    pub status: String,
    pub priority: String,
    pub owner_peer: Option<String>,
    pub milestone: Option<String>,
    pub is_active_milestone: bool,
    pub direct_dependents: usize,
    pub transitive_dependents: usize,
    pub idle_hours: f64,
    pub title: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct AuditPhaseMismatchItem {
    pub id: i64,
    pub current_status: String,
    pub suggested_status: String,
    pub priority: String,
    pub owner_peer: Option<String>,
    pub idle_hours: f64,
    pub reason: String,
    pub title: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct AuditBlockedIssue {
    pub id: i64,
    /// `"cleared"` (all SQL blockers done/cancelled) | `"unlinked"` (zero `item_deps` and no external label)
    pub kind: String,
    pub priority: String,
    pub owner_peer: Option<String>,
    pub idle_hours: f64,
    pub resolved_blockers: Vec<i64>,
    pub title: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct AuditOrphanedReview {
    pub id: i64,
    pub priority: String,
    pub owner_peer: Option<String>,
    pub idle_hours: f64,
    pub latest_review: Option<String>,
    pub title: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct AuditAgedItem {
    pub id: i64,
    /// `"aged_active"` | `"unlinked_umbrella"`
    pub kind: String,
    pub status: String,
    pub priority: String,
    pub owner_peer: Option<String>,
    pub idle_hours: f64,
    pub title: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct AuditHandoffHint {
    pub id: i64,
    pub status: String,
    pub priority: String,
    pub from_peer: String,
    pub from_reason: String,
    pub to_peer: String,
    pub to_reason: String,
    pub downstream_dependents: usize,
    pub title: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct BoardAuditReport {
    pub generated_at: String,
    pub stale_wip_hours: u64,
    pub aged_item_hours: u64,
    pub counts: BoardAuditCounts,
    pub stalled_bottlenecks: Vec<AuditBottleneckItem>,
    pub in_progress_should_be_review: Vec<AuditPhaseMismatchItem>,
    pub in_progress_should_be_blocked: Vec<AuditPhaseMismatchItem>,
    pub in_progress_stale_landed: Vec<AuditPhaseMismatchItem>,
    pub in_progress_parked: Vec<AuditPhaseMismatchItem>,
    pub contradictory_blocked: Vec<AuditBlockedIssue>,
    pub orphaned_reviews: Vec<AuditOrphanedReview>,
    pub aged_or_unlinked: Vec<AuditAgedItem>,
    pub handoff_candidates: Vec<AuditHandoffHint>,
    pub drift_score: usize,
    pub drift_triggers_poke: bool,
    pub drift_reasons: Vec<String>,
    pub drift_fingerprint: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum BoardAuditPokeTrigger {
    Drift,
    Periodic,
}

#[derive(Debug, Clone, Serialize)]
pub struct BoardAuditPokeResult {
    pub trigger: BoardAuditPokeTrigger,
    pub target_peer: String,
    pub mail_id: i64,
    pub subject: String,
    pub churn_events: usize,
    pub report: BoardAuditReport,
}

struct RawBoardItem {
    id: i64,
    status: String,
    priority: String,
    owner_peer: Option<String>,
    labels: String,
    title: String,
    body: String,
    milestone_id: Option<i64>,
    parent_id: Option<i64>,
    updated_at: String,
}

fn r1(v: f64) -> f64 {
    (v * 10.0).round() / 10.0
}

fn parse_ts(raw: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(raw)
        .ok()
        .map(|d| d.with_timezone(&Utc))
}

fn looks_like_umbrella(title: &str) -> bool {
    let low = title.to_ascii_lowercase();
    low.contains("umbrella") || low.starts_with("epic:") || low.contains("[epic]")
}

fn compute_transitive_dependents(
    root: i64,
    dependents_by_blocker: &HashMap<i64, Vec<i64>>,
) -> usize {
    let mut visited: HashSet<i64> = HashSet::new();
    let mut queue: VecDeque<i64> = VecDeque::new();
    visited.insert(root);
    if let Some(kids) = dependents_by_blocker.get(&root) {
        for &k in kids {
            if visited.insert(k) {
                queue.push_back(k);
            }
        }
    }
    while let Some(cur) = queue.pop_front() {
        if let Some(kids) = dependents_by_blocker.get(&cur) {
            for &k in kids {
                if visited.insert(k) {
                    queue.push_back(k);
                }
            }
        }
    }
    visited.len().saturating_sub(1)
}

pub fn audit_board(ws: &Workspace, conn: &Connection, stale_hours_override: Option<u64>) -> Result<BoardAuditReport> {
    audit_board_at(ws, conn, Utc::now(), stale_hours_override)
}

pub fn audit_board_at(
    ws: &Workspace,
    conn: &Connection,
    now: DateTime<Utc>,
    stale_hours_override: Option<u64>,
) -> Result<BoardAuditReport> {
    let cfg = &ws.config.budget;
    let stale_wip_hours = stale_hours_override
        .unwrap_or(cfg.board_audit_stale_wip_hours)
        .max(1);
    let aged_item_hours = cfg.board_audit_aged_item_hours.max(1);
    let max_wip = cfg.max_concurrent_wip_per_peer.max(1);

    // 1. Open milestones + active milestone
    let mut open_milestones: HashMap<i64, (String, bool)> = HashMap::new();
    {
        let mut stmt = conn.prepare(
            "SELECT id, title, is_active FROM milestones WHERE status = 'open' ORDER BY is_active DESC, id ASC",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?, r.get::<_, i64>(2)? != 0))
        })?;
        for r in rows.flatten() {
            open_milestones.insert(r.0, (r.1, r.2));
        }
    }

    // 2. All non-done, non-cancelled items belonging to open milestones (or unmilestoned)
    let mut items: Vec<RawBoardItem> = Vec::new();
    let mut active_item_ids: HashSet<i64> = HashSet::new();
    let mut open_children_by_parent: HashMap<i64, usize> = HashMap::new();
    {
        let mut stmt = conn.prepare(
            "SELECT i.id, i.status, i.priority, i.owner_peer, i.labels, i.title, i.body,
                    i.milestone_id, i.parent_id, i.updated_at
             FROM items i
             LEFT JOIN milestones m ON m.id = i.milestone_id
             WHERE i.status NOT IN ('done', 'cancelled')
               AND (i.milestone_id IS NULL OR m.status = 'open')
             ORDER BY i.id ASC",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok(RawBoardItem {
                id: r.get(0)?,
                status: r.get(1)?,
                priority: r.get(2)?,
                owner_peer: r.get(3)?,
                labels: r.get(4)?,
                title: r.get(5)?,
                body: r.get(6)?,
                milestone_id: r.get(7)?,
                parent_id: r.get(8)?,
                updated_at: r.get(9)?,
            })
        })?;
        for r in rows.flatten() {
            active_item_ids.insert(r.id);
            if let Some(pid) = r.parent_id {
                *open_children_by_parent.entry(pid).or_insert(0) += 1;
            }
            items.push(r);
        }
    }

    // 3. Dependency graph (`item_deps` + blocker status)
    let mut open_blockers_by_item: HashMap<i64, Vec<i64>> = HashMap::new();
    let mut resolved_blockers_by_item: HashMap<i64, Vec<i64>> = HashMap::new();
    let mut dependents_by_blocker: HashMap<i64, Vec<i64>> = HashMap::new();
    {
        let mut stmt = conn.prepare(
            "SELECT d.blocker_id, d.blocked_id, b.status
             FROM item_deps d
             JOIN items b ON b.id = d.blocker_id",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?, r.get::<_, String>(2)?))
        })?;
        for (blocker_id, blocked_id, blocker_status) in rows.flatten() {
            let resolved = matches!(blocker_status.as_str(), "done" | "cancelled");
            if resolved {
                resolved_blockers_by_item
                    .entry(blocked_id)
                    .or_default()
                    .push(blocker_id);
            } else {
                open_blockers_by_item
                    .entry(blocked_id)
                    .or_default()
                    .push(blocker_id);
                if active_item_ids.contains(&blocked_id) {
                    dependents_by_blocker
                        .entry(blocker_id)
                        .or_default()
                        .push(blocked_id);
                }
            }
        }
    }

    // 4. Live execution (jobs + running subagents) and review/merge pipelines
    let mut live_job_items: HashSet<i64> = HashSet::new();
    {
        let mut stmt = conn.prepare(
            "SELECT DISTINCT item_id FROM jobs WHERE item_id IS NOT NULL AND status IN ('running', 'queued')",
        )?;
        for id in stmt.query_map([], |r| r.get::<_, i64>(0))?.flatten() {
            live_job_items.insert(id);
        }
    }
    let live_subagent_items = running_subagent_item_ids(conn);

    let mut open_reviews_by_item: HashMap<i64, Vec<(i64, String)>> = HashMap::new();
    let mut open_reviews_total = 0usize;
    {
        let mut stmt = conn.prepare(
            "SELECT r.id, COALESCE(r.item_id, rm.item_id) AS linked_item, r.status
             FROM reviews r
             LEFT JOIN merges rm ON rm.id = r.merge_id
             WHERE r.status IN ('pending', 'in_progress')",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok((r.get::<_, i64>(0)?, r.get::<_, Option<i64>>(1)?, r.get::<_, String>(2)?))
        })?;
        for (rid, linked_item, st) in rows.flatten() {
            open_reviews_total += 1;
            if let Some(iid) = linked_item {
                open_reviews_by_item.entry(iid).or_default().push((rid, st));
            }
        }
    }

    let mut open_merges_by_item: HashMap<i64, Vec<(i64, String)>> = HashMap::new();
    let mut pending_merges_total = 0usize;
    {
        let mut stmt = conn.prepare(
            "SELECT id, item_id, status FROM merges WHERE status IN ('pending', 'testing', 'approved')",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok((r.get::<_, i64>(0)?, r.get::<_, Option<i64>>(1)?, r.get::<_, String>(2)?))
        })?;
        for (mid, iid, st) in rows.flatten() {
            pending_merges_total += 1;
            if let Some(iid) = iid {
                open_merges_by_item.entry(iid).or_default().push((mid, st));
            }
        }
    }

    // Preload latest comment & activity timestamps per item to keep audit O(N) fast.
    let mut latest_cmt_by_item: HashMap<i64, (String, String, String)> = HashMap::new();
    {
        let mut stmt = conn.prepare(
            "SELECT c.item_id, c.author, c.body, c.created_at
             FROM item_comments c
             INNER JOIN (
                 SELECT item_id, MAX(id) AS max_id FROM item_comments GROUP BY item_id
             ) latest ON c.id = latest.max_id",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
            ))
        })?;
        for (iid, author, body, ts) in rows.flatten() {
            latest_cmt_by_item.insert(iid, (author, body, ts));
        }
    }
    let mut latest_job_ts_by_item: HashMap<i64, String> = HashMap::new();
    {
        let mut stmt = conn.prepare(
            "SELECT item_id, MAX(COALESCE(finished_at, started_at))
             FROM jobs WHERE item_id IS NOT NULL GROUP BY item_id",
        )?;
        let rows = stmt.query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, Option<String>>(1)?)))?;
        for (iid, ts) in rows.flatten() {
            if let Some(ts) = ts {
                latest_job_ts_by_item.insert(iid, ts);
            }
        }
    }
    let mut latest_rev_by_item: HashMap<i64, (i64, String, String)> = HashMap::new();
    {
        let mut stmt = conn.prepare(
            "SELECT COALESCE(r.item_id, rm.item_id) AS linked_item, r.id, r.status, r.updated_at
             FROM reviews r
             LEFT JOIN merges rm ON rm.id = r.merge_id
             WHERE COALESCE(r.item_id, rm.item_id) IS NOT NULL
             ORDER BY r.id ASC",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
            ))
        })?;
        for (iid, rid, st, ts) in rows.flatten() {
            latest_rev_by_item.insert(iid, (rid, st, ts));
        }
    }
    let mut latest_merge_ts_by_item: HashMap<i64, String> = HashMap::new();
    {
        let mut stmt = conn.prepare(
            "SELECT item_id, MAX(updated_at) FROM merges WHERE item_id IS NOT NULL GROUP BY item_id",
        )?;
        let rows = stmt.query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, Option<String>>(1)?)))?;
        for (iid, ts) in rows.flatten() {
            if let Some(ts) = ts {
                latest_merge_ts_by_item.insert(iid, ts);
            }
        }
    }

    // 5. Walk all active board items and classify drift
    let mut counts = BoardAuditCounts {
        open: 0,
        in_progress_total: 0,
        in_progress_live: 0,
        in_progress_parked: 0,
        review: 0,
        blocked: 0,
        pending_merges: pending_merges_total,
        open_reviews: open_reviews_total,
    };

    let mut stalled_bottlenecks = Vec::new();
    let mut in_progress_should_be_review = Vec::new();
    let mut in_progress_should_be_blocked = Vec::new();
    let mut in_progress_stale_landed = Vec::new();
    let mut in_progress_parked = Vec::new();
    let mut contradictory_blocked = Vec::new();
    let mut orphaned_reviews = Vec::new();
    let mut aged_or_unlinked = Vec::new();

    // Also track candidate items for surplus-capacity handoff hints.
    let mut handoff_pool: Vec<(&RawBoardItem, usize, f64)> = Vec::new();

    for it in &items {
        let has_live_exec =
            live_job_items.contains(&it.id) || live_subagent_items.contains(&it.id);
        let has_open_review = open_reviews_by_item.contains_key(&it.id);
        let has_open_merge = open_merges_by_item.contains_key(&it.id);
        let open_blockers = open_blockers_by_item
            .get(&it.id)
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        let resolved_blockers = resolved_blockers_by_item
            .get(&it.id)
            .map(Vec::as_slice)
            .unwrap_or(&[]);

        match it.status.as_str() {
            "open" => counts.open += 1,
            "in_progress" => {
                counts.in_progress_total += 1;
                if has_live_exec {
                    counts.in_progress_live += 1;
                }
            }
            "review" => counts.review += 1,
            "blocked" => counts.blocked += 1,
            _ => {}
        }

        if item_is_held(&it.labels) {
            continue;
        }

        let mut last_ts = parse_ts(&it.updated_at);
        let bump_ts = |cur: &mut Option<DateTime<Utc>>, cand: Option<&str>| {
            if let Some(dt) = cand.and_then(parse_ts) {
                if cur.map(|c| dt > c).unwrap_or(true) {
                    *cur = Some(dt);
                }
            }
        };
        if let Some((_, _, ref ts)) = latest_cmt_by_item.get(&it.id) {
            bump_ts(&mut last_ts, Some(ts.as_str()));
        }
        if let Some(ts) = latest_job_ts_by_item.get(&it.id) {
            bump_ts(&mut last_ts, Some(ts.as_str()));
        }
        if let Some((_, _, ref ts)) = latest_rev_by_item.get(&it.id) {
            bump_ts(&mut last_ts, Some(ts.as_str()));
        }
        if let Some(ts) = latest_merge_ts_by_item.get(&it.id) {
            bump_ts(&mut last_ts, Some(ts.as_str()));
        }
        let idle_hours = last_ts
            .map(|dt| (now - dt).num_seconds().max(0) as f64 / 3600.0)
            .unwrap_or(0.0);

        let (milestone, is_active_milestone) = it
            .milestone_id
            .and_then(|mid| open_milestones.get(&mid))
            .map(|(t, act)| (Some(t.clone()), *act))
            .unwrap_or((None, false));

        let direct_deps = dependents_by_blocker
            .get(&it.id)
            .map(Vec::len)
            .unwrap_or(0);
        let transitive_deps = if direct_deps > 0 {
            compute_transitive_dependents(it.id, &dependents_by_blocker)
        } else {
            0
        };

        let latest_cmt_snippet = latest_cmt_by_item
            .get(&it.id)
            .map(|(author, body, _)| format!("{author}: {}", compact_snippet(ws, body, 150)))
            .or_else(|| {
                (!it.body.trim().is_empty()).then(|| compact_snippet(ws, &it.body, 140))
            });
        let non_actionable =
            stalled_item_non_actionable_reason(&it.title, latest_cmt_snippet.as_deref());

        // 1. Stalled critical-path bottlenecks (>= 2 open downstream dependents, unblocked itself,
        //    zero live work/reviews/merges, idle >= threshold)
        let bottleneck_thresh = if is_active_milestone && matches!(it.priority.as_str(), "p0" | "p1")
        {
            (stale_wip_hours / 2).max(2) as f64
        } else {
            stale_wip_hours as f64
        };
        if transitive_deps >= 2
            && open_blockers.is_empty()
            && !has_live_exec
            && !has_open_review
            && !has_open_merge
            && !item_is_externally_blocked(&it.labels)
            && idle_hours >= bottleneck_thresh
        {
            stalled_bottlenecks.push(AuditBottleneckItem {
                id: it.id,
                status: it.status.clone(),
                priority: it.priority.clone(),
                owner_peer: it.owner_peer.clone(),
                milestone: milestone.clone(),
                is_active_milestone,
                direct_dependents: direct_deps,
                transitive_dependents: transitive_deps,
                idle_hours: r1(idle_hours),
                title: compact_snippet(ws, &it.title, 88),
            });
        }

        // 2. Miscategorized or parked `in_progress` items
        if it.status == "in_progress" && !has_live_exec {
            if has_open_review || has_open_merge {
                let mut why = Vec::new();
                if let Some(revs) = open_reviews_by_item.get(&it.id) {
                    let s: Vec<String> = revs.iter().map(|(rid, st)| format!("review #{rid} ({st})")).collect();
                    why.push(s.join(", "));
                }
                if let Some(ms) = open_merges_by_item.get(&it.id) {
                    let s: Vec<String> = ms.iter().map(|(mid, st)| format!("merge #{mid} ({st})")).collect();
                    why.push(s.join(", "));
                }
                in_progress_should_be_review.push(AuditPhaseMismatchItem {
                    id: it.id,
                    current_status: it.status.clone(),
                    suggested_status: "review".to_string(),
                    priority: it.priority.clone(),
                    owner_peer: it.owner_peer.clone(),
                    idle_hours: r1(idle_hours),
                    reason: why.join(" + "),
                    title: compact_snippet(ws, &it.title, 84),
                });
            } else if !open_blockers.is_empty() {
                let mut sorted_b = open_blockers.to_vec();
                sorted_b.sort();
                sorted_b.dedup();
                let b_str = sorted_b
                    .iter()
                    .map(|b| format!("#{b}"))
                    .collect::<Vec<_>>()
                    .join(", ");
                in_progress_should_be_blocked.push(AuditPhaseMismatchItem {
                    id: it.id,
                    current_status: it.status.clone(),
                    suggested_status: "blocked".to_string(),
                    priority: it.priority.clone(),
                    owner_peer: it.owner_peer.clone(),
                    idle_hours: r1(idle_hours),
                    reason: format!("open blocker(s): {b_str}"),
                    title: compact_snippet(ws, &it.title, 84),
                });
            } else if non_actionable == Some("landed") {
                in_progress_stale_landed.push(AuditPhaseMismatchItem {
                    id: it.id,
                    current_status: it.status.clone(),
                    suggested_status: "done".to_string(),
                    priority: it.priority.clone(),
                    owner_peer: it.owner_peer.clone(),
                    idle_hours: r1(idle_hours),
                    reason: "latest comment indicates already landed/merged".to_string(),
                    title: compact_snippet(ws, &it.title, 84),
                });
            } else if non_actionable != Some("sealed_duel") && idle_hours >= stale_wip_hours as f64 {
                counts.in_progress_parked += 1;
                in_progress_parked.push(AuditPhaseMismatchItem {
                    id: it.id,
                    current_status: it.status.clone(),
                    suggested_status: "open".to_string(),
                    priority: it.priority.clone(),
                    owner_peer: it.owner_peer.clone(),
                    idle_hours: r1(idle_hours),
                    reason: format!("no running job/subagent/review/merge for {:.1}h", idle_hours),
                    title: compact_snippet(ws, &it.title, 84),
                });
            }
        }

        // 3. Contradictory or unlinked `blocked` items
        if it.status == "blocked"
            && open_blockers.is_empty()
            && !item_is_externally_blocked(&it.labels)
        {
            if !resolved_blockers.is_empty() && idle_hours >= 0.5 {
                let mut res = resolved_blockers.to_vec();
                res.sort();
                res.dedup();
                contradictory_blocked.push(AuditBlockedIssue {
                    id: it.id,
                    kind: "cleared".to_string(),
                    priority: it.priority.clone(),
                    owner_peer: it.owner_peer.clone(),
                    idle_hours: r1(idle_hours),
                    resolved_blockers: res,
                    title: compact_snippet(ws, &it.title, 84),
                });
            } else if resolved_blockers.is_empty() && idle_hours >= 1.0 {
                contradictory_blocked.push(AuditBlockedIssue {
                    id: it.id,
                    kind: "unlinked".to_string(),
                    priority: it.priority.clone(),
                    owner_peer: it.owner_peer.clone(),
                    idle_hours: r1(idle_hours),
                    resolved_blockers: Vec::new(),
                    title: compact_snippet(ws, &it.title, 84),
                });
            }
        }

        // 4. Orphaned `review` items (no open reviews and no open merges for >= 1h)
        if it.status == "review" && !has_open_review && !has_open_merge && idle_hours >= 1.0 {
            let latest_review = latest_rev_by_item
                .get(&it.id)
                .map(|(rid, st, _)| format!("#{rid} {st}"));
            orphaned_reviews.push(AuditOrphanedReview {
                id: it.id,
                priority: it.priority.clone(),
                owner_peer: it.owner_peer.clone(),
                idle_hours: r1(idle_hours),
                latest_review,
                title: compact_snippet(ws, &it.title, 84),
            });
        }

        // 5. Aged active-milestone p0/p1 items & unlinked umbrellas
        let has_children = open_children_by_parent.get(&it.id).copied().unwrap_or(0) > 0;
        if looks_like_umbrella(&it.title)
            && open_blockers.is_empty()
            && resolved_blockers.is_empty()
            && !has_children
        {
            aged_or_unlinked.push(AuditAgedItem {
                id: it.id,
                kind: "unlinked_umbrella".to_string(),
                status: it.status.clone(),
                priority: it.priority.clone(),
                owner_peer: it.owner_peer.clone(),
                idle_hours: r1(idle_hours),
                title: compact_snippet(ws, &it.title, 84),
            });
        } else if is_active_milestone
            && matches!(it.priority.as_str(), "p0" | "p1")
            && it.status != "blocked"
            && !has_live_exec
            && !has_open_review
            && !has_open_merge
            && idle_hours >= aged_item_hours as f64
        {
            aged_or_unlinked.push(AuditAgedItem {
                id: it.id,
                kind: "aged_active".to_string(),
                status: it.status.clone(),
                priority: it.priority.clone(),
                owner_peer: it.owner_peer.clone(),
                idle_hours: r1(idle_hours),
                title: compact_snippet(ws, &it.title, 84),
            });
        }

        // Collect potential handoff items (unblocked, non-pinned, non-executing open/in_progress
        // owned by a peer, high-priority or blocking downstream work).
        if matches!(it.status.as_str(), "open" | "in_progress")
            && it.owner_peer.is_some()
            && open_blockers.is_empty()
            && !has_live_exec
            && !has_open_review
            && !has_open_merge
            && item_pinned_target(&it.labels).is_none()
            && !item_is_externally_blocked(&it.labels)
            && (matches!(it.priority.as_str(), "p0" | "p1") || transitive_deps >= 2)
        {
            handoff_pool.push((it, transitive_deps, idle_hours));
        }
    }

    // 6. Capacity-mismatch handoff hints (using live multi-account pool budgets + subagent counts)
    let mut handoff_candidates = Vec::new();
    if let Ok(budget) = usage::compute_budget_report(ws, conn) {
        let mut sub_counts: HashMap<String, usize> = HashMap::new();
        for peer_id in ws.config.peers.keys() {
            let subs: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM subagents WHERE peer_id = ?1 AND status = 'running'",
                    params![peer_id],
                    |r| r.get(0),
                )
                .unwrap_or(0);
            sub_counts.insert(peer_id.clone(), subs.max(0) as usize);
        }

        let mut constrained_peers: HashMap<String, String> = HashMap::new();
        let mut surplus_targets: Vec<(String, f64, usize, String)> = Vec::new();
        for (peer_id, _) in &ws.config.peers {
            let rec = match tmux::get_peer_record(conn, peer_id) {
                Ok(r) => r,
                Err(_) => continue,
            };
            let pb = budget.peers.iter().find(|p| &p.peer_id == peer_id);
            let rs = pb
                .map(|b| b.routing_status.as_str())
                .unwrap_or("FULL");
            let subs = sub_counts.get(peer_id).copied().unwrap_or(0);
            let excess = pb
                .and_then(|b| b.pacing.as_ref())
                .and_then(|p| p.projected_excess_above_reserve_pct.or(p.pool_pace_delta_pct));

            if rec.schedule_state != "active" {
                constrained_peers.insert(peer_id.clone(), format!("schedule={}", rec.schedule_state));
            } else if rec.breaker_state == "open" {
                constrained_peers.insert(peer_id.clone(), "breaker=OPEN".to_string());
            } else if matches!(rs, "MODERATE" | "CONSERVE" | "EXHAUSTED") {
                constrained_peers.insert(peer_id.clone(), format!("budget={rs}"));
            } else if subs >= max_wip.saturating_sub(1) {
                constrained_peers.insert(peer_id.clone(), format!("subs={subs}/{max_wip}"));
            } else if rs == "FULL" && subs < max_wip && excess.is_some_and(|e| e >= 20.0) {
                let ex = excess.unwrap_or(0.0);
                surplus_targets.push((
                    peer_id.clone(),
                    ex,
                    subs,
                    format!("FULL, excess {ex:+.1}%, subs {subs}/{max_wip}"),
                ));
            }
        }
        surplus_targets.sort_by(|a, b| {
            a.2.cmp(&b.2)
                .then_with(|| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal))
                .then_with(|| a.0.cmp(&b.0))
        });

        if let Some((to_peer, _, _, to_reason)) = surplus_targets.first() {
            handoff_pool.sort_by(|a, b| {
                b.1.cmp(&a.1)
                    .then_with(|| priority_rank(&a.0.priority).cmp(&priority_rank(&b.0.priority)))
                    .then_with(|| b.2.partial_cmp(&a.2).unwrap_or(std::cmp::Ordering::Equal))
                    .then_with(|| a.0.id.cmp(&b.0.id))
            });
            for (it, downstream, _) in handoff_pool {
                let Some(owner) = it.owner_peer.as_deref() else {
                    continue;
                };
                if owner == to_peer.as_str() {
                    continue;
                }
                if let Some(from_reason) = constrained_peers.get(owner) {
                    handoff_candidates.push(AuditHandoffHint {
                        id: it.id,
                        status: it.status.clone(),
                        priority: it.priority.clone(),
                        from_peer: owner.to_string(),
                        from_reason: from_reason.clone(),
                        to_peer: to_peer.clone(),
                        to_reason: to_reason.clone(),
                        downstream_dependents: downstream,
                        title: compact_snippet(ws, &it.title, 80),
                    });
                    if handoff_candidates.len() >= 5 {
                        break;
                    }
                }
            }
        }
    }

    // Deterministic ordering for every bucket
    stalled_bottlenecks.sort_by(|a, b| {
        b.is_active_milestone
            .cmp(&a.is_active_milestone)
            .then_with(|| b.transitive_dependents.cmp(&a.transitive_dependents))
            .then_with(|| priority_rank(&a.priority).cmp(&priority_rank(&b.priority)))
            .then_with(|| b.idle_hours.partial_cmp(&a.idle_hours).unwrap_or(std::cmp::Ordering::Equal))
            .then_with(|| a.id.cmp(&b.id))
    });
    let sort_mismatch = |v: &mut Vec<AuditPhaseMismatchItem>| {
        v.sort_by(|a, b| {
            priority_rank(&a.priority)
                .cmp(&priority_rank(&b.priority))
                .then_with(|| b.idle_hours.partial_cmp(&a.idle_hours).unwrap_or(std::cmp::Ordering::Equal))
                .then_with(|| a.id.cmp(&b.id))
        });
    };
    sort_mismatch(&mut in_progress_should_be_review);
    sort_mismatch(&mut in_progress_should_be_blocked);
    sort_mismatch(&mut in_progress_stale_landed);
    sort_mismatch(&mut in_progress_parked);
    contradictory_blocked.sort_by(|a, b| {
        let a_clr = a.kind == "cleared";
        let b_clr = b.kind == "cleared";
        b_clr
            .cmp(&a_clr)
            .then_with(|| priority_rank(&a.priority).cmp(&priority_rank(&b.priority)))
            .then_with(|| b.idle_hours.partial_cmp(&a.idle_hours).unwrap_or(std::cmp::Ordering::Equal))
            .then_with(|| a.id.cmp(&b.id))
    });
    orphaned_reviews.sort_by(|a, b| {
        priority_rank(&a.priority)
            .cmp(&priority_rank(&b.priority))
            .then_with(|| b.idle_hours.partial_cmp(&a.idle_hours).unwrap_or(std::cmp::Ordering::Equal))
            .then_with(|| a.id.cmp(&b.id))
    });
    aged_or_unlinked.sort_by(|a, b| {
        priority_rank(&a.priority)
            .cmp(&priority_rank(&b.priority))
            .then_with(|| b.idle_hours.partial_cmp(&a.idle_hours).unwrap_or(std::cmp::Ordering::Equal))
            .then_with(|| a.id.cmp(&b.id))
    });

    // Evaluate data-driven drift trigger & stable fingerprint.
    // Only bottlenecks in the active milestone (or unmilestoned p0/p1 items, or all bottlenecks
    // if no active milestone exists) trigger urgent data-driven drift pokes; future/deferred
    // milestone bottlenecks stay visible in `peerswarm audit` and periodic 6h sweeps without
    // re-poking master every 2 hours.
    let has_any_active_milestone = open_milestones.values().any(|(_, act)| *act);
    let is_actionable_bottleneck = |b: &AuditBottleneckItem| -> bool {
        if !has_any_active_milestone {
            return true;
        }
        b.is_active_milestone
            || (b.milestone.is_none() && matches!(b.priority.as_str(), "p0" | "p1"))
    };
    let actionable_bottleneck_ids: BTreeSet<i64> = stalled_bottlenecks
        .iter()
        .filter(|b| is_actionable_bottleneck(b))
        .map(|b| b.id)
        .collect();

    let cleared_blocked_cnt = contradictory_blocked
        .iter()
        .filter(|b| b.kind == "cleared")
        .count();
    let unlinked_blocked_stale_cnt = contradictory_blocked
        .iter()
        .filter(|b| b.kind == "unlinked" && b.idle_hours >= 2.0)
        .count();
    let phase_contradictions = in_progress_should_be_review.len()
        + in_progress_should_be_blocked.len()
        + in_progress_stale_landed.len()
        + cleared_blocked_cnt
        + orphaned_reviews.len();

    let mut drift_reasons = Vec::new();
    if !actionable_bottleneck_ids.is_empty() {
        drift_reasons.push(format!(
            "{} stalled critical-path bottleneck(s)",
            actionable_bottleneck_ids.len()
        ));
    }
    if phase_contradictions >= 2 {
        drift_reasons.push(format!(
            "{} phase/blocker contradiction(s)",
            phase_contradictions
        ));
    } else if cleared_blocked_cnt >= 1 {
        drift_reasons.push(format!("{} cleared blocked item(s)", cleared_blocked_cnt));
    }
    if unlinked_blocked_stale_cnt >= 3 {
        drift_reasons.push(format!(
            "{} blocked item(s) with no linked deps",
            unlinked_blocked_stale_cnt
        ));
    }
    if in_progress_parked.len() >= 5
        || (in_progress_parked.len() >= 3 && in_progress_parked.len() > counts.in_progress_live + 2)
    {
        drift_reasons.push(format!(
            "{} parked in_progress item(s) (vs {} live)",
            in_progress_parked.len(),
            counts.in_progress_live
        ));
    }

    let drift_score = actionable_bottleneck_ids.len()
        + phase_contradictions
        + in_progress_parked.len()
        + unlinked_blocked_stale_cnt;
    let drift_triggers_poke = !drift_reasons.is_empty();

    let mut fp_parts: Vec<String> = Vec::new();
    let push_ids = |parts: &mut Vec<String>, tag: &str, ids: BTreeSet<i64>| {
        if !ids.is_empty() {
            let list: Vec<String> = ids.into_iter().map(|id| id.to_string()).collect();
            parts.push(format!("{tag}:{}", list.join(",")));
        }
    };
    push_ids(&mut fp_parts, "bn", actionable_bottleneck_ids);
    push_ids(&mut fp_parts, "rev", in_progress_should_be_review.iter().map(|x| x.id).collect());
    push_ids(&mut fp_parts, "blk", in_progress_should_be_blocked.iter().map(|x| x.id).collect());
    push_ids(&mut fp_parts, "lnd", in_progress_stale_landed.iter().map(|x| x.id).collect());
    push_ids(&mut fp_parts, "prk", in_progress_parked.iter().map(|x| x.id).collect());
    push_ids(
        &mut fp_parts,
        "cbl",
        contradictory_blocked
            .iter()
            .filter(|x| x.kind == "cleared" || x.idle_hours >= 2.0)
            .map(|x| x.id)
            .collect(),
    );
    push_ids(&mut fp_parts, "orv", orphaned_reviews.iter().map(|x| x.id).collect());
    let drift_fingerprint = fp_parts.join("|");

    Ok(BoardAuditReport {
        generated_at: now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        stale_wip_hours,
        aged_item_hours,
        counts,
        stalled_bottlenecks,
        in_progress_should_be_review,
        in_progress_should_be_blocked,
        in_progress_stale_landed,
        in_progress_parked,
        contradictory_blocked,
        orphaned_reviews,
        aged_or_unlinked,
        handoff_candidates,
        drift_score,
        drift_triggers_poke,
        drift_reasons,
        drift_fingerprint,
    })
}

pub fn format_board_audit_text(rep: &BoardAuditReport) -> String {
    let mut out = String::new();
    let c = &rep.counts;
    out.push_str(&format!(
        "Board snapshot: open={} | in_progress={} ({} live, {} parked >={}h) | review={} | blocked={} | merges={} | open_reviews={}\n",
        c.open,
        c.in_progress_total,
        c.in_progress_live,
        c.in_progress_parked,
        rep.stale_wip_hours,
        c.review,
        c.blocked,
        c.pending_merges,
        c.open_reviews
    ));

    if !rep.stalled_bottlenecks.is_empty() {
        out.push_str(&format!(
            "\n### Stalled Critical-Path Bottlenecks ({})\n",
            rep.stalled_bottlenecks.len()
        ));
        for b in rep.stalled_bottlenecks.iter().take(8) {
            let owner = b.owner_peer.as_deref().unwrap_or("unassigned");
            let ms = b
                .milestone
                .as_deref()
                .map(|m| {
                    if b.is_active_milestone {
                        format!("|ms:{m}*")
                    } else {
                        format!("|ms:{m} deferred")
                    }
                })
                .unwrap_or_default();
            out.push_str(&format!(
                "- #{} [{}|{}{}|owner={}] blocks {} item(s) ({} direct), idle {:.1}h: {}\n",
                b.id, b.status, b.priority, ms, owner, b.transitive_dependents, b.direct_dependents, b.idle_hours, b.title
            ));
        }
    }

    let phase_mismatch_total = rep.in_progress_should_be_review.len()
        + rep.in_progress_should_be_blocked.len()
        + rep.in_progress_stale_landed.len();
    if phase_mismatch_total > 0 {
        out.push_str(&format!(
            "\n### Miscategorized `in_progress` Items ({phase_mismatch_total})\n"
        ));
        for x in rep.in_progress_should_be_review.iter().take(6) {
            out.push_str(&format!(
                "- #{} -> `review` [{}|owner={}]: {} ({})\n",
                x.id,
                x.priority,
                x.owner_peer.as_deref().unwrap_or("unassigned"),
                x.reason,
                x.title
            ));
        }
        for x in rep.in_progress_should_be_blocked.iter().take(6) {
            out.push_str(&format!(
                "- #{} -> `blocked` [{}|owner={}]: {} ({})\n",
                x.id,
                x.priority,
                x.owner_peer.as_deref().unwrap_or("unassigned"),
                x.reason,
                x.title
            ));
        }
        for x in rep.in_progress_stale_landed.iter().take(6) {
            out.push_str(&format!(
                "- #{} -> `done`? [{}|owner={}]: {} ({})\n",
                x.id,
                x.priority,
                x.owner_peer.as_deref().unwrap_or("unassigned"),
                x.reason,
                x.title
            ));
        }
    }

    if !rep.in_progress_parked.is_empty() {
        out.push_str(&format!(
            "\n### Parked `in_progress` (>={}h idle, 0 live jobs/subagents: {})\n",
            rep.stale_wip_hours,
            rep.in_progress_parked.len()
        ));
        for x in rep.in_progress_parked.iter().take(10) {
            out.push_str(&format!(
                "- #{} -> `open`? [{}|owner={}|idle {:.1}h]: {}\n",
                x.id,
                x.priority,
                x.owner_peer.as_deref().unwrap_or("unassigned"),
                x.idle_hours,
                x.title
            ));
        }
        if rep.in_progress_parked.len() > 10 {
            out.push_str(&format!(
                "  _(+{} more parked — run `peerswarm audit`)_\n",
                rep.in_progress_parked.len() - 10
            ));
        }
    }

    if !rep.contradictory_blocked.is_empty() {
        out.push_str(&format!(
            "\n### Contradictory / Unlinked `blocked` Items ({})\n",
            rep.contradictory_blocked.len()
        ));
        for b in rep.contradictory_blocked.iter().take(8) {
            let detail = if b.kind == "cleared" {
                let ids: Vec<String> = b.resolved_blockers.iter().map(|x| format!("#{x}")).collect();
                format!("all SQL blockers resolved ({})", ids.join(", "))
            } else {
                "0 `item_deps` linked (link blocker or add `external` label)".to_string()
            };
            out.push_str(&format!(
                "- #{} [{}|{}|owner={}|idle {:.1}h]: {} — {}\n",
                b.id,
                b.kind,
                b.priority,
                b.owner_peer.as_deref().unwrap_or("unassigned"),
                b.idle_hours,
                detail,
                b.title
            ));
        }
    }

    if !rep.orphaned_reviews.is_empty() {
        out.push_str(&format!(
            "\n### Orphaned `review` Items (0 open reviews/merges: {})\n",
            rep.orphaned_reviews.len()
        ));
        for o in rep.orphaned_reviews.iter().take(6) {
            let rev = o.latest_review.as_deref().unwrap_or("no review record");
            out.push_str(&format!(
                "- #{} [{}|owner={}|idle {:.1}h|last={}]: {}\n",
                o.id,
                o.priority,
                o.owner_peer.as_deref().unwrap_or("unassigned"),
                o.idle_hours,
                rev,
                o.title
            ));
        }
    }

    if !rep.handoff_candidates.is_empty() {
        out.push_str(&format!(
            "\n### Surplus-Capacity Handoff Candidates ({})\n",
            rep.handoff_candidates.len()
        ));
        for h in &rep.handoff_candidates {
            let dep = if h.downstream_dependents > 0 {
                format!(", blocks {}", h.downstream_dependents)
            } else {
                String::new()
            };
            out.push_str(&format!(
                "- #{} [{}|{}{dep}] `{}` ({}) -> `{}` ({}): {}\n",
                h.id, h.status, h.priority, h.from_peer, h.from_reason, h.to_peer, h.to_reason, h.title
            ));
        }
    }

    if !rep.aged_or_unlinked.is_empty() {
        out.push_str(&format!(
            "\n### Aged Active-Milestone / Unlinked Umbrellas ({})\n",
            rep.aged_or_unlinked.len()
        ));
        for a in rep.aged_or_unlinked.iter().take(6) {
            out.push_str(&format!(
                "- #{} [{}|{}|{}|owner={}|idle {:.1}h]: {}\n",
                a.id,
                a.kind,
                a.status,
                a.priority,
                a.owner_peer.as_deref().unwrap_or("unassigned"),
                a.idle_hours,
                a.title
            ));
        }
    }

    if rep.drift_score == 0 && rep.aged_or_unlinked.is_empty() && rep.handoff_candidates.is_empty() {
        out.push_str("\nBoard hygiene is clean — no drift detected.\n");
    }
    out
}

const META_LAST_DRIFT_AT: &str = "board_audit.last_drift_poke_at";
const META_LAST_DRIFT_FP: &str = "board_audit.last_drift_fingerprint";
const META_LAST_PERIODIC_AT: &str = "board_audit.last_periodic_at";

fn has_unread_board_audit_mail(conn: &Connection, peer_id: &str) -> bool {
    conn.query_row(
        "SELECT COUNT(*) FROM messages
         WHERE to_peer = ?1
           AND acked_at IS NULL
           AND from_peer IN ('system', 'operator') -- 'operator': audits sent before #700, still unread after an upgrade
           AND (subject LIKE 'Board drift audit:%' OR subject LIKE 'Periodic PM audit:%')",
        params![peer_id],
        |r| r.get::<_, i64>(0),
    )
    .unwrap_or(0)
        > 0
}

fn count_board_churn_since(conn: &Connection, since_iso: &str) -> usize {
    let item_updates: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM items WHERE updated_at > ?1",
            params![since_iso],
            |r| r.get(0),
        )
        .unwrap_or(0);
    let merge_updates: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM merges WHERE updated_at > ?1",
            params![since_iso],
            |r| r.get(0),
        )
        .unwrap_or(0);
    (item_updates.max(0) + merge_updates.max(0)) as usize
}

/// Evaluate hybrid (data-driven fast + activity-gated periodic) board audit pokes.
/// Called from `peerswarm serve`'s 60s housekeeping loop at zero LLM cost when clean/quiet.
pub fn evaluate_board_audit_poke(
    ws: &Workspace,
    conn: &Connection,
) -> Result<Option<BoardAuditPokeResult>> {
    evaluate_board_audit_poke_at(ws, conn, Utc::now())
}

pub fn evaluate_board_audit_poke_at(
    ws: &Workspace,
    conn: &Connection,
    now: DateTime<Utc>,
) -> Result<Option<BoardAuditPokeResult>> {
    let cfg = &ws.config.budget;
    if !cfg.board_audit_enabled
        || (cfg.board_audit_drift_cooldown_mins == 0 && cfg.board_audit_periodic_hours == 0)
    {
        return Ok(None);
    }

    let now_s = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    // Seed periodic baseline on first run so deploying/restarting `serve` never fires an
    // unprompted periodic sweep on minute 0 (while real data-driven drift still fires immediately).
    let last_periodic_s = match get_meta(conn, META_LAST_PERIODIC_AT) {
        Some(s) => s,
        None => {
            set_meta(conn, META_LAST_PERIODIC_AT, &now_s)?;
            now_s.clone()
        }
    };

    let report = audit_board_at(ws, conn, now, None)?;

    // Decide whether a data-driven drift poke or activity-gated periodic sweep is due.
    let drift_due = if cfg.board_audit_drift_cooldown_mins > 0 && report.drift_triggers_poke {
        let cd_ok = get_meta(conn, META_LAST_DRIFT_AT)
            .as_deref()
            .and_then(parse_ts)
            .map(|dt| (now - dt).num_minutes() >= cfg.board_audit_drift_cooldown_mins as i64)
            .unwrap_or(true);
        let prev_fp = get_meta(conn, META_LAST_DRIFT_FP).unwrap_or_default();
        cd_ok && !report.drift_fingerprint.is_empty() && report.drift_fingerprint != prev_fp
    } else {
        false
    };

    let churn_events = count_board_churn_since(conn, &last_periodic_s);
    let periodic_due = if !drift_due && cfg.board_audit_periodic_hours > 0 {
        let elapsed_ok = parse_ts(&last_periodic_s)
            .map(|dt| (now - dt).num_seconds() >= (cfg.board_audit_periodic_hours as i64) * 3600)
            .unwrap_or(false);
        elapsed_ok && churn_events >= cfg.board_audit_min_churn_events
    } else {
        false
    };

    let trigger = if drift_due {
        BoardAuditPokeTrigger::Drift
    } else if periodic_due {
        BoardAuditPokeTrigger::Periodic
    } else {
        return Ok(None);
    };

    // Route to official master by default; if master is EXHAUSTED/CONSERVE/ineligible,
    // offload routine hygiene to the healthy duty steward.
    let official_master = ws.config.project.master.clone();
    let mut target_peer = official_master.clone();
    let mut offloaded_note: Option<String> = None;
    let master_rec = tmux::get_peer_record(conn, &official_master).ok();
    let master_unavailable = master_rec.as_ref().is_some_and(|r| {
        r.schedule_state != "active"
            || r.breaker_state == "open"
            || matches!(r.status.as_str(), "dead" | "quota_exhausted")
    });
    let master_conserved = usage::compute_budget_report(ws, conn)
        .ok()
        .and_then(|b| b.peers.into_iter().find(|p| p.peer_id == official_master))
        .is_some_and(|p| matches!(p.routing_status.as_str(), "CONSERVE" | "EXHAUSTED"));

    if master_unavailable || master_conserved {
        if let Ok(steward) = select_duty_steward(ws, conn, &[]) {
            if steward.peer_id != official_master && !steward.steward_is_donor {
                target_peer = steward.peer_id.clone();
                offloaded_note = Some(format!(
                    "Routed to duty steward `{}` because official master `{}` is currently {} — handle mechanical phase/dep cleanup and leave binding scope/closing rulings for `{}`.\n\n",
                    target_peer, official_master, steward.master_routing_status, official_master
                ));
            }
        }
    }

    if has_unread_board_audit_mail(conn, &target_peer) {
        return Ok(None);
    }

    let subject = match trigger {
        BoardAuditPokeTrigger::Drift => format!(
            "Board drift audit: {}",
            report.drift_reasons.join(", ")
        ),
        BoardAuditPokeTrigger::Periodic => format!(
            "Periodic PM audit ({}h sweep, {} updates): {} drift item(s), {} handoff hint(s)",
            cfg.board_audit_periodic_hours,
            churn_events,
            report.drift_score,
            report.handoff_candidates.len()
        ),
    };

    let mut body = String::new();
    if let Some(note) = offloaded_note {
        body.push_str(&note);
    }
    match trigger {
        BoardAuditPokeTrigger::Drift => {
            body.push_str(&format!(
                "Zero-token SQLite board audit detected drift: **{}**.\n\n",
                report.drift_reasons.join("; ")
            ));
        }
        BoardAuditPokeTrigger::Periodic => {
            body.push_str(&format!(
                "Activity-gated {}h PM sweep ({} item/merge updates since last sweep). Review the deterministic snapshot below, plus a quick semantic check for missing dependency edges, obsolete tickets, milestone priorities, and surplus-capacity handoffs.\n\n",
                cfg.board_audit_periodic_hours, churn_events
            ));
        }
    }
    body.push_str(&format_board_audit_text(&report));
    body.push_str("\n### Suggested quick actions (1 short turn)\n");
    body.push_str("1. **Unblock/kick stalled bottlenecks** first (`peerswarm item update` / reassign or nudge owner).\n");
    body.push_str("2. **Fix phase contradictions**: move items with open merges/reviews to `review`, open blockers to `blocked`, landed items to `done`, and truly parked `in_progress` items back to `open` (keeping owners/branches/comments intact).\n");
    body.push_str("3. **Audit dependency links & surplus handoffs**: link any missing `item dep add` edges (or tag external holds with `external`) and rebalance unpinned high-priority items onto surplus peers (`peerswarm audit` anytime).\n");

    let sent = mail::send_mail(
        ws,
        conn,
        SendMailInput {
            from_peer: crate::mail::SYSTEM_SENDER,
            to_target: &target_peer,
            kind: "request",
            priority: if report
                .drift_reasons
                .iter()
                .any(|r| r.contains("bottleneck"))
            {
                "high"
            } else {
                "normal"
            },
            subject: &subject,
            body: &body,
            item_id: None,
            tier_hint: None,
            thread_id: None,
            artifact_path: None,
            allow_nudge: true,
        },
    )?;

    let mail_id = sent.messages.first().map(|m| m.id).unwrap_or(0);

    match trigger {
        BoardAuditPokeTrigger::Drift => {
            set_meta(conn, META_LAST_DRIFT_AT, &now_s)?;
            set_meta(conn, META_LAST_DRIFT_FP, &report.drift_fingerprint)?;
        }
        BoardAuditPokeTrigger::Periodic => {
            set_meta(conn, META_LAST_PERIODIC_AT, &now_s)?;
            // Also refresh drift fingerprint so a periodic sweep covering current drift doesn't
            // immediately get echoed by a drift poke minutes later.
            if !report.drift_fingerprint.is_empty() {
                set_meta(conn, META_LAST_DRIFT_AT, &now_s)?;
                set_meta(conn, META_LAST_DRIFT_FP, &report.drift_fingerprint)?;
            }
        }
    }

    let _ = log_event(
        conn,
        "schedule.board_audit_poke",
        "operator",
        &format!("{subject} -> {target_peer}"),
        Some(&serde_json::json!({
            "trigger": trigger,
            "target_peer": target_peer,
            "mail_id": mail_id,
            "drift_score": report.drift_score,
            "churn_events": churn_events,
            "fingerprint": report.drift_fingerprint,
        })),
    );
    append_swarm_log(
        ws,
        "INFO",
        "board-audit",
        &format!("{subject} -> {target_peer} (mail #{mail_id})"),
    );

    Ok(Some(BoardAuditPokeResult {
        trigger,
        target_peer,
        mail_id,
        subject,
        churn_events,
        report,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schedule::{extract_hash_item_ids, handle_item_completion_followups};
    use chrono::Duration as ChronoDuration;

    fn test_ws_and_db() -> (tempfile::TempDir, Workspace, Connection) {
        crate::tmux::enable_process_test_tmux_isolation();
        let dir = tempfile::tempdir().unwrap();
        let cfg = r#"
[project]
name = "audit-test"
master = "agy"

[budget]
max_concurrent_wip_per_peer = 6
board_audit_enabled = true
board_audit_stale_wip_hours = 4
board_audit_drift_cooldown_mins = 120
board_audit_periodic_hours = 6
board_audit_min_churn_events = 3
board_audit_aged_item_hours = 48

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
model = "gpt-6.2-sol"
"#;
        std::fs::write(dir.path().join("peerswarm.toml"), cfg).unwrap();
        let ws = Workspace::discover(Some(dir.path())).unwrap();
        crate::state::init_workspace(&ws, true).unwrap();
        let conn = crate::db::open_db(&ws.db_path).unwrap();
        conn.execute(
            "UPDATE peers SET desired_state='running', schedule_state='active', status='idle', breaker_state='closed'",
            [],
        )
        .unwrap();
        (dir, ws, conn)
    }

    #[test]
    fn hash_item_id_extractor_respects_word_boundaries() {
        assert_eq!(extract_hash_item_ids("#585 Hosts cleanup (#58)"), vec![585, 58]);
        assert_eq!(
            extract_hash_item_ids("foo#585 bar #58a #12345678 #0 mybrief-590 brief-590a rht128 w55 sm120"),
            Vec::<i64>::new()
        );
        assert_eq!(extract_hash_item_ids("Working on #591, #592."), vec![591, 592]);
        assert_eq!(
            extract_hash_item_ids(
                "Your brief is /tmp/claude-fanout/brief-590.md and brief-573-pr4.md; Task: item 593 / Item-596"
            ),
            vec![590, 573, 593, 596]
        );
    }

    #[test]
    fn audit_detects_all_six_drift_classes_and_respects_running_subagents() {
        let (_dir, ws, conn) = test_ws_and_db();
        let now = Utc::now();
        let iso = |dt: DateTime<Utc>| dt.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let t_now = iso(now);
        let t_6h = iso(now - ChronoDuration::hours(6));
        let t_60h = iso(now - ChronoDuration::hours(60));
        let reset_far = iso(now + ChronoDuration::hours(120));

        // Active milestone
        conn.execute(
            "INSERT INTO milestones (id, title, status, is_active, created_at, updated_at) VALUES (1, 'v9', 'open', 1, ?1, ?1)",
            params![t_60h],
        )
        .unwrap();

        // Quotas: agy MODERATE (3% left -> CONSERVE), claude FULL surplus (95%), codex FULL (60%)
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct=3.0, weekly_resets_at=?1, last_checked_at=?2 WHERE peer_id='agy'",
            params![reset_far, t_now],
        )
        .unwrap();
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct=95.0, weekly_resets_at=?1, last_checked_at=?2 WHERE peer_id='claude'",
            params![reset_far, t_now],
        )
        .unwrap();
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct=60.0, weekly_resets_at=?1, last_checked_at=?2 WHERE peer_id='codex'",
            params![reset_far, t_now],
        )
        .unwrap();

        // #10: Live in_progress item with ONLY a running subagent referencing `#10` (no durable job)
        //      -> MUST count as live and NOT parked!
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, milestone_id, labels, created_at, updated_at)
             VALUES (10, 'Active pure-LLM kernel work', 'perf', 'in_progress', 'p1', 'standard', 'claude', 1, '', ?1, ?1)",
            params![t_6h],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO subagents (id, peer_id, parent_session_id, name, role, model, brief, worktree_path, status, started_at, last_seen_at)
             VALUES ('claude:s10', 'claude', 'main', '#10 kernel worker', 'worker', 'opus', 'Working on #10', '', 'running', ?1, ?1)",
            params![t_now],
        )
        .unwrap();

        // #20: Stalled critical-path bottleneck (blocks #21 and #22 -> #23 = 3 transitive deps!)
        //      owned by constrained `agy` -> also a handoff candidate to surplus `claude`!
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, milestone_id, labels, created_at, updated_at)
             VALUES (20, 'Ling L7c root bottleneck', 'feature', 'open', 'p1', 'standard', 'agy', 1, '', ?1, ?1)",
            params![t_6h],
        )
        .unwrap();
        for (id, st) in [(21, "blocked"), (22, "blocked"), (23, "blocked")] {
            conn.execute(
                "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, milestone_id, labels, created_at, updated_at)
                 VALUES (?1, 'Downstream ticket', 'task', ?2, 'p2', 'standard', 'codex', 1, '', ?3, ?3)",
                params![id, st, t_6h],
            )
            .unwrap();
        }
        conn.execute("INSERT INTO item_deps (blocker_id, blocked_id) VALUES (20, 21), (20, 22), (22, 23)", []).unwrap();

        // #30: in_progress with an open approved merge -> should_be_review!
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, milestone_id, labels, created_at, updated_at)
             VALUES (30, 'Approved waiting for batch', 'feature', 'in_progress', 'p1', 'standard', 'claude', 1, '', ?1, ?1)",
            params![t_6h],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO merges (id, item_id, branch, head_sha, submitted_by, status, summary, created_at, updated_at)
             VALUES (300, 30, 'work/claude/m30', 'abc123', 'claude', 'approved', 'ready', ?1, ?1)",
            params![t_6h],
        )
        .unwrap();

        // #31: in_progress with an open blocker (#20) -> should_be_blocked!
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, milestone_id, labels, created_at, updated_at)
             VALUES (31, 'Blocked but marked in_progress', 'feature', 'in_progress', 'p2', 'standard', 'codex', 1, '', ?1, ?1)",
            params![t_6h],
        )
        .unwrap();
        conn.execute("INSERT INTO item_deps (blocker_id, blocked_id) VALUES (20, 31)", []).unwrap();

        // #32: in_progress with latest comment saying landed -> stale_landed!
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, milestone_id, labels, created_at, updated_at)
             VALUES (32, 'Old landed fix', 'bug', 'in_progress', 'p2', 'standard', 'claude', 1, '', ?1, ?1)",
            params![t_6h],
        )
        .unwrap();
        crate::pm::add_comment(&conn, 32, "agy", "Landed on dev in PR #3150; ready to close.").unwrap();

        // #33: Truly parked in_progress (6h idle, 0 live work) -> in_progress_parked!
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, milestone_id, labels, created_at, updated_at)
             VALUES (33, 'Parked experiment', 'research', 'in_progress', 'p2', 'standard', 'codex', 1, '', ?1, ?1)",
            params![t_6h],
        )
        .unwrap();

        // #40 (done) blocks #41 (still marked blocked -> cleared!), #42 (blocked with 0 deps -> unlinked!),
        // #43 (blocked with 0 deps + label `external` -> MUST NOT be flagged!)
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, milestone_id, labels, created_at, updated_at)
             VALUES (40, 'Done dep', 'task', 'done', 'p1', 'standard', 'agy', 1, '', ?1, ?1)",
            params![t_6h],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, milestone_id, labels, created_at, updated_at)
             VALUES (41, 'Cleared blocked ticket', 'task', 'blocked', 'p1', 'standard', 'codex', 1, '', ?1, ?1)",
            params![t_6h],
        )
        .unwrap();
        conn.execute("INSERT INTO item_deps (blocker_id, blocked_id) VALUES (40, 41)", []).unwrap();
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, milestone_id, labels, created_at, updated_at)
             VALUES (42, 'Unlinked blocked ticket', 'task', 'blocked', 'p2', 'standard', 'codex', 1, '', ?1, ?1)",
            params![t_6h],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, milestone_id, labels, created_at, updated_at)
             VALUES (43, 'Upstream API external wait', 'task', 'blocked', 'p2', 'standard', 'codex', 1, 'external', ?1, ?1)",
            params![t_6h],
        )
        .unwrap();

        // #50: Orphaned review item (status=review, 0 open reviews/merges, 6h idle)
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, milestone_id, labels, created_at, updated_at)
             VALUES (50, 'Orphaned review ticket', 'feature', 'review', 'p1', 'standard', 'claude', 1, '', ?1, ?1)",
            params![t_6h],
        )
        .unwrap();

        // #60: Aged active-milestone p1 open item (60h idle) + #61 unlinked umbrella
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, milestone_id, labels, created_at, updated_at)
             VALUES (60, 'Aged v9 p1 item', 'perf', 'open', 'p1', 'standard', 'codex', 1, '', ?1, ?1)",
            params![t_60h],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, milestone_id, labels, created_at, updated_at)
             VALUES (61, 'Umbrella: Orphaned epic tracking', 'task', 'open', 'p2', 'standard', 'agy', 1, '', ?1, ?1)",
            params![t_6h],
        )
        .unwrap();

        let rep = audit_board_at(&ws, &conn, now, None).unwrap();
        assert_eq!(rep.counts.in_progress_live, 1, "running subagent on #10 must count as live");
        assert!(!rep.in_progress_parked.iter().any(|x| x.id == 10), "#10 with running subagent must NOT be parked");
        assert_eq!(rep.stalled_bottlenecks.iter().map(|x| x.id).collect::<Vec<_>>(), vec![20]);
        assert_eq!(rep.stalled_bottlenecks[0].transitive_dependents, 4); // 21, 22, 23, 31
        assert_eq!(rep.in_progress_should_be_review.iter().map(|x| x.id).collect::<Vec<_>>(), vec![30]);
        assert_eq!(rep.in_progress_should_be_blocked.iter().map(|x| x.id).collect::<Vec<_>>(), vec![31]);
        assert_eq!(rep.in_progress_stale_landed.iter().map(|x| x.id).collect::<Vec<_>>(), vec![32]);
        assert_eq!(rep.in_progress_parked.iter().map(|x| x.id).collect::<Vec<_>>(), vec![33]);
        assert_eq!(
            rep.contradictory_blocked.iter().map(|x| (x.id, x.kind.as_str())).collect::<Vec<_>>(),
            vec![(41, "cleared"), (42, "unlinked")],
            "external-labeled #43 must be skipped"
        );
        assert_eq!(rep.orphaned_reviews.iter().map(|x| x.id).collect::<Vec<_>>(), vec![50]);
        assert!(rep.aged_or_unlinked.iter().any(|x| x.id == 60 && x.kind == "aged_active"));
        assert!(rep.aged_or_unlinked.iter().any(|x| x.id == 61 && x.kind == "unlinked_umbrella"));
        assert!(
            rep.handoff_candidates.iter().any(|h| h.id == 20 && h.from_peer == "agy" && h.to_peer == "claude"),
            "constrained agy bottleneck #20 must recommend handoff to surplus claude: {:?}",
            rep.handoff_candidates
        );
        assert!(rep.drift_triggers_poke);
    }

    /// #700 review 2521: audits sent before #700 are stored from 'operator'. One still unread after the upgrade must
    /// hold back the next audit to that peer, as one from 'system' does; mail from anyone else with the same subject
    /// does not.
    #[test]
    fn unread_audit_sent_before_700_still_holds_back_the_next_one() {
        let (_dir, ws, conn) = test_ws_and_db();
        let t0 = Utc::now();
        let iso = |dt: DateTime<Utc>| dt.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let reset_far = iso(t0 + ChronoDuration::hours(120));
        for p in ["agy", "claude", "codex"] {
            conn.execute(
                "UPDATE accounts SET weekly_remaining_pct=80.0, weekly_resets_at=?1, last_checked_at=?2 WHERE peer_id=?3",
                params![reset_far, iso(t0), p],
            )
            .unwrap();
        }
        assert!(evaluate_board_audit_poke_at(&ws, &conn, t0).unwrap().is_none());
        let t_active = t0 + ChronoDuration::hours(8);
        for i in 1..=3 {
            conn.execute(
                "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
                 VALUES (?1, 'Clean open work', 'task', 'open', 'p2', 'standard', 'codex', '', ?2, ?2)",
                params![500 + i, iso(t_active - ChronoDuration::minutes(10))],
            )
            .unwrap();
        }
        let old_audit = |from: &str| -> i64 {
            conn.execute(
                "INSERT INTO messages (thread_id, from_peer, to_peer, kind, priority, subject, body, created_at)
                 VALUES ('thr-old', ?1, 'agy', 'request', 'normal', 'Periodic PM audit: earlier sweep', 'b', ?2)",
                params![from, iso(t0)],
            )
            .unwrap();
            conn.last_insert_rowid()
        };
        let ack = |id: i64| {
            conn.execute("UPDATE messages SET acked_at = ?1 WHERE id = ?2", params![iso(t_active), id]).unwrap();
        };

        let legacy = old_audit("operator");
        assert!(
            evaluate_board_audit_poke_at(&ws, &conn, t_active).unwrap().is_none(),
            "an unread audit sent before #700 (from operator) holds back the next one"
        );
        ack(legacy);
        let current = old_audit("system");
        assert!(evaluate_board_audit_poke_at(&ws, &conn, t_active).unwrap().is_none(), "so does one from system");
        ack(current);
        old_audit("codex");
        let per = evaluate_board_audit_poke_at(&ws, &conn, t_active)
            .unwrap()
            .expect("with no unread audit left (a peer's mail is not one), the periodic sweep fires");
        assert_eq!(per.target_peer, "agy");
    }

    #[test]
    fn hybrid_audit_pokes_dedupe_drift_gate_periodic_on_churn_and_offload_conserved_master() {
        let (_dir, ws, conn) = test_ws_and_db();
        let t0 = Utc::now();
        let iso = |dt: DateTime<Utc>| dt.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let reset_far = iso(t0 + ChronoDuration::hours(120));

        // Healthy master agy, clean board -> first call seeds periodic baseline and sends NOTHING!
        for p in ["agy", "claude", "codex"] {
            conn.execute(
                "UPDATE accounts SET weekly_remaining_pct=80.0, weekly_resets_at=?1, last_checked_at=?2 WHERE peer_id=?3",
                params![reset_far, iso(t0), p],
            )
            .unwrap();
        }
        assert!(evaluate_board_audit_poke_at(&ws, &conn, t0).unwrap().is_none());

        // 7 hours later with ZERO board churn -> periodic sweep stays silent (0 tokens overnight!)
        let t_quiet = t0 + ChronoDuration::hours(7);
        assert!(evaluate_board_audit_poke_at(&ws, &conn, t_quiet).unwrap().is_none());

        // Add 3 item updates (meets min_churn_events = 3), still zero drift -> periodic sweep fires to master `agy`!
        let t_active = t0 + ChronoDuration::hours(8);
        for i in 1..=3 {
            conn.execute(
                "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
                 VALUES (?1, 'Clean open work', 'task', 'open', 'p2', 'standard', 'codex', '', ?2, ?2)",
                params![500 + i, iso(t_active - ChronoDuration::minutes(10))],
            )
            .unwrap();
        }
        let per = evaluate_board_audit_poke_at(&ws, &conn, t_active)
            .unwrap()
            .expect("activity-gated periodic PM sweep must fire after >=6h and >=3 updates");
        assert_eq!(per.trigger, BoardAuditPokeTrigger::Periodic);
        assert_eq!(per.target_peer, "agy");
        assert_eq!(per.churn_events, 3);
        let audit_from: String = conn
            .query_row("SELECT from_peer FROM messages WHERE id = ?1", params![per.mail_id], |r| r.get(0))
            .unwrap();
        assert_eq!(audit_from, "system", "#700: a board audit is sent from system, not operator");
        conn.execute("UPDATE messages SET acked_at = ?1 WHERE id = ?2", params![iso(t_active), per.mail_id]).unwrap();

        // Now introduce a stalled critical-path bottleneck (#600 blocking #601 & #602) AND put master `agy`
        // into CONSERVE (3% weekly) -> data-driven Drift poke fires immediately and offloads to healthy steward!
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct=3.0 WHERE peer_id='agy'",
            [],
        )
        .unwrap();
        let t_stale = iso(t_active - ChronoDuration::hours(5));
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
             VALUES (600, 'Critical blocker', 'feature', 'open', 'p1', 'standard', 'codex', '', ?1, ?1),
                    (601, 'Child A', 'task', 'blocked', 'p2', 'standard', 'codex', '', ?1, ?1),
                    (602, 'Child B', 'task', 'blocked', 'p2', 'standard', 'codex', '', ?1, ?1)",
            params![t_stale],
        )
        .unwrap();
        conn.execute("INSERT INTO item_deps (blocker_id, blocked_id) VALUES (600, 601), (600, 602)", []).unwrap();

        let t_drift = t_active + ChronoDuration::minutes(5);
        let dr = evaluate_board_audit_poke_at(&ws, &conn, t_drift)
            .unwrap()
            .expect("drift poke must fire on stalled critical-path bottleneck");
        assert_eq!(dr.trigger, BoardAuditPokeTrigger::Drift);
        assert_ne!(dr.target_peer, "agy", "conserved master must offload routine drift audit to duty steward");
        conn.execute("UPDATE messages SET acked_at = ?1 WHERE id = ?2", params![iso(t_drift), dr.mail_id]).unwrap();

        // Even 3 hours later (past 120m cooldown!), the EXACT SAME unchanged drift fingerprint MUST NOT re-nag!
        let t_same = t_drift + ChronoDuration::hours(3);
        assert!(
            evaluate_board_audit_poke_at(&ws, &conn, t_same).unwrap().is_none(),
            "unchanged drift fingerprint must not re-nag"
        );
    }

    #[test]
    fn closing_last_blocker_auto_unblocks_internal_item_but_preserves_external_label() {
        let (_dir, ws, conn) = test_ws_and_db();
        let now_s = Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, owner_peer, labels, created_at, updated_at)
             VALUES (700, 'Root blocker', 'feature', 'done', 'p1', 'standard', 'agy', '', ?1, ?1),
                    (701, 'Internal blocked item', 'task', 'blocked', 'p1', 'standard', 'claude', '', ?1, ?1),
                    (702, 'External blocked item', 'task', 'blocked', 'p1', 'standard', 'claude', 'external', ?1, ?1)",
            params![now_s],
        )
        .unwrap();
        conn.execute("INSERT INTO item_deps (blocker_id, blocked_id) VALUES (700, 701), (700, 702)", []).unwrap();

        let rep = handle_item_completion_followups(&ws, &conn, 700, "agy", false).unwrap();
        assert_eq!(rep.newly_unblocked.len(), 2);
        assert_eq!(
            crate::pm::get_item(&conn, 701).unwrap().status,
            "open",
            "internal blocked item must auto-unblock to open"
        );
        assert_eq!(
            crate::pm::get_item(&conn, 702).unwrap().status,
            "blocked",
            "external-labeled blocked item must stay blocked"
        );
    }

    #[test]
    fn non_active_milestone_bottlenecks_do_not_trigger_drift_and_codex_slugs_count_as_live() {
        let (_dir, ws, conn) = test_ws_and_db();
        let now = Utc::now();
        let iso = |dt: DateTime<Utc>| dt.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let t_now = iso(now);
        let t_8h = iso(now - ChronoDuration::hours(8));

        // Active milestone v9 (id=4) + deferred milestone v10 (id=5)
        conn.execute(
            "INSERT INTO milestones (id, title, status, is_active, created_at, updated_at)
             VALUES (4, 'v9', 'open', 1, ?1, ?1), (5, 'v10', 'open', 0, ?1, ?1)",
            params![t_8h],
        )
        .unwrap();

        // Deferred v10 bottleneck #505 blocking 2 v10 items -> visible in report, must NOT trigger drift poke!
        // Active v9 bottleneck #420 blocking 2 v9 items, BUT Codex has running subagent `kimi420_529_postb15_launchpacket`
        // -> must be recognized as live work so #420 is NOT flagged as a stalled bottleneck!
        // Unrelated open items #15 (postb15), #128 (rht128), #2035 (review2035) must NOT match via denylisted prefixes.
        conn.execute(
            "INSERT INTO items (id, title, kind, status, priority, tier, milestone_id, owner_peer, labels, created_at, updated_at)
             VALUES (505, '[Ling L7c] deferred v10 root', 'feature', 'open', 'p2', 'standard', 5, 'codex', '', ?1, ?1),
                    (506, 'v10 child A', 'task', 'blocked', 'p2', 'standard', 5, 'codex', '', ?1, ?1),
                    (507, 'v10 child B', 'task', 'blocked', 'p2', 'standard', 5, 'codex', '', ?1, ?1),
                    (420, '[BMS B5-kimi] active v9 root', 'feature', 'open', 'p2', 'standard', 4, 'codex', '', ?1, ?1),
                    (421, 'v9 child A', 'task', 'blocked', 'p2', 'standard', 4, 'codex', '', ?1, ?1),
                    (422, 'v9 child B', 'task', 'blocked', 'p2', 'standard', 4, 'codex', '', ?1, ?1),
                    (529, 'Kimi K3.1 chunked prefill', 'bug', 'open', 'p1', 'standard', 4, 'codex', '', ?1, ?1),
                    (15, 'Unrelated old ticket 15', 'task', 'open', 'p3', 'standard', 4, 'codex', '', ?1, ?1),
                    (128, 'Unrelated ticket 128', 'task', 'open', 'p3', 'standard', 4, 'codex', '', ?1, ?1),
                    (2035, 'Unrelated ticket 2035', 'task', 'open', 'p3', 'standard', 4, 'codex', '', ?1, ?1)",
            params![t_8h],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO item_deps (blocker_id, blocked_id) VALUES (505, 506), (505, 507), (420, 421), (420, 422)",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO subagents (id, peer_id, parent_session_id, name, role, model, brief, status, started_at, last_seen_at)
             VALUES ('codex:s1', 'codex', 'main', 'kimi420_529_postb15_launchpacket', 'worker', 'gpt-6.3-astra', 'encrypted', 'running', ?1, ?1),
                    ('codex:s2', 'codex', 'main', 'rht128_review2035_sm120', 'worker', 'gpt-6.3-astra', 'encrypted', 'running', ?1, ?1)",
            params![t_now],
        )
        .unwrap();

        let live = crate::schedule::running_subagent_item_ids(&conn);
        assert!(live.contains(&420), "kimi420 slug must match active item #420");
        assert!(live.contains(&529), "_529_ token must match active item #529");
        assert!(!live.contains(&15), "postb15 must be rejected by denylist");
        assert!(!live.contains(&128), "rht128 must be rejected by denylist");
        assert!(!live.contains(&2035), "review2035 must be rejected by denylist");

        let rep = audit_board_at(&ws, &conn, now, Some(4)).unwrap();
        assert_eq!(rep.stalled_bottlenecks.len(), 1, "only deferred v10 #505 should remain; active #420 is live");
        assert_eq!(rep.stalled_bottlenecks[0].id, 505);
        assert!(!rep.stalled_bottlenecks[0].is_active_milestone);
        assert!(!rep.drift_triggers_poke, "deferred v10 bottleneck must not trigger fast drift poke");
        assert_eq!(rep.drift_score, 0);
        assert!(format_board_audit_text(&rep).contains("ms:v10 deferred"));
    }
}
