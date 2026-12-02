use crate::config::Workspace;
use crate::db::log_event;
use crate::mail::{self, SendMailInput};
use crate::merge;
use crate::models::{now_iso, ReviewRecord};
use crate::schedule;
use anyhow::{bail, Result};
use rusqlite::{params, Connection, OptionalExtension};
use serde::Serialize;

pub const VALID_REVIEW_KINDS: &[&str] = &["code", "design"];
pub const VALID_REVIEW_TIERS: &[&str] = &["fast", "standard", "premium"];
pub const VALID_REVIEW_ENGINES: &[&str] = &["auto", "ocr", "peer"];
pub const VALID_REVIEW_STATUSES: &[&str] = &[
    "pending",
    "in_progress",
    "approved",
    "changes_requested",
    "commented",
    "waived",
    "cancelled",
];

pub fn normalize_verdict(raw: &str) -> Result<&'static str> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "approve" | "approved" => Ok("approved"),
        "changes_requested" | "request_changes" | "request-changes" | "changes" => {
            Ok("changes_requested")
        }
        "comment" | "commented" => Ok("commented"),
        other => bail!(
            "invalid review verdict '{}' (expected: approved, changes_requested, commented)",
            other
        ),
    }
}

#[derive(Debug, Clone)]
pub struct RequestReviewInput<'a> {
    pub kind: &'a str,
    pub author_peer: &'a str,
    pub reviewer_spec: &'a str, // peer id, "auto", or "all" (for design RFCs)
    pub requested_tier: &'a str,
    pub merge_id: Option<i64>,
    pub item_id: Option<i64>,
    pub branch: Option<&'a str>,
    pub head_sha: Option<&'a str>,
    pub base_sha: Option<&'a str>,
    pub artifact_path: Option<&'a str>,
    pub summary: &'a str,
    pub engine: &'a str, // "auto" | "ocr" | "peer"
    pub send_mail: bool,
    pub no_probe: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct RequestReviewResult {
    pub reviews: Vec<ReviewRecord>,
    pub warnings: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct SubmitReviewInput<'a> {
    pub id: i64,
    pub actor: &'a str,
    pub verdict: &'a str,
    pub actual_tier: Option<&'a str>,
    pub blockers_count: i64,
    pub important_count: i64,
    pub nits_count: i64,
    pub summary: &'a str,
    pub report_path: Option<&'a str>,
    pub send_mail: bool,
}

#[derive(Debug, Clone)]
pub struct WaiveReviewInput<'a> {
    pub id: i64,
    pub actor: &'a str,
    pub reason: &'a str,
    pub tiebreak_by: Option<&'a str>,
    pub operator_note: bool,
    pub allow_blocker_waive: bool,
    pub send_mail: bool,
}

#[derive(Debug, Default, Clone)]
pub struct ReviewFilter<'a> {
    pub reviewer: Option<&'a str>,
    pub author: Option<&'a str>,
    pub kind: Option<&'a str>,
    pub status: Option<&'a str>,
    pub merge_id: Option<i64>,
    pub item_id: Option<i64>,
    pub include_closed: bool,
    pub limit: i64,
}

/// Choose the highest-ranked healthy cross-vendor reviewer for `author_peer`
/// using Tier-2 peer scheduling (subscription pacing, WIP, CLI health).
pub fn pick_cross_vendor_reviewer(
    ws: &Workspace,
    conn: &Connection,
    author_peer: &str,
    extra_excludes: &[String],
    kind: &str,
    tier: &str,
    no_probe: bool,
) -> Result<Option<String>> {
    let mut excludes = vec![author_peer.to_string()];
    for ex in extra_excludes {
        if !excludes.iter().any(|e| e == ex) {
            excludes.push(ex.clone());
        }
    }
    let sched_kind = if kind == "design" { "design" } else { "review" };
    let advice = schedule::recommend_peer_with_excludes(
        ws, conn, sched_kind, tier, None, no_probe, &excludes,
    )?;
    Ok(advice.recommended_peer)
}

/// Two-tier cross-vendor reviewer picker:
/// - **Tier 1 (OCR-ready pool)**: For `--kind code` when OCR is enabled/eligible and at least one
///   cross-vendor peer's OCR vendor has credits (not in cooldown), balance purely across OCR-ready
///   vendors without applying peer CLI WIP penalties or subscription weekly pacing.
/// - **Tier 2 (Peer-CLI pool)**: For `--kind design`, `--engine peer`, OCR disabled, or when all
///   cross-vendor OCR vendors are in cooldown, fall through to `pick_cross_vendor_reviewer` so
///   subscription pacing, WIP, and live CLI health govern peer allocation.
#[allow(clippy::too_many_arguments)]
pub fn pick_cross_vendor_reviewer_with_ocr(
    ws: &Workspace,
    conn: &Connection,
    author_peer: &str,
    extra_excludes: &[String],
    kind: &str,
    engine_pref: &str,
    tier: &str,
    branch: Option<&str>,
    head_sha: Option<&str>,
    preferred_peer: Option<&str>,
    no_probe: bool,
) -> Result<Option<String>> {
    if let Some(ocr_peer) = crate::ocr::pick_ocr_ready_reviewer(
        ws,
        conn,
        &crate::ocr::OcrAutoPickInput {
            author_peer,
            extra_excludes,
            kind,
            engine_pref,
            requested_tier: tier,
            branch,
            head_sha,
            preferred_peer,
        },
    )? {
        return Ok(Some(ocr_peer));
    }
    pick_cross_vendor_reviewer(ws, conn, author_peer, extra_excludes, kind, tier, no_probe)
}

pub fn request_review(
    ws: &Workspace,
    conn: &Connection,
    input: RequestReviewInput<'_>,
) -> Result<RequestReviewResult> {
    if !VALID_REVIEW_KINDS.contains(&input.kind) {
        bail!(
            "invalid review kind '{}' (expected: {})",
            input.kind,
            VALID_REVIEW_KINDS.join(", ")
        );
    }
    if !VALID_REVIEW_TIERS.contains(&input.requested_tier) {
        bail!(
            "invalid review tier '{}' (expected: {})",
            input.requested_tier,
            VALID_REVIEW_TIERS.join(", ")
        );
    }
    let engine_pref = if input.engine.trim().is_empty() {
        "auto"
    } else {
        input.engine.trim()
    };
    if !VALID_REVIEW_ENGINES.contains(&engine_pref) {
        bail!(
            "invalid review engine '{}' (expected: {})",
            engine_pref,
            VALID_REVIEW_ENGINES.join(", ")
        );
    }

    // A range-limited verdict must never approve a wider linked merge.
    let exact_target = if let Some(base) = input.base_sha {
        if input.kind != "code" || input.merge_id.is_some() {
            bail!("--base is only supported for standalone code reviews (without --merge)");
        }
        let head = input.head_sha.ok_or_else(|| anyhow::anyhow!("--base requires a full --sha"))?;
        Some(crate::ocr::resolve_exact_git_review_target(ws, base, head)?)
    } else {
        None
    };

    // Inherit metadata from linked merge entry if supplied
    let linked_merge = if let Some(mid) = input.merge_id {
        Some(merge::get_merge(conn, mid)?)
    } else {
        None
    };

    let item_id = input.item_id.or_else(|| linked_merge.as_ref().and_then(|m| m.item_id));
    let branch = input
        .branch
        .map(str::to_string)
        .or_else(|| linked_merge.as_ref().map(|m| m.branch.clone()));
    let base_sha = exact_target.as_ref().and_then(|t| t.base_ref.clone());
    let head_sha = exact_target.as_ref().map(|t| t.head_ref.clone())
        .or_else(|| input.head_sha.map(str::to_string))
        .or_else(|| linked_merge.as_ref().and_then(|m| m.head_sha.clone()));

    // Determine review round and prior completed OCR reviewer (for R2+ continuity)
    // before picking `--to auto` reviewers.
    let prev_rounds: i64 = if let Some(mid) = input.merge_id {
        conn.query_row(
            "SELECT COALESCE(MAX(round), 0) FROM reviews WHERE merge_id = ?1 AND status != 'cancelled'",
            params![mid],
            |r| r.get(0),
        )
        .unwrap_or(0)
    } else if let Some(iid) = item_id {
        conn.query_row(
            "SELECT COALESCE(MAX(round), 0) FROM reviews WHERE item_id = ?1 AND kind = ?2 AND status != 'cancelled'",
            params![iid, input.kind],
            |r| r.get(0),
        )
        .unwrap_or(0)
    } else {
        0
    };
    let round = prev_rounds + 1;

    let prior_ocr_reviewer: Option<String> = if round > 1 && input.kind == "code" {
        if let Some(mid) = input.merge_id {
            conn.query_row(
                "SELECT reviewer_peer FROM reviews
                 WHERE merge_id = ?1 AND kind = 'code' AND review_engine = 'ocr'
                   AND ocr_status = 'completed' AND status != 'cancelled'
                 ORDER BY round DESC, id DESC LIMIT 1",
                params![mid],
                |r| r.get(0),
            )
            .optional()
            .unwrap_or(None)
        } else if let Some(iid) = item_id {
            conn.query_row(
                "SELECT reviewer_peer FROM reviews
                 WHERE item_id = ?1 AND kind = 'code' AND review_engine = 'ocr'
                   AND ocr_status = 'completed' AND status != 'cancelled'
                 ORDER BY round DESC, id DESC LIMIT 1",
                params![iid],
                |r| r.get(0),
            )
            .optional()
            .unwrap_or(None)
        } else {
            None
        }
    } else {
        None
    };

    let mut warnings = Vec::new();
    let reviewers: Vec<String> = match input.reviewer_spec {
        "auto" | "" => {
            let picked = pick_cross_vendor_reviewer_with_ocr(
                ws,
                conn,
                input.author_peer,
                &[],
                input.kind,
                engine_pref,
                input.requested_tier,
                branch.as_deref(),
                head_sha.as_deref(),
                prior_ocr_reviewer.as_deref(),
                input.no_probe,
            )?;
            match picked {
                Some(p) => vec![p],
                None => bail!(
                    "no eligible cross-vendor reviewer found for author '{}' (all other peers may be drained, paused, or exhausted)",
                    input.author_peer
                ),
            }
        }
        "all" => {
            if input.kind != "design" {
                bail!("--to all is only supported for --kind design RFC reviews; pick one reviewer or --to auto for code reviews");
            }
            let mut targets = Vec::new();
            for peer_id in ws.config.peers.keys() {
                if peer_id == input.author_peer {
                    continue;
                }
                let sched_state: String = conn
                    .query_row(
                        "SELECT schedule_state FROM peers WHERE id = ?1",
                        params![peer_id],
                        |r| r.get(0),
                    )
                    .unwrap_or_else(|_| "active".to_string());
                if sched_state == "paused" {
                    warnings.push(format!("Skipped paused peer '{peer_id}' for design RFC."));
                    continue;
                }
                targets.push(peer_id.clone());
            }
            if targets.is_empty() {
                bail!("no eligible peer coordinators available for --to all design review");
            }
            targets
        }
        explicit => {
            let resolved = if explicit == "master" {
                ws.config.project.master.as_str()
            } else {
                explicit
            };
            if !ws.config.peers.contains_key(resolved) {
                bail!(
                    "unknown reviewer peer '{}' (configured: {})",
                    resolved,
                    ws.config.peers.keys().cloned().collect::<Vec<_>>().join(", ")
                );
            }
            if resolved == input.author_peer {
                bail!(
                    "author and reviewer must be different peers ('{}'); for small self-reviewed changes use Tier 0 fast-track (`peerswarm merge enqueue --review-tier fast`)",
                    resolved
                );
            }
            if let (Some(a_cfg), Some(r_cfg)) = (
                ws.config.peers.get(input.author_peer),
                ws.config.peers.get(resolved),
            ) {
                if a_cfg.vendor == r_cfg.vendor {
                    warnings.push(format!(
                        "Note: reviewer '{}' shares vendor '{}' with author '{}'; prefer cross-vendor review when available.",
                        resolved, r_cfg.vendor, input.author_peer
                    ));
                }
            }
            vec![resolved.to_string()]
        }
    };

    if round > 2 {
        warnings.push(format!(
            "Review round R{round} exceeds the 2-round guideline: consider escalating unresolved points to master '{}' for a binding decision.",
            ws.config.project.master
        ));
    }

    let now = now_iso();
    let mut created = Vec::new();
    for reviewer in &reviewers {
        let routing = crate::ocr::evaluate_ocr_routing(
            ws,
            conn,
            input.kind,
            engine_pref,
            reviewer,
            input.requested_tier,
            branch.as_deref(),
            head_sha.as_deref(),
        )?;

        let (review_engine, ocr_status, ocr_model, ocr_effort, ocr_error, fallback_note) =
            match routing {
                crate::ocr::OcrRoutingDecision::UseOcr {
                    model,
                    reasoning_effort,
                    ocr_effort,
                    ..
                } => {
                    let eff_label = reasoning_effort
                        .as_deref()
                        .map(|r| format!("{ocr_effort}/{r}"))
                        .unwrap_or(ocr_effort);
                    (
                        "ocr",
                        Some("queued"),
                        Some(model),
                        Some(eff_label),
                        None,
                        None,
                    )
                }
                crate::ocr::OcrRoutingDecision::UsePeer {
                    fallback_reason,
                    mark_fallback,
                } => (
                    "peer",
                    if mark_fallback { Some("fallback") } else { None },
                    None,
                    None,
                    fallback_reason.clone(),
                    if mark_fallback { fallback_reason } else { None },
                ),
            };

        conn.execute(
            "INSERT INTO reviews (
                kind, merge_id, item_id, author_peer, reviewer_peer, requested_tier,
                branch, head_sha, artifact_path, round, status, summary,
                review_engine, ocr_status, ocr_model, ocr_effort, ocr_error,
                created_at, updated_at, base_sha
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, 'pending', ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?17, ?18)",
            params![
                input.kind,
                input.merge_id,
                item_id,
                input.author_peer,
                reviewer,
                input.requested_tier,
                branch,
                head_sha,
                input.artifact_path,
                round,
                input.summary,
                review_engine,
                ocr_status,
                ocr_model,
                ocr_effort,
                ocr_error,
                now,
                base_sha,
            ],
        )?;
        let id = conn.last_insert_rowid();

        if let Some(mid) = input.merge_id {
            let _ = conn.execute(
                "UPDATE merges SET reviewer_peer = ?1, updated_at = ?2 WHERE id = ?3",
                params![reviewer, now, mid],
            );
        }

        let rec = get_review(conn, id)?;
        log_event(
            conn,
            "review.request",
            input.author_peer,
            &format!(
                "Requested {} review #{} (R{}, tier={}, engine={}) from {}{}{}",
                rec.kind,
                rec.id,
                rec.round,
                rec.requested_tier,
                rec.review_engine,
                rec.reviewer_peer,
                rec.branch
                    .as_deref()
                    .map(|b| format!(" for {b}"))
                    .unwrap_or_default(),
                rec.merge_id
                    .map(|m| format!(" merge=#{m}"))
                    .unwrap_or_default(),
            ),
            Some(&serde_json::json!({
                "review_id": rec.id,
                "base_sha": rec.base_sha,
                "kind": rec.kind,
                "merge_id": rec.merge_id,
                "item_id": rec.item_id,
                "author": rec.author_peer,
                "reviewer": rec.reviewer_peer,
                "tier": rec.requested_tier,
                "round": rec.round,
                "engine": rec.review_engine,
                "ocr_model": rec.ocr_model,
                "ocr_status": rec.ocr_status,
            })),
        )?;

        if let Some(ref reason) = fallback_note {
            warnings.push(format!(
                "Review #{} ({}) fell back to peer agent: {}",
                rec.id, reviewer, reason
            ));
        }

        if input.send_mail && rec.review_engine != "ocr" {
            let mail_warnings =
                dispatch_review_mail(ws, conn, &rec, fallback_note.as_deref())?;
            warnings.extend(mail_warnings);
        }

        created.push(rec);
    }

    Ok(RequestReviewResult {
        reviews: created,
        warnings,
    })
}

// Keep the same pinned range instructions for initial peer routing, OCR
// fallback, and explicit reroutes.
fn exact_review_scope_prefix(rec: &ReviewRecord) -> String {
    rec.base_sha.as_deref().map(|base| {
        format!("Exact review scope: {base}..{} (review only this pinned range; do not substitute the branch tip or integration merge-base; if unavailable, report that instead).\n\n",
            rec.head_sha.as_deref().unwrap_or("-"))
    }).unwrap_or_default()
}

pub fn dispatch_review_mail(
    ws: &Workspace,
    conn: &Connection,
    rec: &ReviewRecord,
    fallback_note: Option<&str>,
) -> Result<Vec<String>> {
    let mail_kind = if rec.kind == "design" {
        "proposal"
    } else {
        "review"
    };
    let priority = if rec.kind == "code" { "high" } else { "normal" };
    let subj = if rec.kind == "design" {
        format!(
            "Design RFC review #{} (R{}): {}",
            rec.id,
            rec.round,
            if !rec.summary.is_empty() {
                rec.summary.as_str()
            } else {
                "1-page design critique"
            }
        )
    } else {
        format!(
            "Code review #{} (R{}) for {}{}",
            rec.id,
            rec.round,
            rec.branch.as_deref().unwrap_or("branch"),
            rec.merge_id
                .map(|m| format!(" [merge #{m}]"))
                .unwrap_or_default()
        )
    };
    let fallback_banner = fallback_note
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|note| format!("Note: OpenCodeReview fell back to normal peer review ({note}).\n\n"))
        .unwrap_or_default();
    let body = if rec.kind == "design" {
        format!(
            "Cross-vendor design review requested by {} (suggested tier: {}).\n{}{}\n\nGuidance: Delegate the core RFC critique to a fresh read-only subagent (tier at your discretion; {} suggested), then inspect/synthesize before replying in one pass: (1) top 1-3 risks/blind spots, (2) simpler/faster alternative if any, (3) verdict.\nSubmit via: `peerswarm review submit {} --peer {} --verdict approved|changes_requested|commented --blockers 0 --important <N> --nits <N> --summary \"...\"`",
            rec.author_peer,
            rec.requested_tier,
            rec.artifact_path
                .as_deref()
                .map(|a| format!("RFC artifact: {a}\n"))
                .unwrap_or_default(),
            if !rec.summary.is_empty() {
                format!("Context: {}\n", rec.summary)
            } else {
                String::new()
            },
            rec.requested_tier,
            rec.id,
            rec.reviewer_peer
        )
    } else {
        format!(
            "{}Cross-vendor code review requested by {} (suggested tier: {}, round R{}).\nBranch: {} (sha: {})\n{}{}\nGuidance: Prioritize ahead of new feature work. Delegate the core diff audit to a fresh read-only subagent (choose fast/standard/premium at your discretion; {} suggested) to keep coordinator context clean; inspect code directly as needed when synthesizing findings.\nTag findings [BLOCKER], [IMPORTANT], or [NIT].\nSubmit via: `peerswarm review submit {} --peer {} --verdict approved|changes_requested --blockers <N> --important <N> --nits <N> --summary \"...\"`",
            fallback_banner,
            rec.author_peer,
            rec.requested_tier,
            rec.round,
            rec.branch.as_deref().unwrap_or("-"),
            rec.head_sha.as_deref().unwrap_or("-"),
            rec.artifact_path
                .as_deref()
                .map(|a| format!("Report/brief artifact: {a}\n"))
                .unwrap_or_default(),
            if !rec.summary.is_empty() {
                format!("Summary: {}\n", rec.summary)
            } else {
                String::new()
            },
            rec.requested_tier,
            rec.id,
            rec.reviewer_peer
        )
    };

    let body = format!("{}{body}", exact_review_scope_prefix(rec));

    let send_res = mail::send_mail(
        ws,
        conn,
        SendMailInput {
            from_peer: &rec.author_peer,
            to_target: &rec.reviewer_peer,
            kind: mail_kind,
            priority,
            subject: &subj,
            body: &body,
            item_id: rec.item_id,
            tier_hint: Some(&rec.requested_tier),
            thread_id: None,
            artifact_path: rec.artifact_path.as_deref(),
            allow_nudge: true,
        },
    )?;
    Ok(send_res.warnings)
}

pub fn claim_review(conn: &Connection, id: i64, actor: &str) -> Result<ReviewRecord> {
    let existing = get_review(conn, id)?;
    if !matches!(existing.status.as_str(), "pending" | "in_progress") {
        bail!("review #{id} is already '{}'", existing.status);
    }
    let now = now_iso();
    conn.execute(
        "UPDATE reviews SET status = 'in_progress', updated_at = ?1 WHERE id = ?2",
        params![now, id],
    )?;
    log_event(
        conn,
        "review.claim",
        actor,
        &format!("Claimed {} review #{} ({})", existing.kind, id, existing.reviewer_peer),
        None,
    )?;
    get_review(conn, id)
}

pub fn submit_review(
    ws: &Workspace,
    conn: &Connection,
    input: SubmitReviewInput<'_>,
) -> Result<ReviewRecord> {
    let existing = get_review(conn, input.id)?;
    if matches!(existing.status.as_str(), "cancelled") {
        bail!("review #{} is cancelled", input.id);
    }
    let verdict = normalize_verdict(input.verdict)?;
    if let Some(t) = input.actual_tier {
        if !VALID_REVIEW_TIERS.contains(&t) {
            bail!(
                "invalid --actual-tier '{}' (expected: {})",
                t,
                VALID_REVIEW_TIERS.join(", ")
            );
        }
    }
    if input.blockers_count < 0 || input.important_count < 0 || input.nits_count < 0 {
        bail!("finding counts cannot be negative");
    }
    if verdict == "approved" && input.blockers_count > 0 {
        bail!(
            "cannot approve review #{} while blockers={} (> 0); use --verdict changes_requested or resolve blockers first",
            input.id,
            input.blockers_count
        );
    }
    if input.actor == existing.author_peer {
        bail!(
            "author '{}' cannot submit the verdict on their own review #{}",
            input.actor,
            input.id
        );
    }

    let now = now_iso();
    conn.execute(
        "UPDATE reviews SET
            status = ?1,
            actual_tier = COALESCE(?2, actual_tier),
            blockers_count = ?3,
            important_count = ?4,
            nits_count = ?5,
            summary = CASE WHEN ?6 != '' THEN ?6 ELSE summary END,
            report_path = COALESCE(?7, report_path),
            ocr_status = CASE WHEN ocr_status IN ('queued', 'running') THEN 'cancelled' ELSE ocr_status END,
            ocr_worker_pid = NULL,
            updated_at = ?8
         WHERE id = ?9",
        params![
            verdict,
            input.actual_tier,
            input.blockers_count,
            input.important_count,
            input.nits_count,
            input.summary,
            input.report_path,
            now,
            input.id
        ],
    )?;
    let _ = crate::ocr::reap_orphaned_leases_for_review(ws, conn, input.id);

    // Synchronize linked merge entry when a code review completes
    if existing.kind == "code" {
        if let Some(mid) = existing.merge_id {
            if let Ok(mg) = merge::get_merge(conn, mid) {
                if verdict == "approved" && matches!(mg.status.as_str(), "pending" | "testing") {
                    let note = format!(
                        "Approved by {} (review #{}, B={} I={} N={})",
                        input.actor,
                        input.id,
                        input.blockers_count,
                        input.important_count,
                        input.nits_count
                    );
                    let _ = merge::set_merge_status(
                        conn,
                        mid,
                        "approved",
                        input.actor,
                        Some(&note),
                        None,
                        None,
                    );
                } else if verdict == "changes_requested"
                    && matches!(mg.status.as_str(), "pending" | "testing")
                {
                    let note = format!(
                        "Review #{} by {} requested changes (B={} I={} N={}): {}",
                        input.id,
                        input.actor,
                        input.blockers_count,
                        input.important_count,
                        input.nits_count,
                        input.summary
                    );
                    let _ = conn.execute(
                        "UPDATE merges SET note = ?1, updated_at = ?2 WHERE id = ?3",
                        params![note, now, mid],
                    );
                }
            }
        }
    }

    let updated = get_review(conn, input.id)?;
    log_event(
        conn,
        "review.submit",
        input.actor,
        &format!(
            "Submitted {} review #{} -> {} (B={} I={} N={})",
            updated.kind,
            updated.id,
            updated.status,
            updated.blockers_count,
            updated.important_count,
            updated.nits_count
        ),
        Some(&serde_json::json!({
            "review_id": updated.id,
            "kind": updated.kind,
            "merge_id": updated.merge_id,
            "verdict": updated.status,
            "blockers": updated.blockers_count,
            "important": updated.important_count,
            "nits": updated.nits_count,
            "actual_tier": updated.actual_tier,
        })),
    )?;

    if input.send_mail {
        let subj = format!(
            "Review #{} {}: {}{}",
            updated.id,
            updated.status,
            updated.branch.as_deref().unwrap_or(&updated.kind),
            updated
                .merge_id
                .map(|m| format!(" [merge #{m}]"))
                .unwrap_or_default()
        );
        let body = format!(
            "Reviewer: {} (tier: {})\nVerdict: {} (blockers={}, important={}, nits={})\n{}{}",
            input.actor,
            updated
                .actual_tier
                .as_deref()
                .unwrap_or(&updated.requested_tier),
            updated.status,
            updated.blockers_count,
            updated.important_count,
            updated.nits_count,
            updated
                .report_path
                .as_deref()
                .map(|r| format!("Report: {r}\n"))
                .unwrap_or_default(),
            if !updated.summary.is_empty() {
                format!("Summary: {}", updated.summary)
            } else {
                String::new()
            }
        );

        // Notify author
        if ws.config.peers.contains_key(&updated.author_peer) {
            let _ = mail::send_mail(
                ws,
                conn,
                SendMailInput {
                    from_peer: input.actor,
                    to_target: &updated.author_peer,
                    kind: "reply",
                    priority: if verdict == "changes_requested" {
                        "high"
                    } else {
                        "normal"
                    },
                    subject: &subj,
                    body: &body,
                    item_id: updated.item_id,
                    tier_hint: None,
                    thread_id: None,
                    artifact_path: updated.report_path.as_deref(),
                    allow_nudge: true,
                },
            );
        }

        // Notify official master — or pacing-selected duty steward when official master is
        // throttled/over-burning — when a merge-linked code review is approved.
        // For automated OCR reviews (`review_engine == "ocr"`), notify even if `landing_target`
        // matches `input.actor` because the OCR daemon (not that peer's coordinator) submitted it.
        if verdict == "approved" && updated.kind == "code" {
            if let Some(merge_id) = updated.merge_id {
                let steward = crate::schedule::select_duty_steward(
                    ws,
                    conn,
                    &[updated.author_peer.as_str()],
                )
                .ok();
                let (landing_target, steward_banner, subject_suffix) = match steward {
                    Some(ref choice) if choice.should_offload_master() => (
                        choice.peer_id.clone(),
                        format!(
                            "Duty steward landing: official master '{}' is {}; routed to '{}' ({}). Claim & land via `peerswarm merge claim {} --peer {}`.\n",
                            choice.official_master,
                            choice.master_routing_status,
                            choice.peer_id,
                            choice.reason,
                            merge_id,
                            choice.peer_id
                        ),
                        " [duty steward]",
                    ),
                    _ => (ws.config.project.master.clone(), String::new(), ""),
                };
                let reviewer_is_already_awake_lander =
                    updated.review_engine != "ocr" && landing_target == input.actor;
                if landing_target != updated.author_peer
                    && !reviewer_is_already_awake_lander
                    && ws.config.peers.contains_key(&landing_target)
                {
                    let _ = mail::send_mail(
                        ws,
                        conn,
                        SendMailInput {
                            from_peer: input.actor,
                            to_target: &landing_target,
                            kind: "status",
                            priority: "high",
                            subject: &format!(
                                "Ready to land: merge #{} approved (review #{}){}",
                                merge_id, updated.id, subject_suffix
                            ),
                            body: &format!(
                                "{}Cross-vendor code review #{} by {} APPROVED branch {} (B={} I={} N={}). No double review required — ready to rebase-check and land.\n{}",
                                steward_banner,
                                updated.id,
                                input.actor,
                                updated.branch.as_deref().unwrap_or("-"),
                                updated.blockers_count,
                                updated.important_count,
                                updated.nits_count,
                                updated.summary
                            ),
                            item_id: updated.item_id,
                            tier_hint: None,
                            thread_id: None,
                            artifact_path: updated.report_path.as_deref(),
                            allow_nudge: true,
                        },
                    );
                }
            }
        }
    }

    Ok(updated)
}

pub fn waive_review(
    ws: &Workspace,
    conn: &Connection,
    input: WaiveReviewInput<'_>,
) -> Result<ReviewRecord> {
    let existing = get_review(conn, input.id)?;
    let master = &ws.config.project.master;
    if input.actor != master && input.actor != "operator" {
        bail!(
            "only master ('{}') or operator may waive review #{} (actor='{}')",
            master,
            input.id,
            input.actor
        );
    }
    if input.reason.trim().is_empty() {
        bail!("a non-empty --reason is required to waive review #{}", input.id);
    }
    if existing.blockers_count > 0 && !input.allow_blocker_waive {
        bail!(
            "review #{} has {} [BLOCKER] finding(s); fix/disprove blockers or pass --allow-blocker-waive explicitly",
            input.id,
            existing.blockers_count
        );
    }

    // Symmetric governance when master is waiving a peer's review on master's own code
    let mut reason_full = input.reason.trim().to_string();
    if input.actor == existing.author_peer && input.actor != "operator" {
        if let Some(tb) = input.tiebreak_by {
            if !ws.config.peers.contains_key(tb) {
                bail!("unknown --tiebreak-by peer '{tb}'");
            }
            if tb == existing.author_peer || tb == existing.reviewer_peer {
                bail!(
                    "--tiebreak-by must be a third peer distinct from author '{}' and reviewer '{}'",
                    existing.author_peer,
                    existing.reviewer_peer
                );
            }
            reason_full = format!("{reason_full} [tiebreak: {tb}]");
        } else if input.operator_note {
            reason_full = format!("{reason_full} [operator-flagged]");
        } else {
            bail!(
                "master '{}' authored review #{}; waiving a peer's findings on your own branch requires either --tiebreak-by <third_peer> or --operator-note (so overrides are never silent)",
                input.actor,
                input.id
            );
        }
    } else if let Some(tb) = input.tiebreak_by {
        reason_full = format!("{reason_full} [tiebreak: {tb}]");
    } else if input.operator_note {
        reason_full = format!("{reason_full} [operator-flagged]");
    }

    let now = now_iso();
    conn.execute(
        "UPDATE reviews SET
            status = 'waived',
            waived_by = ?1,
            waive_reason = ?2,
            ocr_status = CASE WHEN ocr_status IN ('queued', 'running') THEN 'cancelled' ELSE ocr_status END,
            ocr_worker_pid = NULL,
            updated_at = ?3
         WHERE id = ?4",
        params![input.actor, reason_full, now, input.id],
    )?;
    let _ = crate::ocr::reap_orphaned_leases_for_review(ws, conn, input.id);

    if existing.kind == "code" {
        if let Some(mid) = existing.merge_id {
            if let Ok(mg) = merge::get_merge(conn, mid) {
                if matches!(mg.status.as_str(), "pending" | "testing") {
                    let note = format!(
                        "Review #{} waived by {}: {}",
                        input.id, input.actor, reason_full
                    );
                    let _ = merge::set_merge_status(
                        conn,
                        mid,
                        "approved",
                        input.actor,
                        Some(&note),
                        None,
                        None,
                    );
                }
            }
        }
    }

    let updated = get_review(conn, input.id)?;
    log_event(
        conn,
        "review.waive",
        input.actor,
        &format!("Waived review #{}: {}", updated.id, reason_full),
        Some(&serde_json::json!({
            "review_id": updated.id,
            "merge_id": updated.merge_id,
            "waived_by": input.actor,
            "reason": reason_full,
        })),
    )?;

    if input.send_mail {
        let mut notify_targets = Vec::new();
        if updated.reviewer_peer != input.actor && ws.config.peers.contains_key(&updated.reviewer_peer) {
            notify_targets.push(updated.reviewer_peer.clone());
        }
        if updated.author_peer != input.actor
            && updated.author_peer != updated.reviewer_peer
            && ws.config.peers.contains_key(&updated.author_peer)
        {
            notify_targets.push(updated.author_peer.clone());
        }
        if input.operator_note {
            notify_targets.push("operator".to_string());
        }
        for target in notify_targets {
            let _ = mail::send_mail(
                ws,
                conn,
                SendMailInput {
                    from_peer: input.actor,
                    to_target: &target,
                    kind: "decision",
                    priority: if target == "operator" { "high" } else { "normal" },
                    subject: &format!("Review #{} waived by {}", updated.id, input.actor),
                    body: &format!(
                        "Waiver decision on review #{} ({}, author={}, reviewer={}):\nReason: {}",
                        updated.id,
                        updated.branch.as_deref().unwrap_or(&updated.kind),
                        updated.author_peer,
                        updated.reviewer_peer,
                        reason_full
                    ),
                    item_id: updated.item_id,
                    tier_hint: None,
                    thread_id: None,
                    artifact_path: updated.report_path.as_deref(),
                    allow_nudge: target != "operator",
                },
            );
        }
    }

    Ok(updated)
}

pub fn reroute_review(
    ws: &Workspace,
    conn: &Connection,
    id: i64,
    new_reviewer_spec: &str,
    actor: &str,
    reason: Option<&str>,
    no_probe: bool,
) -> Result<ReviewRecord> {
    let existing = get_review(conn, id)?;
    if !matches!(existing.status.as_str(), "pending" | "in_progress") {
        bail!(
            "cannot reroute review #{} in status '{}'",
            id,
            existing.status
        );
    }

    let target = match new_reviewer_spec {
        "auto" | "" => {
            let excludes = vec![existing.reviewer_peer.clone()];
            pick_cross_vendor_reviewer_with_ocr(
                ws,
                conn,
                &existing.author_peer,
                &excludes,
                &existing.kind,
                "auto",
                &existing.requested_tier,
                existing.branch.as_deref(),
                existing.head_sha.as_deref(),
                None,
                no_probe,
            )?
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "no alternate cross-vendor reviewer eligible (excluding author '{}' and current reviewer '{}')",
                    existing.author_peer,
                    existing.reviewer_peer
                )
            })?
        }
        explicit => {
            let resolved = if explicit == "master" {
                ws.config.project.master.as_str()
            } else {
                explicit
            };
            if !ws.config.peers.contains_key(resolved) {
                bail!("unknown reviewer peer '{resolved}'");
            }
            if resolved == existing.author_peer {
                bail!("cannot reroute review #{id} to its own author '{resolved}'");
            }
            resolved.to_string()
        }
    };

    let routing = crate::ocr::evaluate_ocr_routing(
        ws,
        conn,
        &existing.kind,
        "auto",
        &target,
        &existing.requested_tier,
        existing.branch.as_deref(),
        existing.head_sha.as_deref(),
    )?;
    let (review_engine, ocr_status, ocr_model, ocr_effort, ocr_error) = match routing {
        crate::ocr::OcrRoutingDecision::UseOcr {
            model,
            reasoning_effort,
            ocr_effort,
            ..
        } => {
            let eff_label = reasoning_effort
                .as_deref()
                .map(|r| format!("{ocr_effort}/{r}"))
                .unwrap_or(ocr_effort);
            ("ocr", Some("queued"), Some(model), Some(eff_label), None)
        }
        crate::ocr::OcrRoutingDecision::UsePeer {
            fallback_reason,
            mark_fallback,
        } => (
            "peer",
            if mark_fallback { Some("fallback") } else { None },
            None,
            None,
            fallback_reason,
        ),
    };

    let now = now_iso();
    conn.execute(
        "UPDATE reviews SET
            reviewer_peer = ?1,
            status = 'pending',
            review_engine = ?2,
            ocr_status = ?3,
            ocr_model = ?4,
            ocr_effort = ?5,
            ocr_error = ?6,
            ocr_worker_pid = NULL,
            updated_at = ?7
         WHERE id = ?8",
        params![
            target,
            review_engine,
            ocr_status,
            ocr_model,
            ocr_effort,
            ocr_error,
            now,
            id
        ],
    )?;
    if let Some(mid) = existing.merge_id {
        let _ = conn.execute(
            "UPDATE merges SET reviewer_peer = ?1, updated_at = ?2 WHERE id = ?3",
            params![target, now, mid],
        );
    }
    let _ = crate::ocr::reap_orphaned_leases_for_review(ws, conn, id);

    let updated = get_review(conn, id)?;
    log_event(
        conn,
        "review.reroute",
        actor,
        &format!(
            "Rerouted review #{} from {} -> {} (engine={}){}",
            id,
            existing.reviewer_peer,
            target,
            updated.review_engine,
            reason.map(|r| format!(" ({r})")).unwrap_or_default()
        ),
        None,
    )?;

    if updated.review_engine != "ocr" {
        let _ = mail::send_mail(
            ws,
            conn,
            SendMailInput {
                from_peer: actor,
                to_target: &target,
                kind: if updated.kind == "design" {
                    "proposal"
                } else {
                    "review"
                },
                priority: "high",
                subject: &format!(
                    "Rerouted {} review #{} (R{}) for {}",
                    updated.kind,
                    updated.id,
                    updated.round,
                    updated.branch.as_deref().unwrap_or("design RFC")
                ),
                body: &format!(
                    "{}Rerouted from {} to {} by {}{}.\nAuthor: {} | Tier: {}\nSubmit via: `peerswarm review submit {} --peer {} --verdict approved|changes_requested --blockers <N> --important <N> --nits <N> --summary \"...\"`",
                    exact_review_scope_prefix(&updated),
                    existing.reviewer_peer,
                    target,
                    actor,
                    reason.map(|r| format!(" ({r})")).unwrap_or_default(),
                    updated.author_peer,
                    updated.requested_tier,
                    updated.id,
                    target
                ),
                item_id: updated.item_id,
                tier_hint: Some(&updated.requested_tier),
                thread_id: None,
                artifact_path: updated.artifact_path.as_deref(),
                allow_nudge: true,
            },
        );
    }

    Ok(updated)
}

pub fn cancel_review(
    conn: &Connection,
    id: i64,
    actor: &str,
    reason: Option<&str>,
) -> Result<ReviewRecord> {
    let existing = get_review(conn, id)?;
    let now = now_iso();
    conn.execute(
        "UPDATE reviews SET
            status = 'cancelled',
            waive_reason = COALESCE(?1, waive_reason),
            ocr_status = CASE WHEN ocr_status IN ('queued', 'running') THEN 'cancelled' ELSE ocr_status END,
            ocr_worker_pid = NULL,
            updated_at = ?2
         WHERE id = ?3",
        params![reason, now, id],
    )?;
    log_event(
        conn,
        "review.cancel",
        actor,
        &format!(
            "Cancelled review #{} ({}){}",
            id,
            existing.kind,
            reason.map(|r| format!(": {r}")).unwrap_or_default()
        ),
        None,
    )?;
    get_review(conn, id)
}

pub fn has_approved_or_waived_review(conn: &Connection, merge_id: i64) -> Result<bool> {
    let cnt: i64 = conn.query_row(
        "SELECT COUNT(*) FROM reviews WHERE merge_id = ?1 AND kind = 'code' AND status IN ('approved', 'waived')",
        params![merge_id],
        |r| r.get(0),
    )?;
    Ok(cnt > 0)
}

pub fn get_review(conn: &Connection, id: i64) -> Result<ReviewRecord> {
    conn.query_row(
        "SELECT id, kind, merge_id, item_id, author_peer, reviewer_peer, requested_tier,
                actual_tier, branch, head_sha, artifact_path, round, status,
                blockers_count, important_count, nits_count, summary, report_path,
                waived_by, waive_reason,
                COALESCE(review_engine, 'peer'), ocr_status, ocr_model, ocr_effort,
                ocr_error, ocr_started_at, ocr_finished_at, ocr_tokens,
                created_at, updated_at, base_sha
         FROM reviews WHERE id = ?1",
        params![id],
        map_review,
    )
    .optional()?
    .ok_or_else(|| anyhow::anyhow!("review #{id} not found"))
}

pub fn list_reviews(conn: &Connection, filter: &ReviewFilter<'_>) -> Result<Vec<ReviewRecord>> {
    let mut clauses = Vec::new();
    let mut values: Vec<rusqlite::types::Value> = Vec::new();

    if let Some(r) = filter.reviewer {
        clauses.push(format!("reviewer_peer = ?{}", values.len() + 1));
        values.push(rusqlite::types::Value::Text(r.to_string()));
    }
    if let Some(a) = filter.author {
        clauses.push(format!("author_peer = ?{}", values.len() + 1));
        values.push(rusqlite::types::Value::Text(a.to_string()));
    }
    if let Some(k) = filter.kind {
        if !VALID_REVIEW_KINDS.contains(&k) {
            bail!("invalid review kind '{k}'");
        }
        clauses.push(format!("kind = ?{}", values.len() + 1));
        values.push(rusqlite::types::Value::Text(k.to_string()));
    }
    if let Some(s) = filter.status {
        if s != "all" {
            if !VALID_REVIEW_STATUSES.contains(&s) {
                bail!("invalid review status '{s}'");
            }
            clauses.push(format!("status = ?{}", values.len() + 1));
            values.push(rusqlite::types::Value::Text(s.to_string()));
        }
    } else if !filter.include_closed {
        clauses.push("status IN ('pending', 'in_progress', 'changes_requested')".to_string());
    }
    if let Some(mid) = filter.merge_id {
        clauses.push(format!("merge_id = ?{}", values.len() + 1));
        values.push(rusqlite::types::Value::Integer(mid));
    }
    if let Some(iid) = filter.item_id {
        clauses.push(format!("item_id = ?{}", values.len() + 1));
        values.push(rusqlite::types::Value::Integer(iid));
    }

    let where_sql = if clauses.is_empty() {
        String::new()
    } else {
        format!("WHERE {}", clauses.join(" AND "))
    };
    let limit = if filter.limit > 0 { filter.limit } else { 50 };
    let sql = format!(
        "SELECT id, kind, merge_id, item_id, author_peer, reviewer_peer, requested_tier,
                actual_tier, branch, head_sha, artifact_path, round, status,
                blockers_count, important_count, nits_count, summary, report_path,
                waived_by, waive_reason,
                COALESCE(review_engine, 'peer'), ocr_status, ocr_model, ocr_effort,
                ocr_error, ocr_started_at, ocr_finished_at, ocr_tokens,
                created_at, updated_at, base_sha
         FROM reviews {where_sql} ORDER BY id DESC LIMIT ?{}",
        values.len() + 1
    );
    values.push(rusqlite::types::Value::Integer(limit));

    let mut stmt = conn.prepare(&sql)?;
    let mut out = Vec::new();
    for r in stmt.query_map(rusqlite::params_from_iter(values.iter()), map_review)? {
        out.push(r?);
    }
    Ok(out)
}

fn map_review(r: &rusqlite::Row<'_>) -> rusqlite::Result<ReviewRecord> {
    Ok(ReviewRecord {
        id: r.get(0)?,
        kind: r.get(1)?,
        merge_id: r.get(2)?,
        item_id: r.get(3)?,
        author_peer: r.get(4)?,
        reviewer_peer: r.get(5)?,
        requested_tier: r.get(6)?,
        actual_tier: r.get(7)?,
        branch: r.get(8)?,
        head_sha: r.get(9)?,
        artifact_path: r.get(10)?,
        round: r.get(11)?,
        status: r.get(12)?,
        blockers_count: r.get(13)?,
        important_count: r.get(14)?,
        nits_count: r.get(15)?,
        summary: r.get(16)?,
        report_path: r.get(17)?,
        waived_by: r.get(18)?,
        waive_reason: r.get(19)?,
        review_engine: r.get(20)?,
        ocr_status: r.get(21)?,
        ocr_model: r.get(22)?,
        ocr_effort: r.get(23)?,
        ocr_error: r.get(24)?,
        ocr_started_at: r.get(25)?,
        ocr_finished_at: r.get(26)?,
        ocr_tokens: r.get(27)?,
        created_at: r.get(28)?,
        updated_at: r.get(29)?,
        base_sha: r.get(30)?,
    })
}
