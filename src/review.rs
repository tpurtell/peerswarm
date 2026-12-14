use crate::config::Workspace;
use crate::db::{append_swarm_log, get_meta, log_event, set_meta};
use crate::mail::{self, SendMailInput};
use crate::merge;
use crate::models::{now_iso, ReviewRecord};
use crate::schedule;
use anyhow::{bail, Result};
use chrono::{DateTime, Utc};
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
pub struct MergeEnqueueReviewResult {
    /// Reused or newly created review attached to the merge (`None` when a pinned-range review
    /// prevented spawning a duplicate full-branch review on `merge enqueue`).
    pub review: Option<ReviewRecord>,
    /// True when an existing review was reused or prevented spawning a duplicate.
    pub reused: bool,
    pub warnings: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct MergeReviewPreflight {
    pub resolved_sha: Option<String>,
    pub verified_sha: Option<String>,
    pub unverified_reason: Option<String>,
    pub warnings: Vec<String>,
}

#[derive(Debug, Default, Clone)]
struct PrecomputedGitPreflight {
    verified_sha: Option<String>,
    unverified_reason: Option<String>,
}

const UNVERIFIED_TARGET_PREFIX: &str = "Target not verified: ";

fn format_unverified_target_line(reason: &str) -> String {
    let single_line = reason.split_whitespace().collect::<Vec<_>>().join(" ");
    format!("{UNVERIFIED_TARGET_PREFIX}{single_line}; fetch before reviewing.")
}

pub fn split_unverified_target_note(summary: &str) -> (Option<&str>, &str) {
    if summary.starts_with(UNVERIFIED_TARGET_PREFIX) {
        match summary.split_once('\n') {
            Some((first, rest)) => (Some(first), rest.trim_start_matches('\n')),
            None => (Some(summary), ""),
        }
    } else {
        (None, summary)
    }
}

/// Returns true if a review's `head_sha` matches a linked merge's `head_sha`, or either is
/// absent/empty. Supports case-insensitive exact comparison and >=4-char hex prefix matching
/// so abbreviated legacy SHAs match canonical 40-hex SHAs of the same commit.
fn review_sha_matches_merge(review_sha: Option<&str>, merge_sha: Option<&str>) -> bool {
    let r = review_sha.map(str::trim).filter(|s| !s.is_empty());
    let m = merge_sha.map(str::trim).filter(|s| !s.is_empty());
    match (r, m) {
        (None, _) | (_, None) => true,
        (Some(rs), Some(ms)) => {
            let rl = rs.to_ascii_lowercase();
            let ml = ms.to_ascii_lowercase();
            if rl == ml {
                return true;
            }
            let (short, long) = if rl.len() <= ml.len() {
                (rl.as_str(), ml.as_str())
            } else {
                (ml.as_str(), rl.as_str())
            };
            short.len() >= 4
                && short.bytes().all(|b| b.is_ascii_hexdigit())
                && long.bytes().all(|b| b.is_ascii_hexdigit())
                && long.starts_with(short)
        }
    }
}

fn preflight_git_head_for_merge(
    ws: &Workspace,
    raw_branch: Option<&str>,
    raw_sha: Option<&str>,
    engine_pref: &str,
) -> Result<crate::ocr::PreflightReviewHead> {
    match crate::ocr::preflight_review_git_head(ws, raw_branch, raw_sha, engine_pref) {
        Ok(pre) => Ok(pre),
        Err(e)
            if engine_pref != "peer"
                && e.downcast_ref::<crate::ocr::GitTargetFetchError>()
                    .is_some() =>
        {
            Err(anyhow::Error::new(crate::ocr::GitTargetFetchError(format!(
                "{e}; verify remote connectivity, or enqueue without --reviewer and then run `peerswarm review request --merge <id> --to <reviewer> --engine peer`"
            ))))
        }
        Err(e) => Err(e),
    }
}

fn find_reusable_merge_review(
    ws: &Workspace,
    conn: &Connection,
    author_peer: &str,
    reviewer_spec: &str,
    sha: &str,
) -> Result<Option<ReviewRecord>> {
    let sha = sha.trim();
    if sha.is_empty() {
        return Ok(None);
    }
    let explicit_reviewer: Option<&str> = match reviewer_spec.trim() {
        "" | "auto" => None,
        "master" => Some(ws.config.project.master.as_str()),
        other => Some(other),
    };
    let author_vendor = ws
        .config
        .peers
        .get(author_peer)
        .map(|p| p.vendor.as_str())
        .unwrap_or("");
    let is_abbrev_hex = (4..40).contains(&sha.len()) && sha.bytes().all(|b| b.is_ascii_hexdigit());
    let rows: Vec<ReviewRecord> = if is_abbrev_hex {
        let mut stmt = conn.prepare(
            "SELECT id, kind, merge_id, item_id, author_peer, reviewer_peer,
                    requested_tier, actual_tier, branch, head_sha, artifact_path,
                    round, status, blockers_count, important_count, nits_count,
                    summary, report_path, waived_by, waive_reason,
                    COALESCE(review_engine, 'peer'), ocr_status, ocr_model, ocr_effort,
                    ocr_error, ocr_started_at, ocr_finished_at, ocr_tokens,
                    created_at, updated_at, base_sha
             FROM reviews
             WHERE kind = 'code'
               AND head_sha IS NOT NULL
               AND LOWER(head_sha) LIKE LOWER(?1) || '%'
               AND status IN ('approved', 'pending', 'in_progress')
             ORDER BY
               CASE
                 WHEN status = 'approved' AND base_sha IS NULL THEN 0
                 WHEN status IN ('pending', 'in_progress') AND base_sha IS NULL THEN 1
                 WHEN status = 'approved' AND base_sha IS NOT NULL THEN 2
                 ELSE 3
               END,
               id DESC",
        )?;
        let matched: Vec<ReviewRecord> = stmt
            .query_map(params![sha], map_review)?
            .filter_map(|r| r.ok())
            .collect();
        // Only allow prefix reuse when unambiguous across all matching review SHAs.
        let mut distinct = std::collections::HashSet::new();
        for rv in &matched {
            if let Some(h) = rv.head_sha.as_deref() {
                distinct.insert(h.to_ascii_lowercase());
            }
        }
        if distinct.len() > 1 {
            Vec::new()
        } else {
            matched
        }
    } else {
        let mut stmt = conn.prepare(
            "SELECT id, kind, merge_id, item_id, author_peer, reviewer_peer,
                    requested_tier, actual_tier, branch, head_sha, artifact_path,
                    round, status, blockers_count, important_count, nits_count,
                    summary, report_path, waived_by, waive_reason,
                    COALESCE(review_engine, 'peer'), ocr_status, ocr_model, ocr_effort,
                    ocr_error, ocr_started_at, ocr_finished_at, ocr_tokens,
                    created_at, updated_at, base_sha
             FROM reviews
             WHERE kind = 'code'
               AND LOWER(head_sha) = LOWER(?1)
               AND status IN ('approved', 'pending', 'in_progress')
             ORDER BY
               CASE
                 WHEN status = 'approved' AND base_sha IS NULL THEN 0
                 WHEN status IN ('pending', 'in_progress') AND base_sha IS NULL THEN 1
                 WHEN status = 'approved' AND base_sha IS NOT NULL THEN 2
                 ELSE 3
               END,
               id DESC",
        )?;
        let matched: Vec<ReviewRecord> = stmt
            .query_map(params![sha], map_review)?
            .filter_map(|r| r.ok())
            .collect();
        matched
    };

    Ok(rows
        .into_iter()
        .filter(|rv| match explicit_reviewer {
            Some(target) => rv.reviewer_peer == target,
            None => {
                rv.reviewer_peer != author_peer
                    && (author_vendor.is_empty()
                        || ws
                            .config
                            .peers
                            .get(&rv.reviewer_peer)
                            .map(|p| p.vendor.as_str() != author_vendor)
                            .unwrap_or(true))
            }
        })
        .find(|rv| rv.base_sha.is_none() || rv.status == "approved"))
}

/// Run review validation + git fetch/SHA preflight BEFORE `merge enqueue --reviewer` inserts a
/// merge row into SQLite (I6), returning the canonical full 40-hex SHA for reuse lookup (N2)
/// and ensuring refused preflights never leave orphan `pending` merge rows.
#[allow(clippy::too_many_arguments)]
pub fn preflight_merge_review(
    ws: &Workspace,
    conn: &Connection,
    author_peer: &str,
    reviewer_spec: &str,
    requested_tier: &str,
    branch: Option<&str>,
    head_sha: Option<&str>,
    engine: &str,
    no_probe: bool,
) -> Result<MergeReviewPreflight> {
    if !VALID_REVIEW_TIERS.contains(&requested_tier) {
        bail!(
            "invalid review tier '{}' (expected: {})",
            requested_tier,
            VALID_REVIEW_TIERS.join(", ")
        );
    }
    let engine_pref = if engine.trim().is_empty() {
        "auto"
    } else {
        engine.trim()
    };
    if !VALID_REVIEW_ENGINES.contains(&engine_pref) {
        bail!(
            "invalid review engine '{}' (expected: {})",
            engine_pref,
            VALID_REVIEW_ENGINES.join(", ")
        );
    }

    match reviewer_spec.trim() {
        "" | "auto" => {}
        "all" => {
            bail!("--to all is only supported for --kind design RFC reviews; pick one reviewer or --to auto for code reviews");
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
            if resolved == author_peer {
                bail!(
                    "author and reviewer must be different peers ('{}'); for small self-reviewed changes use Tier 0 fast-track (`peerswarm merge enqueue --review-tier fast`)",
                    resolved
                );
            }
        }
    }

    let raw_branch = branch.map(str::trim).filter(|s| !s.is_empty());
    let raw_sha = head_sha.map(str::trim).filter(|s| !s.is_empty());
    let mut warnings = Vec::new();
    let (resolved_sha, verified_sha, unverified_reason) =
        if raw_branch.is_some() || raw_sha.is_some() {
            let pre = preflight_git_head_for_merge(ws, raw_branch, raw_sha, engine_pref)?;
            warnings.extend(pre.warnings);
            let verified = pre.resolved.map(|r| r.head_sha);
            let resolved = verified.clone().or_else(|| raw_sha.map(str::to_string));
            (resolved, verified, pre.unverified_reason)
        } else {
            (None, None, None)
        };

    if matches!(reviewer_spec.trim(), "" | "auto") {
        let can_reuse = resolved_sha
            .as_deref()
            .map(|sha| find_reusable_merge_review(ws, conn, author_peer, reviewer_spec, sha))
            .transpose()?
            .flatten()
            .is_some();
        if !can_reuse {
            let picked = pick_cross_vendor_reviewer_with_ocr(
                ws,
                conn,
                author_peer,
                &[],
                "code",
                engine_pref,
                requested_tier,
                raw_branch,
                resolved_sha.as_deref(),
                None,
                no_probe,
            )?;
            if picked.is_none() {
                bail!(
                    "no eligible cross-vendor reviewer found for author '{}' (all other peers may be drained, paused, or exhausted)",
                    author_peer
                );
            }
        }
    }

    Ok(MergeReviewPreflight {
        resolved_sha,
        verified_sha,
        unverified_reason,
        warnings,
    })
}

/// For `peerswarm merge enqueue --reviewer <spec>`, reuse an existing code review covering the
/// exact `head_sha` instead of spawning a duplicate (e.g. review #805 -> duplicate #806):
/// - Approved full-branch review (`base_sha IS NULL`): attach & mark merge `approved`.
/// - Open full-branch review (`base_sha IS NULL`, `pending`/`in_progress`): attach without duplicating.
/// - Approved pinned-range review (`base_sha IS NOT NULL`): record `merges.reviewer_peer` and leave
///   the merge `pending` (a range-limited verdict never approves a wider merge) while skipping an
///   accidental duplicate `base_sha = NULL` review; operators can still call `review request --merge`
///   explicitly if they want a full-branch review.
pub fn attach_or_request_merge_review(
    ws: &Workspace,
    conn: &Connection,
    input: RequestReviewInput<'_>,
) -> Result<MergeEnqueueReviewResult> {
    attach_or_request_merge_review_with_preflight(ws, conn, input, None)
}

pub fn attach_or_request_merge_review_with_preflight(
    ws: &Workspace,
    conn: &Connection,
    input: RequestReviewInput<'_>,
    preflight: Option<&MergeReviewPreflight>,
) -> Result<MergeEnqueueReviewResult> {
    let precomputed_from_arg = preflight.map(|p| PrecomputedGitPreflight {
        verified_sha: p.verified_sha.clone(),
        unverified_reason: p.unverified_reason.clone(),
    });
    let Some(mid) = input.merge_id else {
        let req = request_review_inner(ws, conn, input, precomputed_from_arg)?;
        return Ok(MergeEnqueueReviewResult {
            review: req.reviews.into_iter().next(),
            reused: false,
            warnings: req.warnings,
        });
    };

    let mut preflight_warnings: Vec<String> = Vec::new();
    let mut resolved_sha_owned: Option<String> = input
        .head_sha
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let mut precomputed = precomputed_from_arg;

    if input.kind == "code" {
        if let Some(pre) = preflight {
            if let Some(ref sha) = pre.verified_sha {
                resolved_sha_owned = Some(sha.clone());
            } else if let Some(ref sha) = pre.resolved_sha {
                resolved_sha_owned = Some(sha.clone());
            }
        } else {
            let engine_pref = if input.engine.trim().is_empty() {
                "auto"
            } else {
                input.engine.trim()
            };
            let raw_branch = input.branch.map(str::trim).filter(|s| !s.is_empty());
            let raw_sha = resolved_sha_owned.as_deref();
            if raw_branch.is_some() || raw_sha.is_some() {
                let pre = preflight_git_head_for_merge(ws, raw_branch, raw_sha, engine_pref)?;
                preflight_warnings.extend(pre.warnings);
                let verified_sha = pre.resolved.map(|r| r.head_sha);
                if let Some(ref sha) = verified_sha {
                    resolved_sha_owned = Some(sha.clone());
                }
                precomputed = Some(PrecomputedGitPreflight {
                    verified_sha,
                    unverified_reason: pre.unverified_reason,
                });
            }
        }

        if let Some(sha) = resolved_sha_owned.as_deref() {
            if let Some(existing) =
                find_reusable_merge_review(ws, conn, input.author_peer, input.reviewer_spec, sha)?
            {
                let now = now_iso();
                let canonical_sha = existing.head_sha.as_deref().unwrap_or(sha);
                let short_head = &canonical_sha[..canonical_sha.len().min(12)];
                if existing.base_sha.is_none() {
                    if existing.merge_id.is_none() {
                        let _ = conn.execute(
                            "UPDATE reviews SET merge_id = ?1, updated_at = ?2 WHERE id = ?3",
                            params![mid, now, existing.id],
                        );
                    }
                    let _ = conn.execute(
                        "UPDATE merges SET reviewer_peer = ?1, head_sha = COALESCE(?2, head_sha), updated_at = ?3 WHERE id = ?4",
                        params![existing.reviewer_peer, existing.head_sha.as_deref(), now, mid],
                    );
                    if existing.status == "approved" {
                        let note = format!(
                            "Reused approved code review #{} by {} (B={} I={} N={})",
                            existing.id,
                            existing.reviewer_peer,
                            existing.blockers_count,
                            existing.important_count,
                            existing.nits_count
                        );
                        let _ = merge::set_merge_status(
                            conn,
                            mid,
                            "approved",
                            &existing.reviewer_peer,
                            Some(&note),
                            None,
                            None,
                        );
                    }
                    let updated = get_review(conn, existing.id)?;
                    let warn = if updated.status == "approved" {
                        format!(
                            "Reused already-approved code review #{} ({}) for {short_head} instead of spawning a duplicate.",
                            updated.id, updated.reviewer_peer
                        )
                    } else {
                        format!(
                            "Attached existing in-flight code review #{} ({}, status={}) for {short_head} instead of spawning a duplicate.",
                            updated.id, updated.reviewer_peer, updated.status
                        )
                    };
                    let _ = log_event(
                        conn,
                        "merge.review_reused",
                        input.author_peer,
                        &format!(
                            "Merge #{mid} reused code review #{} ({}, status={}) for {short_head}",
                            updated.id, updated.reviewer_peer, updated.status
                        ),
                        Some(&serde_json::json!({
                            "merge_id": mid,
                            "review_id": updated.id,
                            "reviewer": updated.reviewer_peer,
                            "status": updated.status,
                            "head_sha": canonical_sha,
                        })),
                    );
                    preflight_warnings.push(warn);
                    return Ok(MergeEnqueueReviewResult {
                        review: Some(updated),
                        reused: true,
                        warnings: preflight_warnings,
                    });
                } else {
                    // Approved pinned-range review (`base_sha IS NOT NULL`, e.g. #805):
                    // never auto-approve a wider linked merge from a range-limited verdict,
                    // and do not spawn an accidental duplicate `base_sha = NULL` OCR run.
                    let base = existing.base_sha.as_deref().unwrap_or("");
                    let short_base = &base[..base.len().min(12)];
                    let _ = conn.execute(
                        "UPDATE merges SET reviewer_peer = ?1, head_sha = COALESCE(?2, head_sha), updated_at = ?3 WHERE id = ?4",
                        params![existing.reviewer_peer, existing.head_sha.as_deref(), now, mid],
                    );
                    let warn = format!(
                        "Existing approved pinned-range code review #{} ({short_base}..{short_head}) already covers {short_head}; skipping duplicate full-branch review on merge enqueue (merge #{mid} remains pending). Run `peerswarm review request --merge {mid} --to {}` if you explicitly need a full-branch review.",
                        existing.id, existing.reviewer_peer
                    );
                    let _ = log_event(
                        conn,
                        "merge.review_skipped_pinned",
                        input.author_peer,
                        &format!(
                            "Merge #{mid} skipped duplicate review for {short_head} (covered by approved pinned-range review #{})",
                            existing.id
                        ),
                        Some(&serde_json::json!({
                            "merge_id": mid,
                            "pinned_review_id": existing.id,
                            "reviewer": existing.reviewer_peer,
                            "base_sha": base,
                            "head_sha": canonical_sha,
                        })),
                    );
                    preflight_warnings.push(warn);
                    return Ok(MergeEnqueueReviewResult {
                        review: None,
                        reused: true,
                        warnings: preflight_warnings,
                    });
                }
            }
        }
    }

    let mut req_input = input;
    if resolved_sha_owned.is_some() {
        req_input.head_sha = resolved_sha_owned.as_deref();
    }
    let mut req = request_review_inner(ws, conn, req_input, precomputed)?;
    preflight_warnings.append(&mut req.warnings);
    Ok(MergeEnqueueReviewResult {
        review: req.reviews.into_iter().next(),
        reused: false,
        warnings: preflight_warnings,
    })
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
    request_review_inner(ws, conn, input, None)
}

fn request_review_inner(
    ws: &Workspace,
    conn: &Connection,
    input: RequestReviewInput<'_>,
    precomputed_preflight: Option<PrecomputedGitPreflight>,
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
        Some(crate::ocr::resolve_exact_git_review_target(
            ws,
            base,
            head,
            input.branch,
        )?)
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
    let explicit_head_sha = exact_target
        .as_ref()
        .map(|t| t.head_ref.clone())
        .or_else(|| {
            input
                .head_sha
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        });
    let initial_head_sha = explicit_head_sha
        .clone()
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
                initial_head_sha.as_deref(),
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

    // For code reviews without an explicit `--base`, fetch the target branch/SHA in the resolving
    // repository (main repo, submodule, or `[ocr].extra_repos`) before inserting the review row:
    // refreshes stale remote refs, fails closed on `--sha` mismatch, populates `head_sha` when
    // `--sha` was omitted, and (for `--merge` follow-ups without `--sha`) resolves the branch's
    // freshly fetched tip rather than inheriting stale `merges.head_sha` (R2-I1).
    let (head_sha, verified_head_sha, unverified_reason): (
        Option<String>,
        Option<String>,
        Option<String>,
    ) = if let Some(pre) = precomputed_preflight {
        let effective = pre.verified_sha.clone().or_else(|| {
            if pre.unverified_reason.is_some() {
                explicit_head_sha.clone()
            } else {
                initial_head_sha.clone()
            }
        });
        (effective, pre.verified_sha, pre.unverified_reason)
    } else if input.kind == "code" && exact_target.is_none() {
        let raw_branch = branch.as_deref().map(str::trim).filter(|s| !s.is_empty());
        let preflight_sha = explicit_head_sha.as_deref().or_else(|| {
            if raw_branch.is_none() {
                linked_merge
                    .as_ref()
                    .and_then(|m| m.head_sha.as_deref())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            } else {
                None
            }
        });
        if raw_branch.is_some() || preflight_sha.is_some() {
            let pre =
                crate::ocr::preflight_review_git_head(ws, raw_branch, preflight_sha, engine_pref)?;
            warnings.extend(pre.warnings);
            match pre.resolved {
                Some(resolved) => (
                    Some(resolved.head_sha.clone()),
                    Some(resolved.head_sha),
                    None,
                ),
                None => {
                    let fallback_sha = if pre.unverified_reason.is_some() {
                        // Under degraded `--engine peer`, never silently substitute stale
                        // `merges.head_sha` when the caller omitted `--sha`.
                        explicit_head_sha.clone()
                    } else {
                        initial_head_sha.clone()
                    };
                    (fallback_sha, None, pre.unverified_reason)
                }
            }
        } else {
            (initial_head_sha, None, None)
        }
    } else {
        (initial_head_sha, None, None)
    };

    let persisted_summary = match unverified_reason.as_deref() {
        Some(reason) => {
            let line = format_unverified_target_line(reason);
            if input.summary.trim().is_empty() {
                line
            } else {
                format!("{line}\n{}", input.summary)
            }
        }
        None => input.summary.to_string(),
    };

    let now = now_iso();
    let mut created = Vec::new();
    for reviewer in &reviewers {
        let routing = crate::ocr::evaluate_ocr_routing_for_round(
            ws,
            conn,
            input.kind,
            engine_pref,
            reviewer,
            input.requested_tier,
            branch.as_deref(),
            head_sha.as_deref(),
            round,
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
                &persisted_summary,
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
            // R3-I1: only advance `merges.head_sha` while the merge is `pending` or `approved`
            // (never mutate `testing`, `merged`, or `rejected` merge rows). Prefer the verified
            // git commit SHA; in remote-less/non-git workspaces (`unverified_reason.is_none()`),
            // allow an explicit `--sha` on a code review so the merge tracks the same commit as
            // the review, while NEVER clobbering `merges.head_sha` during degraded `--engine peer`
            // outages (`unverified_reason.is_some()`). If an `approved` merge moves to a different
            // commit, atomically reset its status to `pending` so an unreviewed commit is never
            // displayed as approved.
            let merge_target_sha = if input.kind == "code" {
                verified_head_sha.as_deref().or_else(|| {
                    if unverified_reason.is_none() {
                        explicit_head_sha.as_deref()
                    } else {
                        None
                    }
                })
            } else {
                None
            };
            let _ = conn.execute(
                "UPDATE merges SET
                    reviewer_peer = ?1,
                    head_sha = CASE
                        WHEN ?2 IS NOT NULL
                             AND NOT (
                                 LENGTH(?2) < LENGTH(TRIM(COALESCE(head_sha, '')))
                                 AND LENGTH(?2) >= 4
                                 AND SUBSTR(LOWER(TRIM(COALESCE(head_sha, ''))), 1, LENGTH(?2))
                                     = LOWER(?2)
                             )
                        THEN ?2
                        ELSE head_sha
                    END,
                    status = CASE
                        WHEN ?2 IS NOT NULL AND status = 'approved'
                             AND NOT (
                                 LENGTH(TRIM(COALESCE(head_sha, ''))) >= 4
                                 AND LENGTH(?2) >= 4
                                 AND (
                                     (LENGTH(TRIM(COALESCE(head_sha, ''))) <= LENGTH(?2)
                                      AND SUBSTR(LOWER(?2), 1, LENGTH(TRIM(COALESCE(head_sha, ''))))
                                          = LOWER(TRIM(COALESCE(head_sha, ''))))
                                     OR
                                     (LENGTH(?2) < LENGTH(TRIM(COALESCE(head_sha, '')))
                                      AND SUBSTR(LOWER(TRIM(COALESCE(head_sha, ''))), 1, LENGTH(?2))
                                          = LOWER(?2))
                                 )
                             )
                        THEN 'pending'
                        ELSE status
                    END,
                    note = CASE
                        WHEN ?2 IS NOT NULL AND status = 'approved'
                             AND NOT (
                                 LENGTH(TRIM(COALESCE(head_sha, ''))) >= 4
                                 AND LENGTH(?2) >= 4
                                 AND (
                                     (LENGTH(TRIM(COALESCE(head_sha, ''))) <= LENGTH(?2)
                                      AND SUBSTR(LOWER(?2), 1, LENGTH(TRIM(COALESCE(head_sha, ''))))
                                          = LOWER(TRIM(COALESCE(head_sha, ''))))
                                     OR
                                     (LENGTH(?2) < LENGTH(TRIM(COALESCE(head_sha, '')))
                                      AND SUBSTR(LOWER(TRIM(COALESCE(head_sha, ''))), 1, LENGTH(?2))
                                          = LOWER(?2))
                                 )
                             )
                        THEN 'Reset to pending: new review requested for updated head SHA ' || SUBSTR(?2, 1, 12)
                        ELSE note
                    END,
                    updated_at = ?3
                 WHERE id = ?4 AND status IN ('pending', 'approved')",
                params![reviewer, merge_target_sha, now, mid],
            );
        }
        sync_item_on_review_requested(conn, item_id, &now);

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
    let (unverified_line, clean_summary) = split_unverified_target_note(&rec.summary);
    let sha_display = match (rec.head_sha.as_deref(), unverified_line.is_some()) {
        (Some(sha), true) => format!("{sha} [unverified]"),
        (Some(sha), false) => sha.to_string(),
        (None, _) => "-".to_string(),
    };
    let unverified_banner = unverified_line
        .map(|line| format!("{line}\n"))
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
            "{}Cross-vendor code review requested by {} (suggested tier: {}, round R{}).\nBranch: {} (sha: {})\n{}{}{}\nGuidance: Prioritize ahead of new feature work. Delegate the core diff audit to a fresh read-only subagent (choose fast/standard/premium at your discretion; {} suggested) to keep coordinator context clean; inspect code directly as needed when synthesizing findings.\nTag findings [BLOCKER], [IMPORTANT], or [NIT].\nSubmit via: `peerswarm review submit {} --peer {} --verdict approved|changes_requested --blockers <N> --important <N> --nits <N> --summary \"...\"`",
            fallback_banner,
            rec.author_peer,
            rec.requested_tier,
            rec.round,
            rec.branch.as_deref().unwrap_or("-"),
            sha_display,
            unverified_banner,
            rec.artifact_path
                .as_deref()
                .map(|a| format!("Report/brief artifact: {a}\n"))
                .unwrap_or_default(),
            if !clean_summary.is_empty() {
                format!("Summary: {clean_summary}\n")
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

    let (existing_unverified_line, _) = split_unverified_target_note(&existing.summary);
    let submitted_summary = if input.summary.is_empty() {
        String::new()
    } else if let Some(unverified_line) = existing_unverified_line {
        // R3-N1: preserve request-time unverified-target provenance when submitting a verdict
        // summary, without duplicating the line if the caller echoed it.
        let (_, incoming_body) = split_unverified_target_note(input.summary);
        let body = incoming_body.trim_start_matches('\n');
        if body.trim().is_empty() {
            unverified_line.to_string()
        } else {
            format!("{unverified_line}\n{body}")
        }
    } else {
        input.summary.to_string()
    };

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
            &submitted_summary,
            input.report_path,
            now,
            input.id
        ],
    )?;
    let _ = crate::ocr::reap_orphaned_leases_for_review(ws, conn, input.id);

    // Synchronize linked merge entry when a code review completes
    let mut suppress_ready_to_land_mail = false;
    if existing.kind == "code" {
        if let Some(mid) = existing.merge_id {
            if let Ok(mg) = merge::get_merge(conn, mid) {
                let sha_matches = review_sha_matches_merge(
                    existing.head_sha.as_deref(),
                    mg.head_sha.as_deref(),
                );
                if verdict == "approved" {
                    if !sha_matches {
                        // R3-I1: never let an approval on an older commit mark a newer merge SHA
                        // approved (or trigger a misleading "Ready to land" notice).
                        suppress_ready_to_land_mail = true;
                    } else if matches!(mg.status.as_str(), "pending" | "testing") {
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
                    }
                } else if verdict == "changes_requested" && sha_matches {
                    let note = format!(
                        "Review #{} by {} requested changes (B={} I={} N={}): {}",
                        input.id,
                        input.actor,
                        input.blockers_count,
                        input.important_count,
                        input.nits_count,
                        input.summary
                    );
                    if mg.status == "approved" {
                        let _ = merge::set_merge_status(
                            conn,
                            mid,
                            "pending",
                            input.actor,
                            Some(&note),
                            None,
                            None,
                        );
                    } else if matches!(mg.status.as_str(), "pending" | "testing") {
                        let _ = conn.execute(
                            "UPDATE merges SET note = ?1, updated_at = ?2 WHERE id = ?3",
                            params![note, now, mid],
                        );
                    }
                }
            }
        }
    }
    sync_item_after_review_closed(conn, existing.item_id, existing.merge_id, &now);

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
        if verdict == "approved" && updated.kind == "code" && !suppress_ready_to_land_mail {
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
                if matches!(mg.status.as_str(), "pending" | "testing")
                    && review_sha_matches_merge(
                        existing.head_sha.as_deref(),
                        mg.head_sha.as_deref(),
                    )
                {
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
    sync_item_after_review_closed(conn, existing.item_id, existing.merge_id, &now);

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
                    // Mail to the operator is chat only (#700): a waiver is a notice, not an Ask.
                    kind: if target == "operator" { "chat" } else { "decision" },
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

    let routing = crate::ocr::evaluate_ocr_routing_for_round(
        ws,
        conn,
        &existing.kind,
        "auto",
        &target,
        &existing.requested_tier,
        existing.branch.as_deref(),
        existing.head_sha.as_deref(),
        existing.round,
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
        let (unverified_line, _) = split_unverified_target_note(&updated.summary);
        let unverified_prefix = unverified_line
            .map(|line| format!("{line}\n"))
            .unwrap_or_default();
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
                    "{}{}Rerouted from {} to {} by {}{}.\nAuthor: {} | Tier: {}\nSubmit via: `peerswarm review submit {} --peer {} --verdict approved|changes_requested --blockers <N> --important <N> --nits <N> --summary \"...\"`",
                    exact_review_scope_prefix(&updated),
                    unverified_prefix,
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
    sync_item_after_review_closed(conn, existing.item_id, existing.merge_id, &now);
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

/// Reviews for `/api/state`: the newest `recent_limit` reviews PLUS any still-open reviews and all
/// reviews linked to items currently in `status = 'review'` (directly or via a merge), so an
/// `in review` item never appears review-less on the dashboard when its rounds age past the cap.
pub fn list_reviews_for_dashboard(
    conn: &Connection,
    recent_limit: i64,
) -> Result<Vec<ReviewRecord>> {
    let limit = if recent_limit > 0 { recent_limit } else { 60 };
    let mut stmt = conn.prepare(
        "SELECT id, kind, merge_id, item_id, author_peer, reviewer_peer, requested_tier,
                actual_tier, branch, head_sha, artifact_path, round, status,
                blockers_count, important_count, nits_count, summary, report_path,
                waived_by, waive_reason,
                COALESCE(review_engine, 'peer'), ocr_status, ocr_model, ocr_effort,
                ocr_error, ocr_started_at, ocr_finished_at, ocr_tokens,
                created_at, updated_at, base_sha
         FROM reviews
         WHERE id IN (SELECT id FROM reviews ORDER BY id DESC LIMIT ?1)
            OR status IN ('pending', 'in_progress')
            OR item_id IN (SELECT id FROM items WHERE status = 'review')
            OR merge_id IN (
                SELECT m.id FROM merges m
                JOIN items i ON i.id = m.item_id
                WHERE i.status = 'review'
            )
         ORDER BY id DESC",
    )?;
    let mut out = Vec::new();
    for r in stmt.query_map(params![limit], map_review)? {
        out.push(r?);
    }
    Ok(out)
}

fn resolve_review_item_id(
    conn: &Connection,
    item_id: Option<i64>,
    merge_id: Option<i64>,
) -> Option<i64> {
    if item_id.is_some() {
        return item_id;
    }
    merge_id.and_then(|mid| {
        conn.query_row(
            "SELECT item_id FROM merges WHERE id = ?1",
            params![mid],
            |r| r.get::<_, Option<i64>>(0),
        )
        .optional()
        .ok()
        .flatten()
        .flatten()
    })
}

/// Move an actively executing `in_progress` item into `review` when a review is requested on it.
/// Never overwrites `open`, `blocked`, `done`, or `cancelled` items.
fn sync_item_on_review_requested(conn: &Connection, item_id: Option<i64>, now: &str) {
    let Some(iid) = item_id else {
        return;
    };
    let _ = conn.execute(
        "UPDATE items SET status = 'review', updated_at = ?1 WHERE id = ?2 AND status = 'in_progress'",
        params![now, iid],
    );
}

/// When a review closes (`submit_review`, `waive_review`, `cancel_review`, including OCR
/// completions):
/// - If an open merge (`pending`/`testing`/`approved`) still exists for the item while the item
///   was left in `in_progress`, advance it to `review` so approved branches waiting to land do
///   not linger as fake active WIP.
/// - Otherwise, once no open reviews and no open merges remain, move a linked `review` item back
///   to `in_progress`. Never overwrites `done`, `cancelled`, `blocked`, or `open` items.
fn sync_item_after_review_closed(
    conn: &Connection,
    item_id: Option<i64>,
    merge_id: Option<i64>,
    now: &str,
) {
    let Some(iid) = resolve_review_item_id(conn, item_id, merge_id) else {
        return;
    };
    let _ = conn.execute(
        "UPDATE items
         SET status = 'review', updated_at = ?1
         WHERE id = ?2
           AND status = 'in_progress'
           AND EXISTS (
               SELECT 1 FROM merges m
               WHERE m.item_id = ?2
                 AND m.status IN ('pending', 'testing', 'approved')
           )",
        params![now, iid],
    );
    let _ = conn.execute(
        "UPDATE items
         SET status = 'in_progress', updated_at = ?1
         WHERE id = ?2
           AND status = 'review'
           AND NOT EXISTS (
               SELECT 1 FROM reviews r
               LEFT JOIN merges rm ON rm.id = r.merge_id
               WHERE (r.item_id = ?2 OR (r.item_id IS NULL AND rm.item_id = ?2))
                 AND r.status IN ('pending', 'in_progress')
           )
           AND NOT EXISTS (
               SELECT 1 FROM merges m
               WHERE m.item_id = ?2
                 AND m.status IN ('pending', 'testing', 'approved')
           )",
        params![now, iid],
    );
}

fn format_review_age(created_at: &str, now: DateTime<Utc>) -> String {
    let Ok(dt) = DateTime::parse_from_rfc3339(created_at) else {
        return "-".to_string();
    };
    let mins = (now - dt.with_timezone(&Utc)).num_minutes().max(0);
    if mins >= 120 {
        format!("{}h", mins / 60)
    } else {
        format!("{mins}m")
    }
}

fn clip_review_line(text: &str, max_chars: usize) -> String {
    let one_line = text.split_whitespace().collect::<Vec<_>>().join(" ");
    let mut chars = one_line.chars();
    let clipped: String = chars.by_ref().take(max_chars).collect();
    if chars.next().is_some() {
        format!("{clipped}…")
    } else {
        clipped
    }
}

/// List all unclaimed (`status = 'pending'`) peer-assigned reviews for `reviewer_peer`
/// (excluding OCR-engine reviews), ordered with `design` and `premium` first, then oldest first.
pub fn list_pending_peer_reviews_for_reviewer(
    conn: &Connection,
    reviewer_peer: &str,
) -> Result<Vec<ReviewRecord>> {
    let mut stmt = conn.prepare(
        "SELECT id, kind, merge_id, item_id, author_peer, reviewer_peer, requested_tier, actual_tier,
                branch, head_sha, artifact_path, round, status, blockers_count, important_count, nits_count,
                summary, report_path, waived_by, waive_reason,
                review_engine, ocr_status, ocr_model, ocr_effort, ocr_error,
                ocr_started_at, ocr_finished_at, ocr_tokens,
                created_at, updated_at, base_sha
         FROM reviews
         WHERE reviewer_peer = ?1
           AND status = 'pending'
           AND review_engine != 'ocr'
         ORDER BY
           CASE WHEN kind = 'design' THEN 0 ELSE 1 END ASC,
           CASE requested_tier WHEN 'premium' THEN 0 WHEN 'standard' THEN 1 ELSE 2 END ASC,
           id ASC",
    )?;
    let mut out = Vec::new();
    for r in stmt.query_map(params![reviewer_peer], map_review)? {
        out.push(r?);
    }
    Ok(out)
}

/// Format a compact `[pending-reviews]` reminder block for `mail inbox` and `wait` output
/// so coordinators immediately see unclaimed peer reviews even if a mail was missed or acked.
pub fn format_pending_peer_reviews_footer(
    peer_id: &str,
    pending: &[ReviewRecord],
    now: DateTime<Utc>,
) -> Option<String> {
    if pending.is_empty() {
        return None;
    }
    let mut out = format!(
        "[pending-reviews] {} assigned peer review(s) awaiting your action (`peerswarm review list --reviewer {} --status pending`):\n",
        pending.len(),
        peer_id
    );
    for rv in pending.iter().take(6) {
        let item_tag = rv
            .item_id
            .map(|i| format!("|item=#{i}"))
            .unwrap_or_default();
        let merge_tag = rv
            .merge_id
            .map(|m| format!("|merge=#{m}"))
            .unwrap_or_default();
        let age = format_review_age(&rv.created_at, now);
        let detail = if !rv.summary.trim().is_empty() {
            clip_review_line(&rv.summary, 90)
        } else if let Some(ref b) = rv.branch {
            b.clone()
        } else if let Some(ref a) = rv.artifact_path {
            a.clone()
        } else {
            "(no summary)".to_string()
        };
        out.push_str(&format!(
            "  #{} [{}|{}|R{}{}{}|age={}] from={}: {}\n",
            rv.id, rv.kind, rv.requested_tier, rv.round, item_tag, merge_tag, age, rv.author_peer, detail
        ));
    }
    if pending.len() > 6 {
        out.push_str(&format!("  (+{} more)\n", pending.len() - 6));
    }
    out.push_str(&format!(
        "  Claim & start with: `peerswarm review claim <id> --peer {}`",
        peer_id
    ));
    Some(out)
}

fn text_mentions_id_token(text: &str, id: i64) -> bool {
    let needle = format!("#{id}");
    let bytes = text.as_bytes();
    let mut start = 0usize;
    while let Some(pos) = text[start..].find(&needle) {
        let abs = start + pos;
        let end = abs + needle.len();
        let next_is_digit = bytes.get(end).is_some_and(|b| b.is_ascii_digit());
        if !next_is_digit {
            return true;
        }
        start = abs + 1;
    }
    false
}

fn pending_review_reminder_key(peer_id: &str) -> String {
    format!("review.pending_reminder_last_sent.{peer_id}")
}

/// Periodic server-side safety net: send one consolidated waking reminder mail per reviewer
/// when peer-assigned reviews sit unclaimed (`status = 'pending'`, `review_engine != 'ocr'`)
/// past 10m (`design`/`premium`) or 20m (`standard`/`fast` code) with no unread waking mail
/// already waiting in their inbox. Rate-limited to once per 45m per reviewer.
pub fn evaluate_pending_review_reminders(
    ws: &Workspace,
    conn: &Connection,
) -> Result<Vec<(String, i64, Vec<i64>)>> {
    evaluate_pending_review_reminders_at(ws, conn, Utc::now())
}

pub fn evaluate_pending_review_reminders_at(
    ws: &Workspace,
    conn: &Connection,
    now: DateTime<Utc>,
) -> Result<Vec<(String, i64, Vec<i64>)>> {
    const REMINDER_COOLDOWN_MINS: i64 = 45;
    const DESIGN_OR_PREMIUM_STALE_MINS: i64 = 10;
    const STANDARD_CODE_STALE_MINS: i64 = 20;

    let mut sent = Vec::new();
    let now_s = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

    for peer_id in ws.config.peers.keys() {
        let peer_ok: bool = conn
            .query_row(
                "SELECT schedule_state = 'active'
                    AND breaker_state != 'open'
                    AND status NOT IN ('dead', 'quota_exhausted')
                 FROM peers WHERE id = ?1",
                params![peer_id],
                |r| r.get::<_, i64>(0),
            )
            .unwrap_or(0)
            != 0;
        if !peer_ok {
            continue;
        }

        let cd_key = pending_review_reminder_key(peer_id);
        if let Some(last_dt) = get_meta(conn, &cd_key)
            .and_then(|s| DateTime::parse_from_rfc3339(&s).ok())
            .map(|dt| dt.with_timezone(&Utc))
        {
            if (now - last_dt).num_minutes() < REMINDER_COOLDOWN_MINS {
                continue;
            }
        }

        let pending = list_pending_peer_reviews_for_reviewer(conn, peer_id)?;
        if pending.is_empty() {
            continue;
        }

        // Load unread waking mails for this peer once so we never duplicate a review mail
        // that is still sitting unread in their inbox (handled by serve's 15s catch-up nudge).
        let unread_waking: Vec<(String, String)> = {
            let mut stmt = conn.prepare(
                "SELECT subject, body FROM messages
                 WHERE to_peer = ?1
                   AND read_at IS NULL
                   AND acked_at IS NULL
                   AND (from_peer IN ('operator', 'system') OR kind != 'status' OR priority IN ('high', 'urgent'))",
            )?;
            let rows = stmt
                .query_map(params![peer_id], |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
                })?
                .filter_map(|r| r.ok())
                .collect();
            rows
        };

        let stale: Vec<ReviewRecord> = pending
            .into_iter()
            .filter(|rv| {
                let Ok(created_dt) = DateTime::parse_from_rfc3339(&rv.created_at) else {
                    return false;
                };
                let age_mins = (now - created_dt.with_timezone(&Utc)).num_minutes();
                let threshold = if rv.kind == "design" || rv.requested_tier == "premium" {
                    DESIGN_OR_PREMIUM_STALE_MINS
                } else {
                    STANDARD_CODE_STALE_MINS
                };
                if age_mins < threshold {
                    return false;
                }
                let already_unread = unread_waking.iter().any(|(subj, body)| {
                    text_mentions_id_token(subj, rv.id) || text_mentions_id_token(body, rv.id)
                });
                !already_unread
            })
            .collect();

        if stale.is_empty() {
            continue;
        }

        let ids: Vec<i64> = stale.iter().map(|r| r.id).collect();
        let id_list = ids
            .iter()
            .map(|id| format!("#{id}"))
            .collect::<Vec<_>>()
            .join(", ");
        let subject = if stale.len() == 1 {
            let rv = &stale[0];
            format!(
                "Reminder: pending {} review #{} ({}|R{}|age={}) awaiting your action",
                rv.kind,
                rv.id,
                rv.requested_tier,
                rv.round,
                format_review_age(&rv.created_at, now)
            )
        } else {
            format!(
                "Reminder: {} pending peer reviews awaiting your action ({})",
                stale.len(),
                id_list
            )
        };

        let mut body = format!(
            "You have {} unclaimed peer review(s) still `pending` with no unread notification in your inbox.\n\
             Prioritize assigned reviews ahead of new feature work:\n",
            stale.len()
        );
        for rv in &stale {
            let item_tag = rv
                .item_id
                .map(|i| format!(" item=#{i}"))
                .unwrap_or_default();
            let merge_tag = rv
                .merge_id
                .map(|m| format!(" merge=#{m}"))
                .unwrap_or_default();
            let age = format_review_age(&rv.created_at, now);
            let target_info = rv
                .artifact_path
                .as_deref()
                .map(|a| format!(" artifact={a}"))
                .or_else(|| rv.branch.as_deref().map(|b| format!(" branch={b}")))
                .unwrap_or_default();
            let summary = clip_review_line(&rv.summary, 140);
            body.push_str(&format!(
                "- #{} [{}|{}|R{}|age={}] from={}{}{}{}",
                rv.id, rv.kind, rv.requested_tier, rv.round, age, rv.author_peer, item_tag, merge_tag, target_info
            ));
            if !summary.is_empty() {
                body.push_str(&format!(" — {summary}"));
            }
            body.push('\n');
        }
        body.push_str(&format!(
            "\nInspect & claim: `peerswarm review show <id>` then `peerswarm review claim <id> --peer {}` (or `peerswarm review list --reviewer {} --status pending`).",
            peer_id, peer_id
        ));

        let send_res = mail::send_mail(
            ws,
            conn,
            SendMailInput {
                from_peer: crate::mail::SYSTEM_SENDER,
                to_target: peer_id,
                kind: "review",
                priority: "high",
                subject: &subject,
                body: &body,
                item_id: stale.first().and_then(|r| r.item_id),
                tier_hint: stale.first().map(|r| r.requested_tier.as_str()),
                thread_id: None,
                artifact_path: stale.first().and_then(|r| r.artifact_path.as_deref()),
                allow_nudge: true,
            },
        )?;
        if let Some(msg) = send_res.messages.first() {
            set_meta(conn, &cd_key, &now_s)?;
            let _ = log_event(
                conn,
                "review.pending_reminder",
                "operator",
                &format!("Reminded '{peer_id}' of {} stale pending peer review(s): {id_list}", stale.len()),
                Some(&serde_json::json!({
                    "reviewer": peer_id,
                    "mail_id": msg.id,
                    "review_ids": ids,
                })),
            );
            append_swarm_log(
                ws,
                "INFO",
                "review-reminder",
                &format!("Sent mail #{} to '{}' for stale pending reviews {}", msg.id, peer_id, id_list),
            );
            sent.push((peer_id.clone(), msg.id, ids));
        }
    }

    Ok(sent)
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pm::{self, CreateItemInput, UpdateItemInput};

    fn test_ws_and_db() -> (tempfile::TempDir, Workspace, Connection) {
        crate::tmux::enable_process_test_tmux_isolation();
        let tmp = tempfile::tempdir().unwrap();
        let toml = r#"
[project]
name = "revtest"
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
        (tmp, ws, conn)
    }

    fn set_status(conn: &Connection, id: i64, actor: &str, status: &str) {
        pm::update_item(
            conn,
            id,
            UpdateItemInput {
                title: None,
                body: None,
                status: Some(status),
                priority: None,
                tier: None,
                owner_peer: None,
                milestone: None,
                branch: None,
                worktree_path: None,
                labels: None,
                gh_issue_number: None,
                gh_pr_number: None,
                actor,
            },
        )
        .unwrap();
    }

    #[test]
    fn review_lifecycle_syncs_item_status_and_respects_parallel_reviews_and_merges() {
        let (_tmp, ws, conn) = test_ws_and_db();

        let ip = pm::create_item(
            &conn,
            CreateItemInput {
                title: "In-progress work",
                body: "",
                kind: "feature",
                priority: "p1",
                tier: "standard",
                milestone: None,
                parent_id: None,
                owner_peer: Some("claude"),
                created_by: "claude",
                labels: "",
                branch: None,
                gh_issue_number: None,
                gh_pr_number: None,
            },
        )
        .unwrap();
        set_status(&conn, ip.id, "claude", "in_progress");

        let blocked = pm::create_item(
            &conn,
            CreateItemInput {
                title: "Blocked work",
                body: "",
                kind: "feature",
                priority: "p1",
                tier: "standard",
                milestone: None,
                parent_id: None,
                owner_peer: Some("claude"),
                created_by: "claude",
                labels: "",
                branch: None,
                gh_issue_number: None,
                gh_pr_number: None,
            },
        )
        .unwrap();
        set_status(&conn, blocked.id, "claude", "blocked");

        // Requesting review on a blocked item must NOT overwrite blocked -> review.
        let req_blk = request_review(
            &ws,
            &conn,
            RequestReviewInput {
                kind: "design",
                author_peer: "claude",
                reviewer_spec: "codex",
                requested_tier: "standard",
                merge_id: None,
                item_id: Some(blocked.id),
                branch: None,
                base_sha: None,
                head_sha: None,
                artifact_path: None,
                summary: "RFC while blocked",
                send_mail: false,
                no_probe: true,
                engine: "peer",
            },
        )
        .unwrap();
        assert_eq!(pm::get_item(&conn, blocked.id).unwrap().status, "blocked");
        cancel_review(&conn, req_blk.reviews[0].id, "claude", Some("cleanup")).unwrap();
        assert_eq!(pm::get_item(&conn, blocked.id).unwrap().status, "blocked");

        // Requesting dual-peer review on an `in_progress` item moves it to `review`.
        let req = request_review(
            &ws,
            &conn,
            RequestReviewInput {
                kind: "design",
                author_peer: "claude",
                reviewer_spec: "all",
                requested_tier: "standard",
                merge_id: None,
                item_id: Some(ip.id),
                branch: Some("work/claude/demo"),
                base_sha: None,
                head_sha: None,
                artifact_path: None,
                summary: "Dual review",
                send_mail: false,
                no_probe: true,
                engine: "peer",
            },
        )
        .unwrap();
        assert_eq!(req.reviews.len(), 2);
        assert_eq!(pm::get_item(&conn, ip.id).unwrap().status, "review");

        // Closing the first review keeps the item in `review` while the second is still pending.
        submit_review(
            &ws,
            &conn,
            SubmitReviewInput {
                id: req.reviews[0].id,
                actor: &req.reviews[0].reviewer_peer,
                verdict: "changes_requested",
                actual_tier: Some("standard"),
                blockers_count: 1,
                important_count: 0,
                nits_count: 0,
                summary: "Fix bug",
                report_path: None,
                send_mail: false,
            },
        )
        .unwrap();
        assert_eq!(pm::get_item(&conn, ip.id).unwrap().status, "review");

        // Closing the last open review (with no open merge) moves the item back to `in_progress`.
        submit_review(
            &ws,
            &conn,
            SubmitReviewInput {
                id: req.reviews[1].id,
                actor: &req.reviews[1].reviewer_peer,
                verdict: "approved",
                actual_tier: Some("standard"),
                blockers_count: 0,
                important_count: 0,
                nits_count: 0,
                summary: "LGTM",
                report_path: None,
                send_mail: false,
            },
        )
        .unwrap();
        assert_eq!(pm::get_item(&conn, ip.id).unwrap().status, "in_progress");

        // Waiving or cancelling the sole open review also moves `review` -> `in_progress`.
        let req_waive = request_review(
            &ws,
            &conn,
            RequestReviewInput {
                kind: "code",
                author_peer: "claude",
                reviewer_spec: "codex",
                requested_tier: "standard",
                merge_id: None,
                item_id: Some(ip.id),
                branch: Some("work/claude/demo2"),
                base_sha: None,
                head_sha: None,
                artifact_path: None,
                summary: "Waive test",
                send_mail: false,
                no_probe: true,
                engine: "peer",
            },
        )
        .unwrap();
        assert_eq!(pm::get_item(&conn, ip.id).unwrap().status, "review");
        waive_review(
            &ws,
            &conn,
            WaiveReviewInput {
                id: req_waive.reviews[0].id,
                actor: "agy",
                reason: "superseded",
                tiebreak_by: None,
                operator_note: false,
                allow_blocker_waive: false,
                send_mail: false,
            },
        )
        .unwrap();
        assert_eq!(pm::get_item(&conn, ip.id).unwrap().status, "in_progress");

        let req_cancel = request_review(
            &ws,
            &conn,
            RequestReviewInput {
                kind: "code",
                author_peer: "claude",
                reviewer_spec: "codex",
                requested_tier: "standard",
                merge_id: None,
                item_id: Some(ip.id),
                branch: Some("work/claude/demo3"),
                base_sha: None,
                head_sha: None,
                artifact_path: None,
                summary: "Cancel test",
                send_mail: false,
                no_probe: true,
                engine: "peer",
            },
        )
        .unwrap();
        assert_eq!(pm::get_item(&conn, ip.id).unwrap().status, "review");
        cancel_review(&conn, req_cancel.reviews[0].id, "claude", Some("replaced")).unwrap();
        assert_eq!(pm::get_item(&conn, ip.id).unwrap().status, "in_progress");

        // When an open merge exists for the item, approving the review keeps item in `review`.
        let mg = merge::enqueue_merge_with_options(
            &conn,
            Some(ip.id),
            "work/claude/demo-merge",
            "dev",
            None,
            "claude",
            "standard",
            Some("codex"),
            true,
            "Ready to merge",
            None,
        )
        .unwrap();
        assert_eq!(pm::get_item(&conn, ip.id).unwrap().status, "review");
        let req_mg = request_review(
            &ws,
            &conn,
            RequestReviewInput {
                kind: "code",
                author_peer: "claude",
                reviewer_spec: "codex",
                requested_tier: "standard",
                merge_id: Some(mg.id),
                item_id: None,
                branch: None,
                base_sha: None,
                head_sha: None,
                artifact_path: None,
                summary: "Merge review",
                send_mail: false,
                no_probe: true,
                engine: "peer",
            },
        )
        .unwrap();
        submit_review(
            &ws,
            &conn,
            SubmitReviewInput {
                id: req_mg.reviews[0].id,
                actor: "codex",
                verdict: "approved",
                actual_tier: Some("standard"),
                blockers_count: 0,
                important_count: 0,
                nits_count: 0,
                summary: "Ship it",
                report_path: None,
                send_mail: false,
            },
        )
        .unwrap();
        assert_eq!(
            pm::get_item(&conn, ip.id).unwrap().status,
            "review",
            "item must stay in review while linked merge is still open/approved"
        );
    }

    #[test]
    fn list_reviews_for_dashboard_retains_reviews_for_review_status_items_past_cap() {
        let (_tmp, _ws, conn) = test_ws_and_db();
        let now = now_iso();
        let rev_item = pm::create_item(
            &conn,
            CreateItemInput {
                title: "Older review item",
                body: "",
                kind: "task",
                priority: "p0",
                tier: "standard",
                milestone: None,
                parent_id: None,
                owner_peer: Some("claude"),
                created_by: "claude",
                labels: "",
                branch: None,
                gh_issue_number: None,
                gh_pr_number: None,
            },
        )
        .unwrap();
        set_status(&conn, rev_item.id, "claude", "review");

        let other_item = pm::create_item(
            &conn,
            CreateItemInput {
                title: "Closed item with many reviews",
                body: "",
                kind: "task",
                priority: "p2",
                tier: "standard",
                milestone: None,
                parent_id: None,
                owner_peer: Some("codex"),
                created_by: "codex",
                labels: "",
                branch: None,
                gh_issue_number: None,
                gh_pr_number: None,
            },
        )
        .unwrap();
        set_status(&conn, other_item.id, "codex", "done");

        // Insert an older approved review on `rev_item`, an older pending review on `other_item`,
        // and 65 newer approved reviews on `other_item`.
        conn.execute(
            "INSERT INTO reviews (kind, item_id, author_peer, reviewer_peer, requested_tier, round, status, summary, created_at, updated_at)
             VALUES ('code', ?1, 'claude', 'codex', 'standard', 1, 'approved', 'old approved on review item', ?2, ?2)",
            params![rev_item.id, now],
        )
        .unwrap();
        let old_rev_id = conn.last_insert_rowid();

        conn.execute(
            "INSERT INTO reviews (kind, item_id, author_peer, reviewer_peer, requested_tier, round, status, summary, created_at, updated_at)
             VALUES ('code', ?1, 'codex', 'claude', 'standard', 1, 'pending', 'old still-open review', ?2, ?2)",
            params![other_item.id, now],
        )
        .unwrap();
        let old_pending_id = conn.last_insert_rowid();

        for round in 2..=66 {
            conn.execute(
                "INSERT INTO reviews (kind, item_id, author_peer, reviewer_peer, requested_tier, round, status, summary, created_at, updated_at)
                 VALUES ('code', ?1, 'codex', 'claude', 'standard', ?2, 'approved', 'filler', ?3, ?3)",
                params![other_item.id, round, now],
            )
            .unwrap();
        }

        let recent_only = list_reviews(
            &conn,
            &ReviewFilter {
                include_closed: true,
                limit: 60,
                ..Default::default()
            },
        )
        .unwrap();
        assert!(!recent_only.iter().any(|r| r.id == old_rev_id), "capped list drops old review");

        let dash = list_reviews_for_dashboard(&conn, 60).unwrap();
        assert_eq!(dash.len(), 62, "60 newest + 1 review-item review + 1 older pending review");
        assert!(dash.iter().any(|r| r.id == old_rev_id), "review for status=review item must be included");
        assert!(dash.iter().any(|r| r.id == old_pending_id), "older pending review must be included");
    }

    #[test]
    fn merge_enqueue_reuses_existing_review_and_skips_duplicate_for_pinned_range() {
        let tmp = tempfile::tempdir().unwrap();
        let toml = "[project]\nname = \"test\"\nstate_dir = \"peerswarm.state\"\nmaster = \"agy\"\n\n[peers.agy]\ncli = \"agy\"\nvendor = \"google\"\nmodel = \"gemini-4-neon-xhigh\"\n\n[peers.codex]\ncli = \"codex\"\nvendor = \"openai\"\nmodel = \"gpt-6.2-sol\"\n";
        std::fs::write(tmp.path().join("peerswarm.toml"), toml).unwrap();
        let ws = Workspace::load_from_root(tmp.path().to_path_buf()).unwrap();
        std::fs::create_dir_all(&ws.work_dir).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();
        let now = now_iso();

        // Case 1: Existing approved full-branch review (base_sha IS NULL) is reused & approves merge.
        let sha_full = "1111111111111111111111111111111111111111";
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, round, status, summary, created_at, updated_at)
             VALUES ('code', 'agy', 'codex', 'standard', 'work/agy/full', ?1, 1, 'approved', 'clean', ?2, ?2)",
            params![sha_full, now],
        )
        .unwrap();
        let full_rev_id = conn.last_insert_rowid();
        let m1 = merge::enqueue_merge_with_options(
            &conn, None, "work/agy/full", "dev", Some(sha_full), "agy", "standard", None, false, "full", None,
        )
        .unwrap();
        let res1 = attach_or_request_merge_review(
            &ws,
            &conn,
            RequestReviewInput {
                kind: "code",
                author_peer: "agy",
                reviewer_spec: "codex",
                requested_tier: "standard",
                merge_id: Some(m1.id),
                item_id: None,
                branch: Some("work/agy/full"),
                head_sha: Some(sha_full),
                base_sha: None,
                artifact_path: None,
                summary: "full",
                engine: "peer",
                send_mail: false,
                no_probe: true,
            },
        )
        .unwrap();
        assert!(res1.reused);
        assert_eq!(res1.review.as_ref().map(|r| r.id), Some(full_rev_id));
        assert_eq!(get_review(&conn, full_rev_id).unwrap().merge_id, Some(m1.id));
        let m1_after = merge::get_merge(&conn, m1.id).unwrap();
        assert_eq!(m1_after.status, "approved");
        assert_eq!(m1_after.reviewer_peer.as_deref(), Some("codex"));

        // Case 2: Existing approved pinned-range review (base_sha IS NOT NULL, like #805) skips
        // spawning duplicate #806 WITHOUT auto-approving the wider linked merge.
        let sha_pin = "34795a8fce2dd4b7aff072a55de143042b890382";
        let base_pin = "e72d1195a47a39294dc1a8d4842d563dabe598c1";
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, base_sha, round, status, summary, created_at, updated_at)
             VALUES ('code', 'agy', 'codex', 'standard', 'work/agy/pin', ?1, ?2, 1, 'approved', 'clean 2 files', ?3, ?3)",
            params![sha_pin, base_pin, now],
        )
        .unwrap();
        let pin_rev_id = conn.last_insert_rowid();
        let count_before: i64 = conn.query_row("SELECT COUNT(*) FROM reviews", [], |r| r.get(0)).unwrap();
        let m2 = merge::enqueue_merge_with_options(
            &conn, None, "work/agy/pin", "dev", Some(sha_pin), "agy", "standard", None, false, "pin", None,
        )
        .unwrap();
        let res2 = attach_or_request_merge_review(
            &ws,
            &conn,
            RequestReviewInput {
                kind: "code",
                author_peer: "agy",
                reviewer_spec: "codex",
                requested_tier: "standard",
                merge_id: Some(m2.id),
                item_id: None,
                branch: Some("work/agy/pin"),
                head_sha: Some(sha_pin),
                base_sha: None,
                artifact_path: None,
                summary: "pin",
                engine: "peer",
                send_mail: false,
                no_probe: true,
            },
        )
        .unwrap();
        let count_after: i64 = conn.query_row("SELECT COUNT(*) FROM reviews", [], |r| r.get(0)).unwrap();
        assert!(res2.reused);
        assert!(res2.review.is_none());
        assert_eq!(count_before, count_after, "must not spawn duplicate review #806");
        assert_eq!(get_review(&conn, pin_rev_id).unwrap().merge_id, None, "range-limited review stays unlinked");
        let m2_after = merge::get_merge(&conn, m2.id).unwrap();
        assert_eq!(m2_after.status, "pending", "range-limited verdict must never auto-approve wider merge");
        assert_eq!(m2_after.reviewer_peer.as_deref(), Some("codex"));
        assert!(res2.warnings.iter().any(|w| w.contains("pinned-range")));

        // Case 3: Unreviewed SHA still creates a normal new review.
        let sha_new = "2222222222222222222222222222222222222222";
        let m3 = merge::enqueue_merge_with_options(
            &conn, None, "work/agy/new", "dev", Some(sha_new), "agy", "standard", None, false, "new", None,
        )
        .unwrap();
        let res3 = attach_or_request_merge_review(
            &ws,
            &conn,
            RequestReviewInput {
                kind: "code",
                author_peer: "agy",
                reviewer_spec: "codex",
                requested_tier: "standard",
                merge_id: Some(m3.id),
                item_id: None,
                branch: Some("work/agy/new"),
                head_sha: Some(sha_new),
                base_sha: None,
                artifact_path: None,
                summary: "new",
                engine: "peer",
                send_mail: false,
                no_probe: true,
            },
        )
        .unwrap();
        assert!(!res3.reused);
        assert!(res3.review.is_some());

        // Case 4 (N2): Abbreviated 10-char `--sha` reuses the existing full-40-hex review.
        let new_rev_id = res3.review.as_ref().unwrap().id;
        let m4 = merge::enqueue_merge_with_options(
            &conn, None, "work/agy/new", "dev", Some(&sha_new[..10]), "agy", "standard", None, false, "abbrev reuse", None,
        )
        .unwrap();
        let res4 = attach_or_request_merge_review(
            &ws,
            &conn,
            RequestReviewInput {
                kind: "code",
                author_peer: "agy",
                reviewer_spec: "codex",
                requested_tier: "standard",
                merge_id: Some(m4.id),
                item_id: None,
                branch: Some("work/agy/new"),
                head_sha: Some(&sha_new[..10]),
                base_sha: None,
                artifact_path: None,
                summary: "abbrev reuse",
                engine: "peer",
                send_mail: false,
                no_probe: true,
            },
        )
        .unwrap();
        assert!(res4.reused, "N2: abbreviated 10-char SHA must reuse existing 40-hex review");
        assert_eq!(res4.review.as_ref().map(|r| r.id), Some(new_rev_id));
        assert_eq!(merge::get_merge(&conn, m4.id).unwrap().head_sha.as_deref(), Some(sha_new));
    }

    #[test]
    fn pending_peer_review_footer_and_stale_reminder_watchdog_cover_missed_reviews() {
        let (_tmp, ws, conn) = test_ws_and_db();
        let now = Utc::now();
        let t_30m_ago = (now - chrono::Duration::minutes(30))
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let t_5m_ago = (now - chrono::Duration::minutes(5))
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

        conn.execute(
            "UPDATE peers SET desired_state = 'running', schedule_state = 'active', status = 'idle', breaker_state = 'closed'",
            [],
        )
        .unwrap();

        // 1. Stale unclaimed premium design review (#1) created 30m ago with NO mail (e.g. --no-mail).
        conn.execute(
            "INSERT INTO reviews (id, kind, item_id, author_peer, reviewer_peer, requested_tier, round, status, review_engine, summary, created_at, updated_at)
             VALUES (101, 'design', NULL, 'codex', 'claude', 'premium', 1, 'pending', 'peer', 'RFC #670 placement redesign', ?1, ?1)",
            params![t_30m_ago],
        )
        .unwrap();
        // 2. Fresh standard code review (#102) created 5m ago -> not yet stale (<20m), still listed in footer!
        conn.execute(
            "INSERT INTO reviews (id, kind, item_id, author_peer, reviewer_peer, requested_tier, round, status, review_engine, summary, created_at, updated_at)
             VALUES (102, 'code', NULL, 'codex', 'claude', 'standard', 1, 'pending', 'peer', 'Fresh standard diff', ?1, ?1)",
            params![t_5m_ago],
        )
        .unwrap();
        // 3. OCR-engine pending review (#103) -> must be excluded from both peer footer and reminders!
        conn.execute(
            "INSERT INTO reviews (id, kind, item_id, author_peer, reviewer_peer, requested_tier, round, status, review_engine, ocr_status, summary, created_at, updated_at)
             VALUES (103, 'code', NULL, 'codex', 'claude', 'standard', 1, 'pending', 'ocr', 'queued', 'OCR review', ?1, ?1)",
            params![t_30m_ago],
        )
        .unwrap();

        let pending = list_pending_peer_reviews_for_reviewer(&conn, "claude").unwrap();
        let ids: Vec<i64> = pending.iter().map(|r| r.id).collect();
        assert_eq!(ids, vec![101, 102], "OCR review #103 must be excluded and design #101 ordered first");
        let footer = format_pending_peer_reviews_footer("claude", &pending, now).unwrap();
        assert!(footer.contains("#101 [design|premium|R1|age=30m]"), "{footer}");
        assert!(footer.contains("#102 [code|standard|R1|age=5m]"), "{footer}");
        assert!(!footer.contains("#103"), "{footer}");

        // Stale reminder fires ONCE for #101 only (not fresh #102, not OCR #103).
        let sent = evaluate_pending_review_reminders_at(&ws, &conn, now).unwrap();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].0, "claude");
        assert_eq!(sent[0].2, vec![101]);

        // Cooldown (45m) prevents immediate re-reminding.
        assert!(
            evaluate_pending_review_reminders_at(&ws, &conn, now + chrono::Duration::minutes(20))
                .unwrap()
                .is_empty()
        );

        // Keep test peer marked idle (isolated test tmux has no live pane, so send_mail's nudge check
        // updates status='dead' after firing). Even after 50m, if reminder mail is STILL unread in
        // Claude's inbox, #101 is NOT duplicated, while #102 (now 55m old with no unread mail) IS reminded!
        conn.execute("UPDATE peers SET status = 'idle', breaker_state = 'closed' WHERE id = 'claude'", [])
            .unwrap();
        let sent2 = evaluate_pending_review_reminders_at(&ws, &conn, now + chrono::Duration::minutes(50)).unwrap();
        assert_eq!(sent2.len(), 1);
        assert_eq!(sent2[0].2, vec![102], "still-unread #101 must not duplicate; newly stale #102 must remind");

        // Once Claude claims #101 and #102, pending list becomes empty.
        claim_review(&conn, 101, "claude").unwrap();
        claim_review(&conn, 102, "claude").unwrap();
        assert!(list_pending_peer_reviews_for_reviewer(&conn, "claude").unwrap().is_empty());
    }

    #[test]
    fn r3_i1_and_n1_sha_matching_submit_guards_and_unverified_notice_preservation() {
        let c1 = "1111111111111111111111111111111111111111";
        let c2 = "2222222222222222222222222222222222222222";

        // 1. Unit checks for `review_sha_matches_merge`.
        assert!(review_sha_matches_merge(Some(c1), Some(c1)));
        assert!(review_sha_matches_merge(Some(&c1.to_ascii_uppercase()), Some(c1)));
        assert!(review_sha_matches_merge(Some(&c1[..10]), Some(c1)));
        assert!(review_sha_matches_merge(Some(c1), Some(&c1[..10])));
        assert!(review_sha_matches_merge(None, Some(c2)));
        assert!(review_sha_matches_merge(Some(c1), None));
        assert!(review_sha_matches_merge(Some(""), Some(c2)));
        assert!(review_sha_matches_merge(None, None));
        assert!(!review_sha_matches_merge(Some(c1), Some(c2)));
        assert!(!review_sha_matches_merge(Some(&c1[..3]), Some(c1)));
        assert!(!review_sha_matches_merge(Some("not-hex"), Some(c1)));

        let (_tmp, ws, conn) = test_ws_and_db();
        let now = now_iso();

        // 2. R3-N1: submitting a verdict summary preserves `Target not verified:` without doubling.
        let unverified_banner = format_unverified_target_line("remote fetch timed out");
        let initial_summary = format!("{unverified_banner}\nInitial author context");
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, round, status, summary, created_at, updated_at)
             VALUES ('code', 'claude', 'codex', 'standard', 'work/claude/r3-n1', 'deadbeef01', 1, 'pending', ?1, ?2, ?2)",
            params![initial_summary, now],
        )
        .unwrap();
        let unverified_id = conn.last_insert_rowid();

        // Empty submit summary preserves existing banner + summary verbatim.
        let r_empty = submit_review(
            &ws,
            &conn,
            SubmitReviewInput {
                id: unverified_id,
                actor: "codex",
                verdict: "commented",
                actual_tier: Some("standard"),
                blockers_count: 0,
                important_count: 0,
                nits_count: 0,
                summary: "",
                report_path: None,
                send_mail: false,
            },
        )
        .unwrap();
        assert_eq!(r_empty.summary, initial_summary);

        // Non-empty submit summary replaces body while preserving `Target not verified:` prefix.
        let r_sub = submit_review(
            &ws,
            &conn,
            SubmitReviewInput {
                id: unverified_id,
                actor: "codex",
                verdict: "approved",
                actual_tier: Some("standard"),
                blockers_count: 0,
                important_count: 0,
                nits_count: 0,
                summary: "Fetched manually and verified diff",
                report_path: None,
                send_mail: false,
            },
        )
        .unwrap();
        let (preserved_banner, preserved_body) = split_unverified_target_note(&r_sub.summary);
        assert_eq!(preserved_banner, Some(unverified_banner.as_str()));
        assert_eq!(preserved_body, "Fetched manually and verified diff");

        // Re-submitting (even echoing the banner) never duplicates `Target not verified:`.
        let r_resub = submit_review(
            &ws,
            &conn,
            SubmitReviewInput {
                id: unverified_id,
                actor: "codex",
                verdict: "approved",
                actual_tier: Some("standard"),
                blockers_count: 0,
                important_count: 0,
                nits_count: 0,
                summary: &format!("{unverified_banner}\nAmended note"),
                report_path: None,
                send_mail: false,
            },
        )
        .unwrap();
        assert_eq!(
            r_resub.summary.matches(UNVERIFIED_TARGET_PREFIX).count(),
            1,
            "unverified prefix must never be duplicated: {}",
            r_resub.summary
        );
        assert!(r_resub.summary.ends_with("Amended note"));

        // 3. R3-I1: empty review SHA or empty merge SHA still approves cleanly on submit;
        //    mismatched SHA on submit/waive does NOT promote; changes_requested on approved
        //    same-SHA merge demotes to pending (while stale SHA changes_requested does not).
        let mg_empty = merge::enqueue_merge_with_options(
            &conn, None, "work/claude/empty-sha", "dev", None, "claude", "standard", Some("codex"), false, "no sha", None,
        )
        .unwrap();
        conn.execute(
            "INSERT INTO reviews (kind, merge_id, author_peer, reviewer_peer, requested_tier, branch, head_sha, round, status, summary, created_at, updated_at)
             VALUES ('code', ?1, 'claude', 'codex', 'standard', 'work/claude/empty-sha', ?2, 1, 'pending', 'r1', ?3, ?3)",
            params![mg_empty.id, c1, now],
        )
        .unwrap();
        let rev_empty_mg = conn.last_insert_rowid();
        submit_review(
            &ws,
            &conn,
            SubmitReviewInput {
                id: rev_empty_mg,
                actor: "codex",
                verdict: "approved",
                actual_tier: Some("standard"),
                blockers_count: 0,
                important_count: 0,
                nits_count: 0,
                summary: "LGTM",
                report_path: None,
                send_mail: false,
            },
        )
        .unwrap();
        assert_eq!(merge::get_merge(&conn, mg_empty.id).unwrap().status, "approved");

        let mg_mismatch = merge::enqueue_merge_with_options(
            &conn, None, "work/claude/mismatch", "dev", Some(c2), "claude", "standard", Some("codex"), false, "at c2", None,
        )
        .unwrap();
        conn.execute(
            "INSERT INTO reviews (kind, merge_id, author_peer, reviewer_peer, requested_tier, branch, head_sha, round, status, summary, created_at, updated_at)
             VALUES ('code', ?1, 'claude', 'codex', 'standard', 'work/claude/mismatch', ?2, 1, 'pending', 'stale c1', ?3, ?3)",
            params![mg_mismatch.id, c1, now],
        )
        .unwrap();
        let stale_rev_id = conn.last_insert_rowid();
        waive_review(
            &ws,
            &conn,
            WaiveReviewInput {
                id: stale_rev_id,
                actor: "agy",
                reason: "old commit",
                tiebreak_by: None,
                operator_note: false,
                allow_blocker_waive: false,
                send_mail: false,
            },
        )
        .unwrap();
        assert_eq!(
            merge::get_merge(&conn, mg_mismatch.id).unwrap().status,
            "pending",
            "waiving a stale c1 review must not approve a merge at c2"
        );

        // Approve merge at c2, then verify stale c1 changes_requested does NOT demote it,
        // while same-SHA c2 changes_requested DOES demote it back to pending.
        merge::set_merge_status(&conn, mg_mismatch.id, "approved", "codex", Some("approved c2"), None, None).unwrap();
        conn.execute(
            "INSERT INTO reviews (kind, merge_id, author_peer, reviewer_peer, requested_tier, branch, head_sha, round, status, summary, created_at, updated_at)
             VALUES ('code', ?1, 'claude', 'codex', 'standard', 'work/claude/mismatch', ?2, 2, 'pending', 'stale c1 cr', ?3, ?3)",
            params![mg_mismatch.id, c1, now],
        )
        .unwrap();
        let stale_cr_id = conn.last_insert_rowid();
        submit_review(
            &ws,
            &conn,
            SubmitReviewInput {
                id: stale_cr_id,
                actor: "codex",
                verdict: "changes_requested",
                actual_tier: Some("standard"),
                blockers_count: 1,
                important_count: 0,
                nits_count: 0,
                summary: "old c1 finding",
                report_path: None,
                send_mail: false,
            },
        )
        .unwrap();
        assert_eq!(merge::get_merge(&conn, mg_mismatch.id).unwrap().status, "approved");

        conn.execute(
            "INSERT INTO reviews (kind, merge_id, author_peer, reviewer_peer, requested_tier, branch, head_sha, round, status, summary, created_at, updated_at)
             VALUES ('code', ?1, 'claude', 'codex', 'standard', 'work/claude/mismatch', ?2, 3, 'pending', 'c2 cr', ?3, ?3)",
            params![mg_mismatch.id, c2, now],
        )
        .unwrap();
        let c2_cr_id = conn.last_insert_rowid();
        submit_review(
            &ws,
            &conn,
            SubmitReviewInput {
                id: c2_cr_id,
                actor: "codex",
                verdict: "changes_requested",
                actual_tier: Some("standard"),
                blockers_count: 0,
                important_count: 1,
                nits_count: 0,
                summary: "c2 needs a fix",
                report_path: None,
                send_mail: false,
            },
        )
        .unwrap();
        assert_eq!(
            merge::get_merge(&conn, mg_mismatch.id).unwrap().status,
            "pending",
            "changes_requested on approved same-SHA merge must demote it back to pending"
        );
    }
}
