use crate::config::Workspace;
use crate::db::{append_swarm_log, get_meta, log_event, set_meta};
use crate::mail::{self, SendMailInput};
use crate::merge;
use crate::models::{now_iso, MergeEntry, ReviewRecord};
use crate::schedule;
use anyhow::{bail, Result};
use chrono::{DateTime, Utc};
use rusqlite::{params, Connection, OptionalExtension};
use serde::Serialize;
use std::collections::{HashMap, HashSet};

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
const UNVERIFIED_TARGET_SUFFIX: &str = "; fetch before reviewing.";

fn format_unverified_target_line(reason: &str) -> String {
    let single_line = reason.split_whitespace().collect::<Vec<_>>().join(" ");
    format!("{UNVERIFIED_TARGET_PREFIX}{single_line}{UNVERIFIED_TARGET_SUFFIX}")
}

pub fn split_unverified_target_note(summary: &str) -> (Option<&str>, &str) {
    let (first, rest) = summary.split_once('\n').unwrap_or((summary, ""));
    if first.starts_with(UNVERIFIED_TARGET_PREFIX) && first.ends_with(UNVERIFIED_TARGET_SUFFIX) {
        (Some(first), rest)
    } else {
        (None, summary)
    }
}

// Request text can itself contain a pasted preflight warning. Only a
// separately prepended warning describes the current target.
pub fn review_target_note(rec: &ReviewRecord) -> (Option<&str>, &str) {
    if rec.request_summary.as_deref().map(str::trim) == Some(rec.summary.trim()) {
        (None, &rec.summary)
    } else {
        split_unverified_target_note(&rec.summary)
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
    branch: Option<&str>,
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
    let merge_repo_hint = branch.and_then(|b| crate::ocr::parse_branch_repo_and_name(b).0);
    let is_abbrev_hex = (4..40).contains(&sha.len()) && sha.bytes().all(|b| b.is_ascii_hexdigit());
    let rows: Vec<ReviewRecord> = if is_abbrev_hex {
        let mut stmt = conn.prepare(
            "SELECT id, kind, merge_id, item_id, author_peer, reviewer_peer,
                    requested_tier, actual_tier, branch, head_sha, artifact_path,
                    round, status, blockers_count, important_count, nits_count,
                    summary, report_path, waived_by, waive_reason,
                    COALESCE(review_engine, 'peer'), ocr_status, ocr_model, ocr_effort,
                    ocr_error, ocr_started_at, ocr_finished_at, ocr_tokens,
                    created_at, updated_at, base_sha, request_summary
             FROM reviews
             WHERE kind = 'code'
               AND head_sha IS NOT NULL
               AND LOWER(head_sha) LIKE LOWER(?1) || '%'
               AND status IN ('approved', 'waived', 'pending', 'in_progress')
             ORDER BY
               CASE
                 WHEN status IN ('approved', 'waived') AND base_sha IS NULL THEN 0
                 WHEN status IN ('pending', 'in_progress') AND base_sha IS NULL THEN 1
                 WHEN status IN ('approved', 'waived') AND base_sha IS NOT NULL THEN 2
                 ELSE 3
               END,
               id DESC",
        )?;
        let matched: Vec<ReviewRecord> = stmt
            .query_map(params![sha], map_review)?
            .filter_map(|r| r.ok())
            .collect();
        // Only allow prefix reuse when unambiguous across all recorded review/merge SHAs.
        let mut distinct = HashSet::new();
        for rv in &matched {
            if let Some(h) = rv.head_sha.as_deref() {
                distinct.insert(h.to_ascii_lowercase());
            }
        }
        if distinct.len() > 1 || (!is_sha40(sha) && is_hex_prefix_ambiguous_in_db(conn, sha, &[])?) {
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
                    created_at, updated_at, base_sha, request_summary
             FROM reviews
             WHERE kind = 'code'
               AND LOWER(head_sha) = LOWER(?1)
               AND status IN ('approved', 'waived', 'pending', 'in_progress')
             ORDER BY
               CASE
                 WHEN status IN ('approved', 'waived') AND base_sha IS NULL THEN 0
                 WHEN status IN ('pending', 'in_progress') AND base_sha IS NULL THEN 1
                 WHEN status IN ('approved', 'waived') AND base_sha IS NOT NULL THEN 2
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
        .filter(|rv| {
            let rev_repo_hint = rv
                .branch
                .as_deref()
                .and_then(|b| crate::ocr::parse_branch_repo_and_name(b).0);
            crate::ocr::repo_hints_compatible(
                Some(ws),
                merge_repo_hint.as_deref(),
                rev_repo_hint.as_deref(),
            )
        })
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
        .find(|rv| rv.base_sha.is_none() || matches!(rv.status.as_str(), "approved" | "waived")))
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
            .map(|sha| {
                find_reusable_merge_review(ws, conn, author_peer, reviewer_spec, raw_branch, sha)
            })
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
/// - Approved/waived full-branch review (`base_sha IS NULL`): attach & mark merge `approved`.
/// - Open full-branch review (`base_sha IS NULL`, `pending`/`in_progress`): attach without duplicating.
/// - Approved/waived pinned-range review (`base_sha IS NOT NULL`) that covers the full merge
///   (either chained onto an earlier approved review or verified in git with `base_sha <= merge-base`):
///   record `merges.reviewer_peer` and mark merge `approved` (keeping the range-limited review's
///   `merge_id = NULL` to preserve explicit range scope invariants).
/// - Range-limited pinned-range review that does NOT cover the wider merge: record
///   `merges.reviewer_peer` and leave the merge `pending` while skipping an accidental duplicate
///   `base_sha = NULL` review; operators can still call `review request --merge` explicitly if they
///   want a full-branch review.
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
            let mg_before = merge::get_merge(conn, mid)?;
            let existing = if matches!(mg_before.status.as_str(), "merged" | "rejected") {
                None
            } else {
                find_reusable_merge_review(
                    ws,
                    conn,
                    input.author_peer,
                    input.reviewer_spec,
                    input.branch,
                    sha,
                )?
            };
            if let Some(existing) = existing {
                if let Some(live_sha) = mg_before
                    .head_sha
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    if !shas_match_loose(live_sha, sha) {
                        bail!(
                            "merge #{mid} head_sha moved to {} (expected {}); refusing stale review reuse",
                            short_sha(live_sha),
                            short_sha(sha)
                        );
                    }
                }
                let now = now_iso();
                let canonical_sha = existing.head_sha.as_deref().unwrap_or(sha);
                let short_head = short_sha(canonical_sha);
                if existing.base_sha.is_none() {
                    let promote_note = if matches!(existing.status.as_str(), "approved" | "waived")
                        && matches!(mg_before.status.as_str(), "pending" | "testing")
                    {
                        Some(if existing.status == "waived" {
                            format!(
                                "Reused waived code review #{} (reviewer={}, waived_by={})",
                                existing.id,
                                existing.reviewer_peer,
                                existing.waived_by.as_deref().unwrap_or("-")
                            )
                        } else {
                            format!(
                                "Reused approved code review #{} by {} (B={} I={} N={})",
                                existing.id,
                                existing.reviewer_peer,
                                existing.blockers_count,
                                existing.important_count,
                                existing.nits_count
                            )
                        })
                    } else {
                        None
                    };
                    #[cfg(test)]
                    run_test_before_link_write_tx_hook(conn);
                    let updated = {
                        let tx = merge::WriteTx::begin(conn)?;
                        if !revalidate_merge_and_reviews_in_tx(
                            conn,
                            &mg_before,
                            std::slice::from_ref(&existing),
                            None,
                        )? {
                            bail!(
                                "concurrent modification detected while reusing code review #{} for merge #{mid}; retry",
                                existing.id
                            );
                        }
                        if existing.merge_id.is_none() {
                            conn.execute(
                                "UPDATE reviews SET merge_id = ?1, updated_at = ?2 WHERE id = ?3 AND merge_id IS NULL",
                                params![mid, now, existing.id],
                            )?;
                        }
                        conn.execute(
                            "UPDATE merges SET reviewer_peer = ?1, head_sha = COALESCE(?2, head_sha), updated_at = ?3 WHERE id = ?4",
                            params![existing.reviewer_peer, existing.head_sha.as_deref(), now, mid],
                        )?;
                        if let Some(ref note) = promote_note {
                            let existing_mg = merge::apply_merge_status_in_tx(
                                conn,
                                mid,
                                "approved",
                                Some(note),
                                None,
                                None,
                                &now,
                            )?;
                            merge::log_merge_status_event(
                                conn,
                                &existing_mg,
                                "approved",
                                &existing.reviewer_peer,
                                None,
                                None,
                                &now,
                            )?;
                        }
                        let updated = get_review(conn, existing.id)?;
                        log_event(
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
                        )?;
                        tx.commit()?;
                        updated
                    };
                    let warn = if matches!(updated.status.as_str(), "approved" | "waived") {
                        format!(
                            "Reused already-{} code review #{} ({}) for {short_head} instead of spawning a duplicate.",
                            updated.status, updated.id, updated.reviewer_peer
                        )
                    } else {
                        format!(
                            "Attached existing in-flight code review #{} ({}, status={}) for {short_head} instead of spawning a duplicate.",
                            updated.id, updated.reviewer_peer, updated.status
                        )
                    };
                    preflight_warnings.push(warn);
                    return Ok(MergeEnqueueReviewResult {
                        review: Some(updated),
                        reused: true,
                        warnings: preflight_warnings,
                    });
                } else {
                    // Approved/waived pinned-range review (`base_sha IS NOT NULL`):
                    // Evaluate coverage BEFORE mutating `merges`, and attribute approval to the
                    // exact covering review identified by `eval.review_id` (not `existing` when
                    // `existing` only covered a partial range and another review supplied coverage).
                    let eval =
                        evaluate_merge_approval_for_sha(Some(ws), conn, &mg_before, Some(sha))?;
                    if eval.approved {
                        if let Some(covering_id) = eval.review_id {
                            let covering = match eval
                                .chain_reviews
                                .iter()
                                .find(|r| r.id == covering_id)
                            {
                                Some(r) => r.clone(),
                                None => get_review(conn, covering_id)?,
                            };
                            if input.author_peer == "operator"
                                || covering.reviewer_peer != input.author_peer
                            {
                                let mut expected_reviews = eval.chain_reviews.clone();
                                if !expected_reviews.iter().any(|r| r.id == covering.id) {
                                    expected_reviews.push(covering.clone());
                                }
                                let canonical_merge_sha: Option<&str> = eval
                                    .merge_sha
                                    .as_deref()
                                    .filter(|s| is_sha40(s))
                                    .or_else(|| {
                                        if eval.kind == Some(MergeApprovalKind::ExactSha) {
                                            covering.head_sha.as_deref().filter(|s| is_sha40(s))
                                        } else {
                                            None
                                        }
                                    })
                                    .or_else(|| is_sha40(sha).then_some(sha));
                                let note = format!(
                                    "Reused {} code review #{} by {} ({})",
                                    covering.status,
                                    covering.id,
                                    covering.reviewer_peer,
                                    eval.state_label
                                );
                                #[cfg(test)]
                                run_test_before_link_write_tx_hook(conn);
                                let (updated_covering, covering_sha) = {
                                    let tx = merge::WriteTx::begin(conn)?;
                                    if !revalidate_merge_and_reviews_in_tx(
                                        conn,
                                        &mg_before,
                                        &expected_reviews,
                                        Some(&eval),
                                    )? {
                                        bail!(
                                            "concurrent modification detected while reusing covering code review #{} for merge #{mid}; retry",
                                            covering.id
                                        );
                                    }
                                    if covering.base_sha.is_none() && covering.merge_id.is_none() {
                                        conn.execute(
                                            "UPDATE reviews SET merge_id = ?1, updated_at = ?2 WHERE id = ?3 AND merge_id IS NULL",
                                            params![mid, now, covering.id],
                                        )?;
                                    }
                                    if let Some(base_rev_id) = eval.base_review_id {
                                        let base_rv = get_review(conn, base_rev_id)?;
                                        if can_link_base_review(&base_rv) {
                                            conn.execute(
                                                "UPDATE reviews SET merge_id = ?1, updated_at = ?2 WHERE id = ?3 AND merge_id IS NULL",
                                                params![mid, now, base_rv.id],
                                            )?;
                                        }
                                    }
                                    conn.execute(
                                        "UPDATE merges SET reviewer_peer = ?1, head_sha = COALESCE(?2, head_sha), updated_at = ?3 WHERE id = ?4",
                                        params![
                                            covering.reviewer_peer,
                                            canonical_merge_sha,
                                            now,
                                            mid
                                        ],
                                    )?;
                                    if matches!(mg_before.status.as_str(), "pending" | "testing") {
                                        let existing_mg = merge::apply_merge_status_in_tx(
                                            conn,
                                            mid,
                                            "approved",
                                            Some(&note),
                                            None,
                                            None,
                                            &now,
                                        )?;
                                        merge::log_merge_status_event(
                                            conn,
                                            &existing_mg,
                                            "approved",
                                            &covering.reviewer_peer,
                                            None,
                                            None,
                                            &now,
                                        )?;
                                    }
                                    let updated_covering = get_review(conn, covering.id)?;
                                    let covering_sha = eval
                                        .merge_sha
                                        .as_deref()
                                        .or(updated_covering.head_sha.as_deref())
                                        .unwrap_or(sha)
                                        .to_string();
                                    let covering_short_head = short_sha(&covering_sha);
                                    let mut details = serde_json::json!({
                                        "merge_id": mid,
                                        "review_id": updated_covering.id,
                                        "reviewer": updated_covering.reviewer_peer,
                                        "status": updated_covering.status,
                                        "head_sha": &covering_sha,
                                        "base_review_id": eval.base_review_id,
                                    });
                                    if updated_covering.id != existing.id {
                                        details["matched_pinned_review_id"] =
                                            serde_json::json!(existing.id);
                                    }
                                    log_event(
                                        conn,
                                        "merge.review_reused",
                                        input.author_peer,
                                        &format!(
                                            "Merge #{mid} reused covering review #{} ({}) for {covering_short_head}",
                                            updated_covering.id, updated_covering.reviewer_peer
                                        ),
                                        Some(&details),
                                    )?;
                                    tx.commit()?;
                                    (updated_covering, covering_sha)
                                };
                                let covering_short_head = short_sha(&covering_sha);
                                let warn = format!(
                                    "Reused {} code review #{} ({}) covering {covering_short_head} ({}) instead of spawning a duplicate.",
                                    updated_covering.status,
                                    updated_covering.id,
                                    updated_covering.reviewer_peer,
                                    eval.state_label
                                );
                                preflight_warnings.push(warn);
                                return Ok(MergeEnqueueReviewResult {
                                    review: Some(updated_covering),
                                    reused: true,
                                    warnings: preflight_warnings,
                                });
                            }
                        }
                    }

                    // Range-limited pinned-range review (e.g. #805) that does NOT cover the
                    // wider merge: never auto-approve a wider linked merge from a range-limited
                    // verdict, and do not spawn an accidental duplicate `base_sha = NULL` OCR run.
                    let base = existing.base_sha.as_deref().unwrap_or("");
                    let short_base = short_sha(base);
                    #[cfg(test)]
                    run_test_before_link_write_tx_hook(conn);
                    {
                        let tx = merge::WriteTx::begin(conn)?;
                        if !revalidate_merge_and_reviews_in_tx(
                            conn,
                            &mg_before,
                            std::slice::from_ref(&existing),
                            None,
                        )? {
                            bail!(
                                "concurrent modification detected while recording pinned-range review #{} on merge #{mid}; retry",
                                existing.id
                            );
                        }
                        conn.execute(
                            "UPDATE merges SET reviewer_peer = ?1, head_sha = COALESCE(?2, head_sha), updated_at = ?3 WHERE id = ?4",
                            params![existing.reviewer_peer, existing.head_sha.as_deref(), now, mid],
                        )?;
                        log_event(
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
                        )?;
                        tx.commit()?;
                    }
                    let warn = format!(
                        "Existing approved pinned-range code review #{} ({short_base}..{short_head}) already covers {short_head}; skipping duplicate full-branch review on merge enqueue (merge #{mid} remains pending). Run `peerswarm review request --merge {mid} --to {}` if you explicitly need a full-branch review.",
                        existing.id, existing.reviewer_peer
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
                created_at, updated_at, base_sha, request_summary
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, 'pending', ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?17, ?18, ?19)",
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
                input.summary,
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

pub(crate) fn redact_review_summaries(reviews: &mut [ReviewRecord], literals: &[String]) {
    for rv in reviews {
        if let Some(request) = &mut rv.request_summary {
            *request = crate::sessions::redact_secrets_with_literals(request, literals);
        }
        rv.summary = crate::sessions::redact_secrets_with_literals(&rv.summary, literals);
    }
}

// The legacy summary mirrors the request until a verdict replaces it.
// Keep the target warning separate so it appears only once.
pub fn review_summaries(rec: &ReviewRecord) -> String {
    let (warning, summary) = review_target_note(rec);
    let mut lines = Vec::new();
    if let Some(line) = warning {
        lines.push(line.to_string());
    }
    let request = rec.request_summary.as_deref().unwrap_or("");
    if !request.trim().is_empty() {
        lines.push(format!("Request: {request}"));
    }
    if !summary.trim().is_empty() && summary.trim() != request.trim() {
        lines.push(format!("Summary: {summary}"));
    }
    lines.join("\n")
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
    let (unverified_line, _) = review_target_note(rec);
    let sha_display = match (rec.head_sha.as_deref(), unverified_line.is_some()) {
        (Some(sha), true) => format!("{sha} [unverified]"),
        (Some(sha), false) => sha.to_string(),
        (None, _) => "-".to_string(),
    };
    let body = if rec.kind == "design" {
        format!(
            "Cross-vendor design review requested by {} (suggested tier: {}).\n{}{}\n\nGuidance: Delegate the core RFC critique to a fresh read-only subagent (tier at your discretion; {} suggested), then inspect/synthesize before replying in one pass: (1) top 1-3 risks/blind spots, (2) simpler/faster alternative if any, (3) verdict.\nSubmit via: `peerswarm review submit {} --peer {} --verdict approved|changes_requested|commented --blockers 0 --important <N> --nits <N> --summary \"...\"`",
            rec.author_peer,
            rec.requested_tier,
            rec.artifact_path
                .as_deref()
                .map(|a| format!("RFC artifact: {a}\n"))
                .unwrap_or_default(),
            review_summaries(rec),
            rec.requested_tier,
            rec.id,
            rec.reviewer_peer
        )
    } else {
        format!(
            "{}Cross-vendor code review requested by {} (suggested tier: {}, round R{}).\nBranch: {} (sha: {})\n{}{}\n\nGuidance: Prioritize ahead of new feature work. Delegate the core diff audit to a fresh read-only subagent (choose fast/standard/premium at your discretion; {} suggested) to keep coordinator context clean; inspect code directly as needed when synthesizing findings.\nTag findings [BLOCKER], [IMPORTANT], or [NIT].\nSubmit via: `peerswarm review submit {} --peer {} --verdict approved|changes_requested --blockers <N> --important <N> --nits <N> --summary \"...\"`",
            fallback_banner,
            rec.author_peer,
            rec.requested_tier,
            rec.round,
            rec.branch.as_deref().unwrap_or("-"),
            sha_display,
            rec.artifact_path
                .as_deref()
                .map(|a| format!("Report/brief artifact: {a}\n"))
                .unwrap_or_default(),
            review_summaries(rec),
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

    let (existing_unverified_line, _) = review_target_note(&existing);
    let submitted_summary = if input.summary.is_empty() {
        String::new()
    } else if let Some(unverified_line) = existing_unverified_line {
        // R3-N1: preserve request-time unverified-target provenance when submitting a verdict
        // summary, without duplicating the line if the caller echoed it.
        let incoming_body = match split_unverified_target_note(input.summary) {
            (Some(line), rest) if line == unverified_line => rest,
            _ => input.summary,
        };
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

    // Synchronize linked (or auto-matched open) merge entries when a code review completes.
    let mut effective_merge_id = existing.merge_id;
    let mut approved_merge_for_mail: Option<i64> = None;
    if existing.kind == "code" {
        if let Some(mid) = existing.merge_id {
            if let Ok(mg) = merge::get_merge(conn, mid) {
                let sha_matches = review_sha_matches_merge(
                    existing.head_sha.as_deref(),
                    mg.head_sha.as_deref(),
                );
                if verdict == "approved" {
                    let eval = evaluate_merge_approval(Some(ws), conn, &mg)?;
                    if !eval.approved {
                        // R3-I1 + #817: never let an approval on a stale commit mark a newer
                        // merge SHA approved (or trigger a misleading "Ready to land" notice).
                        if matches!(mg.status.as_str(), "pending" | "testing") {
                            let note = format!(
                                "Review #{} by {} approved stale SHA {} (merge is at {}); re-review required",
                                input.id,
                                input.actor,
                                existing
                                    .head_sha
                                    .as_deref()
                                    .map(short_sha)
                                    .unwrap_or("-"),
                                mg.head_sha.as_deref().map(short_sha).unwrap_or("-"),
                            );
                            let _ = conn.execute(
                                "UPDATE merges SET note = ?1, updated_at = ?2 WHERE id = ?3",
                                params![note, now, mid],
                            );
                        }
                    } else if matches!(mg.status.as_str(), "pending" | "testing") {
                        let note = format!(
                            "Approved by {} (review #{}, B={} I={} N={})",
                            input.actor,
                            input.id,
                            input.blockers_count,
                            input.important_count,
                            input.nits_count
                        );
                        merge::set_merge_status(
                            conn,
                            mid,
                            "approved",
                            input.actor,
                            Some(&note),
                            None,
                            None,
                        )?;
                        approved_merge_for_mail = Some(mid);
                    } else if mg.status == "approved" {
                        approved_merge_for_mail = Some(mid);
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
                        merge::set_merge_status(
                            conn,
                            mid,
                            "pending",
                            input.actor,
                            Some(&note),
                            None,
                            None,
                        )?;
                    } else if matches!(mg.status.as_str(), "pending" | "testing") {
                        conn.execute(
                            "UPDATE merges SET note = ?1, updated_at = ?2 WHERE id = ?3",
                            params![note, now, mid],
                        )?;
                    }
                }
            }
        } else if verdict == "approved" {
            let post_rv = get_review(conn, input.id)?;
            if let Some(linked_mid) =
                auto_link_open_merges_for_approved_review(ws, conn, &post_rv, input.actor, &now)?
            {
                effective_merge_id = Some(linked_mid);
                approved_merge_for_mail = Some(linked_mid);
            }
        }
    }
    sync_item_after_review_closed(conn, existing.item_id, effective_merge_id, &now);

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
            review_summaries(&updated)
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
            if let Some(merge_id) = approved_merge_for_mail {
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

    let mut effective_merge_id = existing.merge_id;
    if existing.kind == "code" {
        if let Some(mid) = existing.merge_id {
            if let Ok(mg) = merge::get_merge(conn, mid) {
                if matches!(mg.status.as_str(), "pending" | "testing")
                    && evaluate_merge_approval(Some(ws), conn, &mg)?.approved
                {
                    let note = format!(
                        "Review #{} waived by {}: {}",
                        input.id, input.actor, reason_full
                    );
                    merge::set_merge_status(
                        conn,
                        mid,
                        "approved",
                        input.actor,
                        Some(&note),
                        None,
                        None,
                    )?;
                }
            }
        } else {
            let post_rv = get_review(conn, input.id)?;
            if let Some(linked_mid) =
                auto_link_open_merges_for_approved_review(ws, conn, &post_rv, input.actor, &now)?
            {
                effective_merge_id = Some(linked_mid);
            }
        }
    }
    sync_item_after_review_closed(conn, existing.item_id, effective_merge_id, &now);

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
                    "{}Rerouted from {} to {} by {}{}.\nAuthor: {} | Tier: {}\n{}\nSubmit via: `peerswarm review submit {} --peer {} --verdict approved|changes_requested --blockers <N> --important <N> --nits <N> --summary \"...\"`",
                    exact_review_scope_prefix(&updated),
                    existing.reviewer_peer,
                    target,
                    actor,
                    reason.map(|r| format!(" ({r})")).unwrap_or_default(),
                    updated.author_peer,
                    updated.requested_tier,
                    review_summaries(&updated),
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

const REVIEW_SELECT_COLS: &str = "id, kind, merge_id, item_id, author_peer, reviewer_peer, requested_tier,
                actual_tier, branch, head_sha, artifact_path, round, status,
                blockers_count, important_count, nits_count, summary, report_path,
                waived_by, waive_reason,
                COALESCE(review_engine, 'peer'), ocr_status, ocr_model, ocr_effort,
                ocr_error, ocr_started_at, ocr_finished_at, ocr_tokens,
                created_at, updated_at, base_sha, request_summary";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MergeApprovalKind {
    /// Approved/waived code review whose `head_sha` directly matches the merge SHA
    /// (full-branch review or git-verified full-coverage exact-range review).
    ExactSha,
    /// Earlier approved/waived review extended to the merge SHA by one or more
    /// approved/waived delta reviews (`base_sha..head_sha`).
    DeltaChain,
    /// Git-verified rebase-only equivalence (identical tree with identical merge-base tree,
    /// or identical `git patch-id --verbatim` on forward base move).
    RebaseEquivalent,
    /// Legacy DB compatibility: merge has no recorded `head_sha` (`NULL`) and has a linked
    /// approved/waived full-branch code review.
    LegacyNoSha,
}

#[derive(Debug, Clone, Serialize)]
pub struct MergeApprovalEvaluation {
    pub approved: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kind: Option<MergeApprovalKind>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub merge_sha: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reviewed_sha: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub review_id: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reviewer_peer: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub review_status: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base_review_id: Option<i64>,
    pub stale: bool,
    pub state_label: String,
    /// Snapshots of every supporting review in the evaluated approval chain (root -> covering),
    /// used inside `WriteTx` to revalidate live DB rows before linking or promoting.
    #[serde(skip)]
    pub(crate) chain_reviews: Vec<ReviewRecord>,
    // Git exclusions are valid only for these exact (branch, head) pairs.
    // A new or changed objection fails closed on revalidation without Git under WriteTx.
    #[serde(skip)]
    foreign_objections: HashSet<(Option<String>, Option<String>)>,
}

#[derive(Debug, Clone)]
pub struct AutoLinkMergeReviewResult {
    pub review: ReviewRecord,
    pub evaluation: MergeApprovalEvaluation,
}

pub fn short_sha(s: &str) -> &str {
    let t = s.trim();
    match t.char_indices().nth(12) {
        Some((idx, _)) => &t[..idx],
        None => t,
    }
}

fn is_hex_sha_like(s: &str) -> bool {
    let t = s.trim();
    (4..=40).contains(&t.len()) && t.bytes().all(|b| b.is_ascii_hexdigit())
}

fn is_sha40(s: &str) -> bool {
    let t = s.trim();
    t.len() == 40 && t.bytes().all(|b| b.is_ascii_hexdigit())
}

/// Returns true when an abbreviated hex SHA prefix matches more than one distinct commit
/// across all recorded review/merge SHAs in SQLite (plus any in-memory `extra_shas`).
fn is_hex_prefix_ambiguous_in_db(
    conn: &Connection,
    prefix: &str,
    extra_shas: &[&str],
) -> Result<bool> {
    let p = prefix.trim().to_ascii_lowercase();
    if p.is_empty() || is_sha40(&p) || !is_hex_sha_like(&p) {
        return Ok(false);
    }
    let mut matching: HashSet<String> = HashSet::new();
    let mut stmt = conn.prepare(
        "SELECT DISTINCT LOWER(TRIM(sha)) FROM (
             SELECT head_sha AS sha FROM reviews
              WHERE head_sha IS NOT NULL AND LOWER(TRIM(head_sha)) LIKE ?1 || '%'
             UNION
             SELECT base_sha AS sha FROM reviews
              WHERE base_sha IS NOT NULL AND LOWER(TRIM(base_sha)) LIKE ?1 || '%'
             UNION
             SELECT head_sha AS sha FROM merges
              WHERE head_sha IS NOT NULL AND LOWER(TRIM(head_sha)) LIKE ?1 || '%'
         )",
    )?;
    for row in stmt.query_map(params![p], |r| r.get::<_, String>(0))? {
        let s = row?;
        if is_hex_sha_like(&s) && s.starts_with(&p) {
            matching.insert(s);
        }
    }
    for extra in extra_shas {
        let s = extra.trim().to_ascii_lowercase();
        if is_hex_sha_like(&s) && s.starts_with(&p) {
            matching.insert(s);
        }
    }
    let Some(longest) = matching.iter().max_by_key(|s| s.len()) else {
        return Ok(false);
    };
    Ok(matching.iter().any(|s| !longest.starts_with(s.as_str())))
}

fn shas_match_loose(a: &str, b: &str) -> bool {
    let a = a.trim().to_ascii_lowercase();
    let b = b.trim().to_ascii_lowercase();
    if a.is_empty() || b.is_empty() {
        return false;
    }
    if a == b {
        return true;
    }
    if !is_hex_sha_like(&a) || !is_hex_sha_like(&b) {
        return false;
    }
    if a.len() < b.len() {
        b.starts_with(&a)
    } else if b.len() < a.len() {
        a.starts_with(&b)
    } else {
        false
    }
}

fn query_approved_reviews_by_head_sha(conn: &Connection, sha: &str) -> Result<Vec<ReviewRecord>> {
    let sha = sha.trim();
    if sha.is_empty() {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    if is_hex_sha_like(sha) {
        let sql = format!(
            "SELECT {REVIEW_SELECT_COLS}
             FROM reviews
             WHERE kind = 'code'
               AND status IN ('approved', 'waived')
               AND head_sha IS NOT NULL
               AND (
                   LOWER(head_sha) = LOWER(?1)
                   OR (LENGTH(head_sha) >= 4 AND LENGTH(head_sha) < LENGTH(?1) AND LOWER(?1) LIKE LOWER(head_sha) || '%')
                   OR (LENGTH(?1) >= 4 AND LENGTH(?1) < LENGTH(head_sha) AND LOWER(head_sha) LIKE LOWER(?1) || '%')
               )
             ORDER BY id DESC
             LIMIT 40"
        );
        let mut stmt = conn.prepare(&sql)?;
        for r in stmt.query_map(params![sha], map_review)? {
            out.push(r?);
        }
    } else {
        let sql = format!(
            "SELECT {REVIEW_SELECT_COLS}
             FROM reviews
             WHERE kind = 'code'
               AND status IN ('approved', 'waived')
               AND LOWER(head_sha) = LOWER(?1)
             ORDER BY id DESC
             LIMIT 40"
        );
        let mut stmt = conn.prepare(&sql)?;
        for r in stmt.query_map(params![sha], map_review)? {
            out.push(r?);
        }
    }
    Ok(out)
}

fn collect_candidate_approved_reviews_for_merge(
    conn: &Connection,
    mg: &MergeEntry,
    raw_sha: &str,
    target_sha: &str,
    bare_branch: &str,
) -> Result<Vec<ReviewRecord>> {
    let mut by_id: HashMap<i64, ReviewRecord> = HashMap::new();

    // 1. Reviews explicitly linked to this merge.
    {
        let sql = format!(
            "SELECT {REVIEW_SELECT_COLS}
             FROM reviews
             WHERE merge_id = ?1 AND kind = 'code' AND status IN ('approved', 'waived')
             ORDER BY id DESC
             LIMIT 40"
        );
        let mut stmt = conn.prepare(&sql)?;
        for r in stmt.query_map(params![mg.id], map_review)? {
            let rv = r?;
            by_id.insert(rv.id, rv);
        }
    }

    // 2. Reviews matching `target_sha` (and `raw_sha`), plus transitive delta `base_sha` chains.
    let mut pending_shas: Vec<String> = vec![target_sha.to_string()];
    if !raw_sha.eq_ignore_ascii_case(target_sha) {
        pending_shas.push(raw_sha.to_string());
    }
    let mut queried_shas: HashSet<String> = HashSet::new();
    let mut hops = 0usize;
    while !pending_shas.is_empty() && hops < 8 {
        hops += 1;
        let batch = std::mem::take(&mut pending_shas);
        for sha in batch {
            let key = sha.trim().to_ascii_lowercase();
            if key.is_empty() || !queried_shas.insert(key.clone()) {
                continue;
            }
            for rv in query_approved_reviews_by_head_sha(conn, &key)? {
                if let Some(base) = rv.base_sha.as_deref().map(str::trim).filter(|s| !s.is_empty())
                {
                    let bkey = base.to_ascii_lowercase();
                    if !queried_shas.contains(&bkey) {
                        pending_shas.push(bkey);
                    }
                }
                by_id.insert(rv.id, rv);
            }
        }
    }

    // 3. Recent approved/waived code reviews for the same bare branch or item (delta bases,
    //    rebase-equivalence candidates, and stale-approval diagnostics).
    {
        let sql = format!(
            "SELECT {REVIEW_SELECT_COLS}
             FROM reviews
             WHERE kind = 'code'
               AND status IN ('approved', 'waived')
               AND (
                   branch = ?1
                   OR (?2 != '' AND (
                       branch = ?2
                       OR (INSTR(branch, ':') > 0 AND SUBSTR(branch, INSTR(branch, ':') + 1) = ?2)
                       OR branch = 'refs/heads/' || ?2
                       OR branch = 'origin/' || ?2
                   ))
                   OR (?3 IS NOT NULL AND item_id = ?3)
               )
             ORDER BY id DESC
             LIMIT 25"
        );
        let mut stmt = conn.prepare(&sql)?;
        for r in stmt.query_map(params![mg.branch, bare_branch, mg.item_id], map_review)? {
            let rv = r?;
            by_id.insert(rv.id, rv);
        }
    }

    let mut out: Vec<ReviewRecord> = by_id.into_values().collect();
    out.sort_by(|a, b| b.id.cmp(&a.id));
    Ok(out)
}

#[derive(Debug, Clone)]
struct NormalizedCandidate {
    review: ReviewRecord,
    canon_head: String,
    head_in_git: bool,
    canon_base: Option<String>,
    base_in_git: bool,
    merge_scoped: bool,
}

#[derive(Debug, Clone)]
struct CoveredCommit {
    sha: String,
    in_git: bool,
    review: ReviewRecord,
    kind: MergeApprovalKind,
    base_review_id: Option<i64>,
    chain_reviews: Vec<ReviewRecord>,
    merge_scoped: bool,
}

// Pinned ranges and objections stay independent of the merge linkage.
fn can_link_base_review(rv: &ReviewRecord) -> bool {
    rv.status != "changes_requested" && rv.base_sha.is_none() && rv.merge_id.is_none()
}

// A follow-up approval can resolve only its own R1. Read all objections in this
// scope (including unlinked pinned ranges), without the candidate history cap.
// Repeat inside the write transaction to catch a concurrent new objection.
fn sole_change_request(
    conn: &Connection,
    mg: &MergeEntry,
    target: &str,
    mut foreign: impl FnMut(&ReviewRecord, Option<&str>) -> bool,
) -> Result<Option<ReviewRecord>> {
    let (_, branch) = crate::ocr::parse_branch_repo_and_name(&mg.branch);
    // A suffix is only a prefilter for qualified and remote refs. Also keep
    // branchless rows until we know which first-round head to check.
    let sql = format!(
        "SELECT {REVIEW_SELECT_COLS} FROM reviews
         WHERE kind = 'code' AND status = 'changes_requested'
           AND (merge_id = ?1 OR TRIM(COALESCE(branch, '')) = ''
                OR (LENGTH(TRIM(head_sha)) BETWEEN 4 AND 40
                    AND INSTR(LOWER(?2), LOWER(TRIM(head_sha))) = 1)
                OR (SUBSTR(TRIM(branch), -LENGTH(?3)) = ?3
                    AND (merge_id IS NULL OR merge_id IN
                         (SELECT id FROM merges WHERE base_branch = ?4))))"
    );
    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt.query_map(params![mg.id, target, branch, mg.base_branch], map_review)?;
    let mut sole = None;
    let mut sha_only = Vec::new();
    for row in rows {
        let rv = row?;
        if rv.merge_id != Some(mg.id) {
            let (hint, name) =
                crate::ocr::parse_branch_repo_and_name(rv.branch.as_deref().unwrap_or_default());
            let same_head = rv.head_sha.as_deref().is_some_and(|h| shas_match_loose(h, target));
            if !same_head && name.is_empty() {
                if let Some(head) = rv.head_sha {
                    sha_only.push(head);
                }
                continue;
            }
            if (!same_head && name != branch) || foreign(&rv, hint.as_deref()) {
                continue;
            }
        }
        if sole.replace(rv).is_some() {
            return Ok(None);
        }
    }
    if let Some(head) = sole.as_ref().and_then(|rv| rv.head_sha.as_deref()) {
        if sha_only.iter().any(|sha| shas_match_loose(sha, head)) {
            return Ok(None);
        }
    }
    Ok(sole)
}

fn resolves_full_review(
    ctx: Option<&crate::ocr::LocalRepoContext>,
    r1: &ReviewRecord,
    delta: &NormalizedCandidate,
) -> bool {
    let r2 = &delta.review;
    let Some(base) = delta.canon_base.as_deref() else {
        return false;
    };
    // Rounds count across an item, or restart at one for standalone
    // requests. Use review creation order and completion for this pair.
    if r1.id >= r2.id
        || r1.updated_at > r2.created_at
        || r1.author_peer != r2.author_peer
        || r1.reviewer_peer != r2.reviewer_peer
        || r1.branch != r2.branch
        || r1.item_id != r2.item_id
        || !is_sha40(base)
        || !r1.head_sha.as_deref().is_some_and(|h| h.eq_ignore_ascii_case(base))
        || base == delta.canon_head
    {
        return false;
    }
    let Some(ctx) = ctx else {
        return r1.base_sha.is_none();
    };
    let repo = &ctx.repo_dir;
    if !delta.base_in_git
        || !delta.head_in_git
        || !crate::ocr::git_commit_is_ancestor(repo, base, &delta.canon_head)
    {
        return false;
    }
    // A pinned OCR range must include every branch change through R1.
    let Some(start) = r1.base_sha.as_deref() else {
        return true;
    };
    let Some(start) = crate::ocr::resolve_commit_in_repo(repo, start) else {
        return false;
    };
    ctx.base_commit
        .as_deref()
        .and_then(|tip| crate::ocr::git_commit_merge_base(repo, tip, base))
        .is_some_and(|mb| crate::ocr::git_commit_is_ancestor(repo, &start, &mb))
}

pub fn evaluate_merge_approval(
    ws: Option<&Workspace>,
    conn: &Connection,
    mg: &MergeEntry,
) -> Result<MergeApprovalEvaluation> {
    evaluate_merge_approval_for_sha(ws, conn, mg, None)
}

pub fn evaluate_merge_approval_by_id(
    ws: Option<&Workspace>,
    conn: &Connection,
    merge_id: i64,
    target_sha_override: Option<&str>,
) -> Result<MergeApprovalEvaluation> {
    let mg = merge::get_merge(conn, merge_id)?;
    evaluate_merge_approval_for_sha(ws, conn, &mg, target_sha_override)
}

/// Evaluate whether `mg` (at `target_sha_override` or `mg.head_sha`) is currently covered by an
/// approved or waived code review.
///
/// Approval holds ONLY IF one of:
/// 1. **Exact SHA**: an approved/waived full-branch review (`base_sha IS NULL`), or a git-verified
///    full-coverage exact-range review (`base_sha <= merge-base(base_branch, head_sha)`), matches
///    the merge SHA (canonical 40-hex or unambiguous abbreviated prefix).
/// 2. **Delta chain**: an earlier covered SHA is extended to the merge SHA by one or more
///    approved/waived delta reviews (`base_sha..head_sha`) with zero unreviewed gap.
///    An approved R2 can also resolve a matching full R1 requesting changes at its exact base.
/// 3. **Explicit rebase-only equivalence** (requires `ws` + local git): verified by
///    `ocr::check_rebase_only_equivalence` (identical tree + identical merge-base tree, OR
///    forward base move with identical `git diff-tree ... | git patch-id --verbatim`).
/// 4. **Legacy no-SHA compatibility**: when the merge itself has `head_sha IS NULL`, a linked
///    approved/waived full-branch code review (`merge_id = mg.id`) still counts. Whenever the
///    merge HAS a `head_sha`, reviews with `head_sha IS NULL` fail closed.
pub fn evaluate_merge_approval_for_sha(
    ws: Option<&Workspace>,
    conn: &Connection,
    mg: &MergeEntry,
    target_sha_override: Option<&str>,
) -> Result<MergeApprovalEvaluation> {
    let raw_target_sha = target_sha_override
        .or(mg.head_sha.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty());

    // Legacy compatibility: merge has no recorded head_sha (`NULL`).
    let Some(raw_sha) = raw_target_sha else {
        let sql = format!(
            "SELECT {REVIEW_SELECT_COLS}
             FROM reviews
             WHERE merge_id = ?1
               AND kind = 'code'
               AND status IN ('approved', 'waived')
               AND base_sha IS NULL
             ORDER BY id DESC
             LIMIT 1"
        );
        let legacy = conn
            .query_row(&sql, params![mg.id], map_review)
            .optional()?;
        if let Some(rv) = legacy {
            let state_label = format!(
                "MATCH: legacy {} review #{} by {}",
                rv.status, rv.id, rv.reviewer_peer
            );
            return Ok(MergeApprovalEvaluation {
                foreign_objections: HashSet::new(),
                approved: true,
                kind: Some(MergeApprovalKind::LegacyNoSha),
                merge_sha: None,
                reviewed_sha: rv.head_sha.clone(),
                review_id: Some(rv.id),
                reviewer_peer: Some(rv.reviewer_peer.clone()),
                review_status: Some(rv.status.clone()),
                base_review_id: None,
                stale: false,
                state_label,
                chain_reviews: vec![rv],
            });
        }
        return Ok(MergeApprovalEvaluation {
            foreign_objections: HashSet::new(),
            approved: false,
            kind: None,
            merge_sha: None,
            reviewed_sha: None,
            review_id: None,
            reviewer_peer: None,
            review_status: None,
            base_review_id: None,
            stale: false,
            state_label: "UNREVIEWED".to_string(),
            chain_reviews: Vec::new(),
        });
    };

    let (merge_repo_hint, merge_bare_branch) = crate::ocr::parse_branch_repo_and_name(&mg.branch);
    let local_ctx = ws.and_then(|w| {
        crate::ocr::resolve_local_merge_repo_context(w, &mg.branch, &mg.base_branch, Some(raw_sha))
    });
    let target_in_git = local_ctx
        .as_ref()
        .and_then(|c| c.canonical_head.as_ref())
        .is_some();
    let target_sha = local_ctx
        .as_ref()
        .and_then(|c| c.canonical_head.clone())
        .unwrap_or_else(|| raw_sha.to_ascii_lowercase());

    // Fail closed if the target SHA is an abbreviated hex prefix that is ambiguous in git.
    if !target_in_git {
        if let Some(ref ctx) = local_ctx {
            if crate::ocr::is_ambiguous_hex_prefix_in_repo(&ctx.repo_dir, raw_sha) {
                return Ok(MergeApprovalEvaluation {
                    foreign_objections: HashSet::new(),
                    approved: false,
                    kind: None,
                    merge_sha: Some(target_sha),
                    reviewed_sha: None,
                    review_id: None,
                    reviewer_peer: None,
                    review_status: None,
                    base_review_id: None,
                    stale: true,
                    state_label: format!(
                        "STALE: ambiguous abbreviated merge SHA '{}'",
                        short_sha(raw_sha)
                    ),
                    chain_reviews: Vec::new(),
                });
            }
        }
    }

    let raw_candidates =
        collect_candidate_approved_reviews_for_merge(conn, mg, raw_sha, &target_sha, &merge_bare_branch)?;

    // Cache `base_branch` lookups for reviews linked to other merges.
    let mut other_merge_bases: HashMap<i64, Option<String>> = HashMap::new();
    let mut linked_without_sha: Option<ReviewRecord> = None;
    let mut normalized: Vec<NormalizedCandidate> = Vec::new();

    for rv in raw_candidates {
        // Check repo compatibility.
        let (rev_repo_hint, rev_bare_branch) = rv
            .branch
            .as_deref()
            .map(crate::ocr::parse_branch_repo_and_name)
            .unwrap_or((None, String::new()));

        if !crate::ocr::repo_hints_compatible(
            ws,
            merge_repo_hint.as_deref(),
            rev_repo_hint.as_deref(),
        ) {
            continue;
        }
        if let (Some(w), Some(ref ctx), Some(ref r_hint)) = (ws, &local_ctx, &rev_repo_hint) {
            if !crate::ocr::repo_dir_matches_hint(w, &ctx.repo_dir, r_hint) {
                continue;
            }
        }

        // Prevent cross-base-branch reuse from another merge entry.
        if let Some(other_mid) = rv.merge_id {
            if other_mid != mg.id {
                let other_base = other_merge_bases.entry(other_mid).or_insert_with(|| {
                    conn.query_row(
                        "SELECT base_branch FROM merges WHERE id = ?1",
                        params![other_mid],
                        |r| r.get::<_, String>(0),
                    )
                    .optional()
                    .ok()
                    .flatten()
                });
                if let Some(ob) = other_base.as_deref() {
                    if ob != mg.base_branch {
                        continue;
                    }
                }
            }
        }

        // Governance guard: a self-review never counts, and an unlinked review by the merge's
        // own submitter cannot auto-approve that submitter's merge.
        if rv.reviewer_peer == rv.author_peer {
            continue;
        }
        if rv.merge_id != Some(mg.id)
            && mg.submitted_by != "operator"
            && rv.reviewer_peer == mg.submitted_by
        {
            continue;
        }

        let same_bare_branch = !merge_bare_branch.is_empty()
            && !rev_bare_branch.is_empty()
            && rev_bare_branch == merge_bare_branch;
        let same_item = mg.item_id.is_some() && rv.item_id == mg.item_id;
        let merge_scoped = rv.merge_id == Some(mg.id) || same_bare_branch || same_item;

        // Fail closed whenever merge has a SHA and a review has `head_sha IS NULL`.
        let Some(rv_head_raw) = rv.head_sha.as_deref().map(str::trim).filter(|s| !s.is_empty())
        else {
            if rv.merge_id == Some(mg.id) && linked_without_sha.is_none() {
                linked_without_sha = Some(rv);
            }
            continue;
        };

        // Exclude reviews whose commit exclusively exists in a different workspace repository.
        if let (Some(w), Some(ref ctx)) = (ws, &local_ctx) {
            if crate::ocr::commit_belongs_exclusively_to_other_repo(w, &ctx.repo_dir, rv_head_raw) {
                continue;
            }
        }

        let (canon_head, head_in_git) = if let Some(ref ctx) = local_ctx {
            if let Some(full) = crate::ocr::resolve_commit_in_repo(&ctx.repo_dir, rv_head_raw) {
                (full, true)
            } else if crate::ocr::is_ambiguous_hex_prefix_in_repo(&ctx.repo_dir, rv_head_raw) {
                continue;
            } else {
                (rv_head_raw.to_ascii_lowercase(), false)
            }
        } else {
            (rv_head_raw.to_ascii_lowercase(), false)
        };

        let (canon_base, base_in_git) = match rv
            .base_sha
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            None => (None, false),
            Some(rv_base_raw) => {
                if let Some(ref ctx) = local_ctx {
                    if let Some(full) =
                        crate::ocr::resolve_commit_in_repo(&ctx.repo_dir, rv_base_raw)
                    {
                        (Some(full), true)
                    } else if crate::ocr::is_ambiguous_hex_prefix_in_repo(&ctx.repo_dir, rv_base_raw)
                    {
                        continue;
                    } else {
                        (Some(rv_base_raw.to_ascii_lowercase()), false)
                    }
                } else {
                    (Some(rv_base_raw.to_ascii_lowercase()), false)
                }
            }
        };

        normalized.push(NormalizedCandidate {
            review: rv,
            canon_head,
            head_in_git,
            canon_base,
            base_in_git,
            merge_scoped,
        });
    }

    // Check DB-wide (and git-level) prefix ambiguity for EVERY abbreviated non-git SHA
    // — including `target_sha` AND intermediate delta `base_sha`/`head_sha` links — so an
    // abbreviated prefix can never match ambiguously or falsely bridge an unreviewed gap.
    let mut extra_shas: Vec<&str> = Vec::with_capacity(1 + normalized.len() * 2);
    extra_shas.push(target_sha.as_str());
    for c in &normalized {
        extra_shas.push(c.canon_head.as_str());
        if let Some(ref b) = c.canon_base {
            extra_shas.push(b.as_str());
        }
    }
    let mut ambiguous_prefixes: HashSet<String> = HashSet::new();
    let mut checked_prefixes: HashSet<String> = HashSet::new();
    let mut check_prefix = |s: &str, in_git: bool| -> Result<()> {
        if in_git || is_sha40(s) || !is_hex_sha_like(s) {
            return Ok(());
        }
        if !checked_prefixes.insert(s.to_string()) {
            return Ok(());
        }
        let git_amb = local_ctx
            .as_ref()
            .is_some_and(|ctx| crate::ocr::is_ambiguous_hex_prefix_in_repo(&ctx.repo_dir, s));
        if git_amb || is_hex_prefix_ambiguous_in_db(conn, s, &extra_shas)? {
            ambiguous_prefixes.insert(s.to_string());
        }
        Ok(())
    };
    check_prefix(&target_sha, target_in_git)?;
    for c in &normalized {
        check_prefix(&c.canon_head, c.head_in_git)?;
        if let Some(ref b) = c.canon_base {
            check_prefix(b, c.base_in_git)?;
        }
    }

    if ambiguous_prefixes.contains(&target_sha) {
        return Ok(MergeApprovalEvaluation {
            foreign_objections: HashSet::new(),
            approved: false,
            kind: None,
            merge_sha: Some(target_sha.clone()),
            reviewed_sha: None,
            review_id: None,
            reviewer_peer: None,
            review_status: None,
            base_review_id: None,
            stale: true,
            state_label: format!(
                "STALE: ambiguous abbreviated merge SHA '{}'",
                short_sha(&target_sha)
            ),
            chain_reviews: Vec::new(),
        });
    }

    let shas_equal = |a: &str, a_git: bool, b: &str, b_git: bool| -> bool {
        if a == b && is_sha40(a) {
            return true;
        }
        if a_git && b_git {
            // Both resolved to canonical 40-hex commits in the same git repo.
            return a == b;
        }
        if ambiguous_prefixes.contains(a) || ambiguous_prefixes.contains(b) {
            return false;
        }
        if a == b {
            return true;
        }
        shas_match_loose(a, b)
    };

    // Pass A: Seed directly covered commits.
    //  1) Full-branch approved/waived reviews (`base_sha IS NULL`).
    //  2) Git-verified full-coverage exact-range reviews (`base_sha <= merge-base(base, head)`).
    let mut covered: Vec<CoveredCommit> = Vec::new();
    for c in &normalized {
        if c.canon_base.is_none() {
            covered.push(CoveredCommit {
                sha: c.canon_head.clone(),
                in_git: c.head_in_git,
                review: c.review.clone(),
                kind: MergeApprovalKind::ExactSha,
                base_review_id: None,
                chain_reviews: vec![c.review.clone()],
                merge_scoped: c.merge_scoped,
            });
        } else if let (Some(ref ctx), Some(ref base_sha)) = (&local_ctx, &c.canon_base) {
            if c.head_in_git && c.base_in_git {
                if let Some(ref base_commit) = ctx.base_commit {
                    if let Some(mb) =
                        crate::ocr::git_commit_merge_base(&ctx.repo_dir, base_commit, &c.canon_head)
                    {
                        if crate::ocr::git_commit_is_ancestor(&ctx.repo_dir, base_sha, &mb)
                            && crate::ocr::git_commit_is_ancestor(
                                &ctx.repo_dir,
                                base_sha,
                                &c.canon_head,
                            )
                        {
                            covered.push(CoveredCommit {
                                sha: c.canon_head.clone(),
                                in_git: true,
                                review: c.review.clone(),
                                kind: MergeApprovalKind::ExactSha,
                                base_review_id: None,
                                chain_reviews: vec![c.review.clone()],
                                merge_scoped: c.merge_scoped,
                            });
                        }
                    }
                }
            }
        }
    }

    // Helper to pick best matching CoveredCommit for `target_sha` (prefer full-branch, linked, approved, newest).
    let pick_best_direct = |entries: &[CoveredCommit]| -> Option<CoveredCommit> {
        let mut matches: Vec<&CoveredCommit> = entries
            .iter()
            .filter(|cov| shas_equal(&cov.sha, cov.in_git, &target_sha, target_in_git))
            .collect();
        matches.sort_by_key(|cov| {
            (
                cov.review.base_sha.is_some(),        // false (full-branch) first
                cov.review.merge_id != Some(mg.id),   // linked to this merge first
                cov.review.status != "approved",      // approved before waived
                std::cmp::Reverse(cov.review.id),     // newest review id first
            )
        });
        matches.into_iter().next().cloned()
    };

    if let Some(hit) = pick_best_direct(&covered) {
        let rev_sha = if is_sha40(&hit.sha) {
            hit.sha.clone()
        } else {
            hit.review
                .head_sha
                .clone()
                .unwrap_or_else(|| hit.sha.clone())
        };
        let eff_merge_sha = if is_sha40(&target_sha) {
            target_sha
        } else if is_sha40(&rev_sha) {
            rev_sha.clone()
        } else {
            target_sha
        };
        return Ok(MergeApprovalEvaluation {
            foreign_objections: HashSet::new(),
            approved: true,
            kind: Some(MergeApprovalKind::ExactSha),
            merge_sha: Some(eff_merge_sha),
            reviewed_sha: Some(rev_sha),
            review_id: Some(hit.review.id),
            reviewer_peer: Some(hit.review.reviewer_peer.clone()),
            review_status: Some(hit.review.status.clone()),
            base_review_id: None,
            stale: false,
            state_label: format!(
                "MATCH: {} review #{} by {}",
                hit.review.status, hit.review.id, hit.review.reviewer_peer
            ),
            chain_reviews: hit.chain_reviews,
        });
    }

    // Pass B: Fixed-point BFS expansion over approved/waived delta reviews (`base_sha..head_sha`).
    let delta_candidates: Vec<&NormalizedCandidate> = normalized
        .iter()
        .filter(|c| c.canon_base.is_some())
        .collect();
    if !delta_candidates.is_empty() && !covered.is_empty() {
        let max_iters = delta_candidates.len().min(16);
        for _ in 0..max_iters {
            let mut added_any = false;
            for delta in &delta_candidates {
                let Some(ref d_base) = delta.canon_base else {
                    continue;
                };
                if shas_equal(d_base, delta.base_in_git, &delta.canon_head, delta.head_in_git) {
                    continue;
                }
                if covered
                    .iter()
                    .any(|cov| shas_equal(&cov.sha, cov.in_git, &delta.canon_head, delta.head_in_git))
                {
                    continue;
                }

                // Find an already-covered commit that `delta` extends without any unreviewed gap.
                let base_match: Option<CoveredCommit> = covered.iter().find_map(|cov| {
                    // 1. Direct exact link `delta.base_sha == cov.sha`.
                    if shas_equal(d_base, delta.base_in_git, &cov.sha, cov.in_git) {
                        if let Some(ref ctx) = local_ctx {
                            if delta.base_in_git
                                && delta.head_in_git
                                && !crate::ocr::git_commit_is_ancestor(
                                    &ctx.repo_dir,
                                    d_base,
                                    &delta.canon_head,
                                )
                            {
                                return None;
                            }
                        }
                        return Some(cov.clone());
                    }
                    // 2. Git-verified overlapping ancestor link (`d_base <= cov.sha <= delta.head`).
                    if let Some(ref ctx) = local_ctx {
                        if delta.base_in_git && delta.head_in_git && cov.in_git {
                            if crate::ocr::git_commit_is_ancestor(&ctx.repo_dir, d_base, &cov.sha)
                                && crate::ocr::git_commit_is_ancestor(
                                    &ctx.repo_dir,
                                    &cov.sha,
                                    &delta.canon_head,
                                )
                            {
                                return Some(cov.clone());
                            }
                            // 3. Rebase-equivalent base (`cov.sha` rebased cleanly to `d_base`, then delta `d_base..head`).
                            if cov.merge_scoped {
                                if let Some(ref base_commit) = ctx.base_commit {
                                    if crate::ocr::git_commit_is_ancestor(
                                        &ctx.repo_dir,
                                        d_base,
                                        &delta.canon_head,
                                    ) && crate::ocr::check_rebase_only_equivalence(
                                        &ctx.repo_dir,
                                        base_commit,
                                        &cov.sha,
                                        d_base,
                                    )
                                    .is_some()
                                    {
                                        return Some(cov.clone());
                                    }
                                }
                            }
                        }
                    }
                    None
                });

                if let Some(prev) = base_match {
                    let mut chain_reviews = prev.chain_reviews.clone();
                    if !chain_reviews.iter().any(|r| r.id == delta.review.id) {
                        chain_reviews.push(delta.review.clone());
                    }
                    covered.push(CoveredCommit {
                        sha: delta.canon_head.clone(),
                        in_git: delta.head_in_git,
                        review: delta.review.clone(),
                        kind: MergeApprovalKind::DeltaChain,
                        base_review_id: Some(prev.review.id),
                        chain_reviews,
                        merge_scoped: prev.merge_scoped || delta.merge_scoped,
                    });
                    added_any = true;
                }
            }
            if !added_any {
                break;
            }
        }
    }

    if let Some(hit) = pick_best_direct(&covered) {
        let rev_sha = if is_sha40(&hit.sha) {
            hit.sha.clone()
        } else {
            hit.review
                .head_sha
                .clone()
                .unwrap_or_else(|| hit.sha.clone())
        };
        let eff_merge_sha = if is_sha40(&target_sha) {
            target_sha
        } else if is_sha40(&rev_sha) {
            rev_sha.clone()
        } else {
            target_sha
        };
        let state_label = match hit.base_review_id {
            Some(base_id) => format!(
                "MATCH: delta {} review #{} on #{} by {}",
                hit.review.status, hit.review.id, base_id, hit.review.reviewer_peer
            ),
            None => format!(
                "MATCH: {} review #{} by {}",
                hit.review.status, hit.review.id, hit.review.reviewer_peer
            ),
        };
        return Ok(MergeApprovalEvaluation {
            foreign_objections: HashSet::new(),
            approved: true,
            kind: Some(hit.kind),
            merge_sha: Some(eff_merge_sha),
            reviewed_sha: Some(rev_sha),
            review_id: Some(hit.review.id),
            reviewer_peer: Some(hit.review.reviewer_peer.clone()),
            review_status: Some(hit.review.status.clone()),
            base_review_id: hit.base_review_id,
            stale: false,
            state_label,
            chain_reviews: hit.chain_reviews,
        });
    }

    // Only the exact follow-up target can resolve a change request. Prefer
    // approved chains above and keep objections out of rebase equivalence.
    let mut followups = delta_candidates.into_iter().filter(|delta| {
        let rv = &delta.review;
        rv.status == "approved"
            && rv.blockers_count == 0
            && rv.important_count == 0
            && (mg.submitted_by == "operator" || rv.reviewer_peer != mg.submitted_by)
            && rv.branch.as_ref() == Some(&mg.branch)
            && rv.item_id == mg.item_id
            && (rv.merge_id.is_none() || rv.merge_id == Some(mg.id))
            && is_sha40(&target_sha)
            && delta.canon_head == target_sha
    }).peekable();
    let mut foreign_objections = HashSet::new();
    let objection = if followups.peek().is_some() {
        sole_change_request(conn, mg, &target_sha, |rv, hint| {
            let mut foreign = !crate::ocr::repo_hints_compatible(ws, merge_repo_hint.as_deref(), hint);
            if let (Some(w), Some(ctx)) = (ws, local_ctx.as_ref()) {
                foreign |= hint.is_some_and(|h| !crate::ocr::repo_dir_matches_hint(w, &ctx.repo_dir, h))
                    || rv.head_sha.as_deref().is_some_and(|h| {
                        crate::ocr::commit_belongs_exclusively_to_other_repo(w, &ctx.repo_dir, h)
                    });
            }
            if foreign {
                foreign_objections.insert((rv.branch.clone(), rv.head_sha.clone()));
            }
            foreign
        })?
    } else {
        None
    };
    if let Some(r1) = objection.filter(|r| r.merge_id.is_none() || r.merge_id == Some(mg.id)) {
        if let Some(delta) = followups.find(|d| resolves_full_review(local_ctx.as_ref(), &r1, d)) {
            let r2 = &delta.review;
            return Ok(MergeApprovalEvaluation {
                foreign_objections,
                approved: true,
                kind: Some(MergeApprovalKind::DeltaChain),
                merge_sha: Some(target_sha.clone()),
                reviewed_sha: Some(target_sha),
                review_id: Some(r2.id),
                reviewer_peer: Some(r2.reviewer_peer.clone()),
                review_status: Some(r2.status.clone()),
                base_review_id: Some(r1.id),
                stale: false,
                state_label: format!(
                    "MATCH: delta approved review #{} on #{} by {}",
                    r2.id, r1.id, r2.reviewer_peer
                ),
                chain_reviews: vec![r1, r2.clone()],
            });
        }
    }

    // Pass C: Explicit git-verified rebase-only equivalence for merge-scoped covered commits.
    if target_in_git {
        if let Some(ref ctx) = local_ctx {
            if let Some(ref base_commit) = ctx.base_commit {
                let mut rebase_candidates: Vec<&CoveredCommit> = covered
                    .iter()
                    .filter(|cov| cov.merge_scoped && cov.in_git)
                    .collect();
                rebase_candidates.sort_by_key(|cov| {
                    (
                        cov.review.merge_id != Some(mg.id),
                        std::cmp::Reverse(cov.review.id),
                    )
                });
                for cov in rebase_candidates {
                    if let Some(eq) = crate::ocr::check_rebase_only_equivalence(
                        &ctx.repo_dir,
                        base_commit,
                        &cov.sha,
                        &target_sha,
                    ) {
                        return Ok(MergeApprovalEvaluation {
                            foreign_objections: HashSet::new(),
                            approved: true,
                            kind: Some(MergeApprovalKind::RebaseEquivalent),
                            merge_sha: Some(target_sha),
                            reviewed_sha: Some(cov.sha.clone()),
                            review_id: Some(cov.review.id),
                            reviewer_peer: Some(cov.review.reviewer_peer.clone()),
                            review_status: Some(cov.review.status.clone()),
                            base_review_id: cov.base_review_id,
                            stale: false,
                            state_label: format!(
                                "MATCH: rebase-equivalent ({}) to {} review #{} by {}",
                                eq.label(),
                                cov.review.status,
                                cov.review.id,
                                cov.review.reviewer_peer
                            ),
                            chain_reviews: cov.chain_reviews.clone(),
                        });
                    }
                }
            }
        }
    }

    // Pass D: Not approved — report the most relevant stale approved/waived review (if any).
    let stale_rv: Option<&ReviewRecord> = normalized
        .iter()
        .filter(|c| c.review.merge_id == Some(mg.id))
        .max_by_key(|c| c.review.id)
        .map(|c| &c.review)
        .or_else(|| {
            normalized
                .iter()
                .filter(|c| {
                    let (_, rev_bare) = c
                        .review
                        .branch
                        .as_deref()
                        .map(crate::ocr::parse_branch_repo_and_name)
                        .unwrap_or((None, String::new()));
                    !merge_bare_branch.is_empty() && rev_bare == merge_bare_branch
                })
                .max_by_key(|c| c.review.id)
                .map(|c| &c.review)
        })
        .or(linked_without_sha.as_ref());

    if let Some(stale) = stale_rv {
        let state_label = if stale.head_sha.is_some() {
            format!(
                "STALE: merge moved to {}, last {} review #{} by {}",
                short_sha(&target_sha),
                stale.status,
                stale.id,
                stale.reviewer_peer
            )
        } else {
            format!(
                "STALE: {} review #{} by {} has no recorded SHA (merge is at {})",
                stale.status,
                stale.id,
                stale.reviewer_peer,
                short_sha(&target_sha)
            )
        };
        return Ok(MergeApprovalEvaluation {
            foreign_objections: HashSet::new(),
            approved: false,
            kind: None,
            merge_sha: Some(target_sha),
            reviewed_sha: stale.head_sha.clone(),
            review_id: Some(stale.id),
            reviewer_peer: Some(stale.reviewer_peer.clone()),
            review_status: Some(stale.status.clone()),
            base_review_id: None,
            stale: true,
            state_label,
            chain_reviews: Vec::new(),
        });
    }

    Ok(MergeApprovalEvaluation {
        foreign_objections: HashSet::new(),
        approved: false,
        kind: None,
        merge_sha: Some(target_sha),
        reviewed_sha: None,
        review_id: None,
        reviewer_peer: None,
        review_status: None,
        base_review_id: None,
        stale: false,
        state_label: "UNREVIEWED".to_string(),
        chain_reviews: Vec::new(),
    })
}

#[cfg(test)]
std::thread_local! {
    static TEST_BEFORE_LINK_WRITE_TX_HOOK: std::cell::RefCell<Option<Box<dyn FnMut(&Connection)>>> =
        std::cell::RefCell::new(None);
}

#[cfg(test)]
fn run_test_before_link_write_tx_hook(conn: &Connection) {
    TEST_BEFORE_LINK_WRITE_TX_HOOK.with(|slot| {
        if let Some(f) = slot.borrow_mut().as_mut() {
            f(conn);
        }
    });
}

fn get_review_optional(conn: &Connection, id: i64) -> Result<Option<ReviewRecord>> {
    let sql = format!("SELECT {REVIEW_SELECT_COLS} FROM reviews WHERE id = ?1");
    conn.query_row(&sql, params![id], map_review)
        .optional()
        .map_err(Into::into)
}

fn merge_snapshot_matches(expected: &MergeEntry, current: &MergeEntry) -> bool {
    current.status == expected.status
        && current.head_sha == expected.head_sha
        && current.branch == expected.branch
        && current.base_branch == expected.base_branch
        && current.submitted_by == expected.submitted_by
        && current.item_id == expected.item_id
        && current.reviewer_peer == expected.reviewer_peer
}

fn review_snapshot_matches(expected: &ReviewRecord, current: &ReviewRecord) -> bool {
    current.kind == expected.kind
        && current.round == expected.round
        && current.blockers_count == expected.blockers_count
        && current.important_count == expected.important_count
        && current.created_at == expected.created_at
        && current.updated_at == expected.updated_at
        && current.status == expected.status
        && current.head_sha == expected.head_sha
        && current.base_sha == expected.base_sha
        && current.merge_id == expected.merge_id
        && current.item_id == expected.item_id
        && current.branch == expected.branch
        && current.author_peer == expected.author_peer
        && current.reviewer_peer == expected.reviewer_peer
}

/// Re-read and verify the target merge row and every supporting review row inside an active
/// `WriteTx` so link/promote mutations never commit against a stale pre-transaction snapshot.
fn revalidate_merge_and_reviews_in_tx(
    conn: &Connection,
    expected_mg: &MergeEntry,
    expected_reviews: &[ReviewRecord],
    coverage: Option<&MergeApprovalEvaluation>,
) -> Result<bool> {
    let Some(current_mg) = merge::get_merge_optional(conn, expected_mg.id)? else {
        return Ok(false);
    };
    if !merge_snapshot_matches(expected_mg, &current_mg) {
        return Ok(false);
    }
    let mut seen_ids = HashSet::with_capacity(expected_reviews.len());
    for expected_rv in expected_reviews {
        if !seen_ids.insert(expected_rv.id) {
            continue;
        }
        let Some(current_rv) = get_review_optional(conn, expected_rv.id)? else {
            return Ok(false);
        };
        if !review_snapshot_matches(expected_rv, &current_rv) {
            return Ok(false);
        }
        if let Some(eval) = coverage {
            if current_rv.status == "changes_requested" {
                let Some(target) = eval.merge_sha.as_deref() else {
                    return Ok(false);
                };
                let sole = sole_change_request(conn, &current_mg, target, |rv, _| {
                    eval.foreign_objections.contains(&(rv.branch.clone(), rv.head_sha.clone()))
                })?;
                if sole.map(|r| r.id) != Some(current_rv.id) {
                    return Ok(false);
                }
            }
            if let Some(other_mid) = current_rv.merge_id {
                if other_mid != current_mg.id {
                    let other_base: Option<String> = conn
                        .query_row(
                            "SELECT base_branch FROM merges WHERE id = ?1",
                            params![other_mid],
                            |r| r.get(0),
                        )
                        .optional()?;
                    if let Some(ob) = other_base.as_deref() {
                        if ob != current_mg.base_branch {
                            return Ok(false);
                        }
                    }
                }
            }
        }
    }
    Ok(true)
}

/// Automatically link matching approved/waived code reviews to `merge_id` on `merge enqueue`
/// (or when a merge's `head_sha` is updated), setting `reviews.merge_id` (when `base_sha IS NULL`
/// and `merge_id IS NULL`), populating `merges.reviewer_peer`, canonicalizing `merges.head_sha`,
/// and (when `promote_status == true`) promoting pending/testing merges to `approved`.
pub fn auto_link_matching_reviews_for_merge(
    ws: Option<&Workspace>,
    conn: &Connection,
    merge_id: i64,
    promote_status: bool,
) -> Result<Option<AutoLinkMergeReviewResult>> {
    let mg = merge::get_merge(conn, merge_id)?;
    if matches!(mg.status.as_str(), "merged" | "rejected") {
        return Ok(None);
    }
    if mg
        .head_sha
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .is_none()
    {
        return Ok(None);
    }

    let eval = evaluate_merge_approval(ws, conn, &mg)?;
    if !eval.approved {
        return Ok(None);
    }
    let Some(rev_id) = eval.review_id else {
        return Ok(None);
    };
    let rv = match eval.chain_reviews.iter().find(|r| r.id == rev_id) {
        Some(r) => r.clone(),
        None => get_review(conn, rev_id)?,
    };
    if mg.submitted_by != "operator" && rv.reviewer_peer == mg.submitted_by {
        return Ok(None);
    }
    let mut expected_reviews = eval.chain_reviews.clone();
    if !expected_reviews.iter().any(|r| r.id == rv.id) {
        expected_reviews.push(rv.clone());
    }

    let now = now_iso();
    let canonical_merge_sha: Option<&str> = eval
        .merge_sha
        .as_deref()
        .filter(|s| is_sha40(s))
        .or_else(|| {
            if eval.kind == Some(MergeApprovalKind::ExactSha) {
                rv.head_sha.as_deref().filter(|s| is_sha40(s))
            } else {
                None
            }
        });

    let promote_note = if promote_status && matches!(mg.status.as_str(), "pending" | "testing") {
        Some(match eval.kind {
            Some(MergeApprovalKind::DeltaChain) => format!(
                "Auto-linked {} delta code review #{} by {} ({})",
                rv.status, rv.id, rv.reviewer_peer, eval.state_label
            ),
            Some(MergeApprovalKind::RebaseEquivalent) => format!(
                "Auto-linked {} code review #{} by {} ({})",
                rv.status, rv.id, rv.reviewer_peer, eval.state_label
            ),
            _ if rv.status == "waived" => format!(
                "Auto-linked waived code review #{} (reviewer={}, waived_by={})",
                rv.id,
                rv.reviewer_peer,
                rv.waived_by.as_deref().unwrap_or("-")
            ),
            _ => format!(
                "Auto-linked approved code review #{} by {} (B={} I={} N={})",
                rv.id, rv.reviewer_peer, rv.blockers_count, rv.important_count, rv.nits_count
            ),
        })
    } else {
        None
    };

    #[cfg(test)]
    run_test_before_link_write_tx_hook(conn);
    let updated_rv = {
        let tx = merge::WriteTx::begin(conn)?;
        if !revalidate_merge_and_reviews_in_tx(conn, &mg, &expected_reviews, Some(&eval))? {
            return Ok(None);
        }
        // Preserve the explicit-range invariant (`ocr.rs`: `base_sha IS NOT NULL` reviews stay unlinked).
        if rv.base_sha.is_none() && rv.merge_id.is_none() {
            conn.execute(
                "UPDATE reviews SET merge_id = ?1, updated_at = ?2 WHERE id = ?3 AND merge_id IS NULL",
                params![merge_id, now, rv.id],
            )?;
        }
        if let Some(base_rev_id) = eval.base_review_id {
            let base_rv = get_review(conn, base_rev_id)?;
            if can_link_base_review(&base_rv) {
                conn.execute(
                    "UPDATE reviews SET merge_id = ?1, updated_at = ?2 WHERE id = ?3 AND merge_id IS NULL",
                    params![merge_id, now, base_rv.id],
                )?;
            }
        }
        conn.execute(
            "UPDATE merges SET reviewer_peer = ?1, head_sha = COALESCE(?2, head_sha), updated_at = ?3 WHERE id = ?4",
            params![rv.reviewer_peer, canonical_merge_sha, now, merge_id],
        )?;
        if let Some(ref note) = promote_note {
            let existing_mg = merge::apply_merge_status_in_tx(
                conn,
                merge_id,
                "approved",
                Some(note),
                None,
                None,
                &now,
            )?;
            merge::log_merge_status_event(
                conn,
                &existing_mg,
                "approved",
                &rv.reviewer_peer,
                None,
                None,
                &now,
            )?;
        }
        let updated_rv = get_review(conn, rv.id)?;
        log_event(
            conn,
            "merge.review_auto_linked",
            &mg.submitted_by,
            &format!(
                "Auto-linked {} review #{} ({}) to merge #{merge_id} ({})",
                updated_rv.status, updated_rv.id, updated_rv.reviewer_peer, eval.state_label
            ),
            Some(&serde_json::json!({
                "merge_id": merge_id,
                "review_id": updated_rv.id,
                "reviewer": updated_rv.reviewer_peer,
                "kind": eval.kind,
                "merge_sha": eval.merge_sha,
                "reviewed_sha": eval.reviewed_sha,
            })),
        )?;
        tx.commit()?;
        updated_rv
    };

    Ok(Some(AutoLinkMergeReviewResult {
        review: updated_rv,
        evaluation: eval,
    }))
}

/// When an unlinked code review (`merge_id IS NULL`) is approved or waived, automatically link it
/// to any open merge (`pending`/`testing`) whose `head_sha` is now covered by this review.
fn auto_link_open_merges_for_approved_review(
    ws: &Workspace,
    conn: &Connection,
    rv: &ReviewRecord,
    actor: &str,
    now: &str,
) -> Result<Option<i64>> {
    if rv.kind != "code" || !matches!(rv.status.as_str(), "approved" | "waived") {
        return Ok(None);
    }
    if rv
        .head_sha
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .is_none()
    {
        return Ok(None);
    }

    let open_merges = merge::list_merges(conn, None)?;
    let mut linked_merge_id: Option<i64> = None;

    // Check newest open merges first so the most recent active entry for a branch gets linked.
    for mg in open_merges.into_iter().rev() {
        if !matches!(mg.status.as_str(), "pending" | "testing") {
            continue;
        }
        if mg
            .head_sha
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .is_none()
        {
            continue;
        }
        if mg.submitted_by != "operator" && rv.reviewer_peer == mg.submitted_by {
            continue;
        }

        let eval = evaluate_merge_approval(Some(ws), conn, &mg)?;
        if !eval.approved || eval.review_id != Some(rv.id) {
            continue;
        }
        let Some(eval_rv) = eval.chain_reviews.iter().find(|r| r.id == rv.id).cloned() else {
            continue;
        };
        if mg.submitted_by != "operator" && eval_rv.reviewer_peer == mg.submitted_by {
            continue;
        }

        let canonical_merge_sha: Option<&str> = eval
            .merge_sha
            .as_deref()
            .filter(|s| is_sha40(s))
            .or_else(|| {
                if eval.kind == Some(MergeApprovalKind::ExactSha) {
                    eval_rv.head_sha.as_deref().filter(|s| is_sha40(s))
                } else {
                    None
                }
            });

        let note = if eval_rv.status == "waived" {
            format!(
                "Auto-linked waived review #{} by {} ({})",
                eval_rv.id, actor, eval.state_label
            )
        } else {
            format!(
                "Approved by {} (auto-linked review #{}, B={} I={} N={})",
                actor,
                eval_rv.id,
                eval_rv.blockers_count,
                eval_rv.important_count,
                eval_rv.nits_count
            )
        };

        let bind_rv = eval_rv.base_sha.is_none() && eval_rv.merge_id.is_none();
        #[cfg(test)]
        run_test_before_link_write_tx_hook(conn);
        let committed = {
            let tx = merge::WriteTx::begin(conn)?;
            if !revalidate_merge_and_reviews_in_tx(conn, &mg, &eval.chain_reviews, Some(&eval))? {
                false
            } else {
                if bind_rv {
                    conn.execute(
                        "UPDATE reviews SET merge_id = ?1, updated_at = ?2 WHERE id = ?3 AND merge_id IS NULL",
                        params![mg.id, now, eval_rv.id],
                    )?;
                }
                if let Some(base_rev_id) = eval.base_review_id {
                    let base_rv = get_review(conn, base_rev_id)?;
                    if can_link_base_review(&base_rv) {
                        conn.execute(
                            "UPDATE reviews SET merge_id = ?1, updated_at = ?2 WHERE id = ?3 AND merge_id IS NULL",
                            params![mg.id, now, base_rv.id],
                        )?;
                    }
                }
                conn.execute(
                    "UPDATE merges SET reviewer_peer = ?1, head_sha = COALESCE(?2, head_sha), updated_at = ?3 WHERE id = ?4",
                    params![eval_rv.reviewer_peer, canonical_merge_sha, now, mg.id],
                )?;
                let existing_mg = merge::apply_merge_status_in_tx(
                    conn,
                    mg.id,
                    "approved",
                    Some(&note),
                    None,
                    None,
                    now,
                )?;
                merge::log_merge_status_event(
                    conn,
                    &existing_mg,
                    "approved",
                    actor,
                    None,
                    None,
                    now,
                )?;
                log_event(
                    conn,
                    "review.merge_auto_linked",
                    actor,
                    &format!(
                        "Auto-linked {} review #{} to open merge #{} ({})",
                        eval_rv.status, eval_rv.id, mg.id, eval.state_label
                    ),
                    Some(&serde_json::json!({
                        "review_id": eval_rv.id,
                        "merge_id": mg.id,
                        "reviewer": eval_rv.reviewer_peer,
                        "kind": eval.kind,
                        "merge_sha": eval.merge_sha,
                        "reviewed_sha": eval.reviewed_sha,
                    })),
                )?;
                tx.commit()?;
                true
            }
        };

        if committed && linked_merge_id.is_none() {
            linked_merge_id = Some(mg.id);
        }
    }

    Ok(linked_merge_id)
}

pub fn has_approved_or_waived_review(conn: &Connection, merge_id: i64) -> Result<bool> {
    let Some(mg) = conn
        .query_row(
            "SELECT id FROM merges WHERE id = ?1",
            params![merge_id],
            |r| r.get::<_, i64>(0),
        )
        .optional()?
    else {
        return Ok(false);
    };
    let entry = merge::get_merge(conn, mg)?;
    Ok(evaluate_merge_approval(None, conn, &entry)?.approved)
}

pub fn has_approved_or_waived_review_in_workspace(
    ws: &Workspace,
    conn: &Connection,
    merge_id: i64,
) -> Result<bool> {
    let Some(mg) = conn
        .query_row(
            "SELECT id FROM merges WHERE id = ?1",
            params![merge_id],
            |r| r.get::<_, i64>(0),
        )
        .optional()?
    else {
        return Ok(false);
    };
    let entry = merge::get_merge(conn, mg)?;
    Ok(evaluate_merge_approval(Some(ws), conn, &entry)?.approved)
}

pub fn get_review(conn: &Connection, id: i64) -> Result<ReviewRecord> {
    conn.query_row(
        "SELECT id, kind, merge_id, item_id, author_peer, reviewer_peer, requested_tier,
                actual_tier, branch, head_sha, artifact_path, round, status,
                blockers_count, important_count, nits_count, summary, report_path,
                waived_by, waive_reason,
                COALESCE(review_engine, 'peer'), ocr_status, ocr_model, ocr_effort,
                ocr_error, ocr_started_at, ocr_finished_at, ocr_tokens,
                created_at, updated_at, base_sha, request_summary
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
                created_at, updated_at, base_sha, request_summary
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
                created_at, updated_at, base_sha, request_summary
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
                created_at, updated_at, base_sha, request_summary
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
        request_summary: r.get(31)?,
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
    fn review_request_summary_distinguishes_pasted_and_generated_warnings() {
        let (_tmp, ws, conn) = test_ws_and_db();
        let request = format!("{}\n\nWhat caused this?", format_unverified_target_line("old log"));
        conn.execute(
            "INSERT INTO reviews (author_peer, reviewer_peer, summary, request_summary, created_at, updated_at)
             VALUES ('claude', 'codex', ?1, ?1, ?2, ?2)",
            params![request, now_iso()],
        ).unwrap();
        let mut rec = get_review(&conn, conn.last_insert_rowid()).unwrap();
        assert_eq!(review_target_note(&rec).0, None);
        assert_eq!(review_summaries(&rec), format!("Request: {request}"));
        let submitted = submit_review(
            &ws,
            &conn,
            SubmitReviewInput {
                id: rec.id,
                actor: "codex",
                verdict: "approved",
                actual_tier: None,
                blockers_count: 0,
                important_count: 0,
                nits_count: 0,
                summary: "Verified",
                report_path: None,
                send_mail: false,
            },
        ).unwrap();
        assert_eq!(submitted.summary, "Verified");
        assert_eq!(submitted.request_summary.as_deref(), Some(request.as_str()));

        let warning = format_unverified_target_line("offline");
        rec.request_summary = Some("\n\nQuestions  ".into());
        rec.summary = format!("{warning}\nQuestions  ");
        assert_eq!(review_summaries(&rec), format!("{warning}\nRequest: \n\nQuestions  "));
        rec.request_summary = Some("Target not verified: pasted note".into());
        rec.summary = "Target not verified: another pasted note".into();
        assert_eq!(review_target_note(&rec).0, None);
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

    fn run_git(repo: &std::path::Path, args: &[&str]) -> String {
        let out = std::process::Command::new("git")
            .args(["-C", &repo.to_string_lossy()])
            .args(args)
            .env("GIT_AUTHOR_NAME", "Test User")
            .env("GIT_AUTHOR_EMAIL", "test@example.com")
            .env("GIT_COMMITTER_NAME", "Test User")
            .env("GIT_COMMITTER_EMAIL", "test@example.com")
            .output()
            .expect("spawn git");
        assert!(
            out.status.success(),
            "git {:?} failed in {}: stdout={} stderr={}",
            args,
            repo.display(),
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    }

    fn init_git_ws_and_db() -> (tempfile::TempDir, Workspace, Connection) {
        let (tmp, ws, conn) = test_ws_and_db();
        run_git(&ws.repo_root, &["init", "-b", "dev"]);
        std::fs::write(
            ws.repo_root.join("lib.rs"),
            "fn header() {}\n\n\n\n\n\n\n\n\n\nfn target() -> i32 {\n    1\n}\n",
        )
        .unwrap();
        std::fs::write(ws.repo_root.join("other.rs"), "fn other() -> i32 { 0 }\n").unwrap();
        run_git(&ws.repo_root, &["add", "lib.rs", "other.rs"]);
        run_git(&ws.repo_root, &["commit", "-m", "init dev"]);
        (tmp, ws, conn)
    }

    #[test]
    fn sha_matched_merge_approval_rejects_stale_and_accepts_delta_and_legacy_null_sha() {
        let (_tmp, ws, conn) = test_ws_and_db();
        let now = now_iso();

        let sha1 = "1111111111111111111111111111111111111111";
        let sha2 = "2222222222222222222222222222222222222222";
        let sha_gap = "3333333333333333333333333333333333333333";
        let sha3 = "4444444444444444444444444444444444444444";

        // 1. Approved review at sha1 matches sha1, then pushing sha2 makes approval STALE!
        let mg = merge::enqueue_merge_with_options(
            &conn,
            None,
            "work/claude/feat",
            "dev",
            Some(sha1),
            "claude",
            "standard",
            None,
            false,
            "feat",
            None,
        )
        .unwrap();
        let r1 = request_review(
            &ws,
            &conn,
            RequestReviewInput {
                kind: "code",
                author_peer: "claude",
                reviewer_spec: "codex",
                requested_tier: "standard",
                merge_id: Some(mg.id),
                item_id: None,
                branch: Some("work/claude/feat"),
                head_sha: Some(sha1),
                base_sha: None,
                artifact_path: None,
                summary: "R1",
                engine: "peer",
                send_mail: false,
                no_probe: true,
            },
        )
        .unwrap()
        .reviews
        .remove(0);
        submit_review(
            &ws,
            &conn,
            SubmitReviewInput {
                id: r1.id,
                actor: "codex",
                verdict: "approved",
                actual_tier: Some("standard"),
                blockers_count: 0,
                important_count: 0,
                nits_count: 0,
                summary: "LGTM at sha1",
                report_path: None,
                send_mail: false,
            },
        )
        .unwrap();
        assert!(has_approved_or_waived_review(&conn, mg.id).unwrap());

        // Move merge head to sha2 (simulating a new code commit pushed after approval).
        conn.execute(
            "UPDATE merges SET head_sha = ?1 WHERE id = ?2",
            params![sha2, mg.id],
        )
        .unwrap();
        assert!(
            !has_approved_or_waived_review(&conn, mg.id).unwrap(),
            "stale approval at sha1 MUST NOT count once merge moved to sha2"
        );
        let stale_eval = evaluate_merge_approval_by_id(None, &conn, mg.id, None).unwrap();
        assert!(!stale_eval.approved);
        assert!(stale_eval.stale);
        assert_eq!(stale_eval.reviewed_sha.as_deref(), Some(sha1));
        assert_eq!(stale_eval.merge_sha.as_deref(), Some(sha2));
        assert!(stale_eval.state_label.contains("STALE"), "{}", stale_eval.state_label);

        // 2. Approved delta review covering sha1..sha2 restores approval for sha2!
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, base_sha, round, status, summary, created_at, updated_at)
             VALUES ('code', 'claude', 'codex', 'standard', 'work/claude/feat', ?1, ?2, 2, 'approved', 'delta sha1..sha2', ?3, ?3)",
            params![sha2, sha1, now],
        )
        .unwrap();
        let delta_id = conn.last_insert_rowid();
        assert!(
            has_approved_or_waived_review(&conn, mg.id).unwrap(),
            "approved delta sha1..sha2 on top of approved sha1 must count for sha2"
        );
        let delta_eval = evaluate_merge_approval_by_id(None, &conn, mg.id, None).unwrap();
        assert!(delta_eval.approved);
        assert_eq!(delta_eval.kind, Some(MergeApprovalKind::DeltaChain));
        assert_eq!(delta_eval.review_id, Some(delta_id));
        assert_eq!(delta_eval.base_review_id, Some(r1.id));
        assert_eq!(delta_eval.reviewed_sha.as_deref(), Some(sha2));

        // 3. Delta review with an UNREVIEWED gap (sha2 -> sha_gap -> sha3, delta only sha_gap..sha3) MUST fail closed!
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, base_sha, round, status, summary, created_at, updated_at)
             VALUES ('code', 'claude', 'codex', 'standard', 'work/claude/feat', ?1, ?2, 3, 'approved', 'gap delta', ?3, ?3)",
            params![sha3, sha_gap, now],
        )
        .unwrap();
        conn.execute(
            "UPDATE merges SET head_sha = ?1 WHERE id = ?2",
            params![sha3, mg.id],
        )
        .unwrap();
        assert!(
            !has_approved_or_waived_review(&conn, mg.id).unwrap(),
            "delta with unreviewed gap sha2..sha_gap MUST fail closed"
        );

        // 4. Legacy merge with head_sha IS NULL still counts linked approved review, whereas
        //    a merge WITH a head_sha fails closed against a review that has head_sha IS NULL.
        let legacy_mg = merge::enqueue_merge_with_options(
            &conn,
            None,
            "work/claude/legacy-no-sha",
            "dev",
            None,
            "claude",
            "standard",
            None,
            false,
            "legacy",
            None,
        )
        .unwrap();
        conn.execute(
            "INSERT INTO reviews (kind, merge_id, author_peer, reviewer_peer, requested_tier, branch, head_sha, round, status, summary, created_at, updated_at)
             VALUES ('code', ?1, 'claude', 'codex', 'standard', 'work/claude/legacy-no-sha', NULL, 1, 'approved', 'legacy ok', ?2, ?2)",
            params![legacy_mg.id, now],
        )
        .unwrap();
        assert!(
            has_approved_or_waived_review(&conn, legacy_mg.id).unwrap(),
            "legacy merge with head_sha IS NULL keeps backwards compatibility"
        );

        let sha_mg = merge::enqueue_merge_with_options(
            &conn,
            None,
            "work/claude/has-sha",
            "dev",
            Some("5555555555555555555555555555555555555555"),
            "claude",
            "standard",
            None,
            false,
            "has sha",
            None,
        )
        .unwrap();
        conn.execute(
            "INSERT INTO reviews (kind, merge_id, author_peer, reviewer_peer, requested_tier, branch, head_sha, round, status, summary, created_at, updated_at)
             VALUES ('code', ?1, 'claude', 'codex', 'standard', 'work/claude/has-sha', NULL, 1, 'approved', 'no sha review', ?2, ?2)",
            params![sha_mg.id, now],
        )
        .unwrap();
        assert!(
            !has_approved_or_waived_review(&conn, sha_mg.id).unwrap(),
            "merge WITH head_sha MUST fail closed when review has head_sha IS NULL"
        );

        // 5. Cross-repo qualifier mismatch MUST NOT carry approval across repositories.
        let sha_cross = "6666666666666666666666666666666666666666";
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, round, status, summary, created_at, updated_at)
             VALUES ('code', 'claude', 'codex', 'standard', 'sparkinfer:work/claude/shared', ?1, 1, 'approved', 'spark ok', ?2, ?2)",
            params![sha_cross, now],
        )
        .unwrap();
        let ps_mg = merge::enqueue_merge_with_options(
            &conn,
            None,
            "peerswarm:work/claude/shared",
            "main",
            Some(sha_cross),
            "claude",
            "standard",
            None,
            false,
            "peerswarm merge",
            None,
        )
        .unwrap();
        assert!(!has_approved_or_waived_review(&conn, ps_mg.id).unwrap());
        assert!(ps_mg.reviewer_peer.is_none());

        // 6. Ambiguous abbreviated prefix MUST fail closed.
        let amb1 = "abcdef1111111111111111111111111111111111";
        let amb2 = "abcdef2222222222222222222222222222222222";
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, round, status, summary, created_at, updated_at)
             VALUES ('code', 'claude', 'codex', 'standard', 'work/claude/amb', ?1, 1, 'approved', 'amb1', ?2, ?2)",
            params![amb1, now],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, round, status, summary, created_at, updated_at)
             VALUES ('code', 'claude', 'codex', 'standard', 'work/claude/amb', ?1, 2, 'approved', 'amb2', ?2, ?2)",
            params![amb2, now],
        )
        .unwrap();
        let amb_mg = merge::enqueue_merge_with_options(
            &conn,
            None,
            "work/claude/amb",
            "dev",
            Some("abcdef"),
            "claude",
            "standard",
            None,
            false,
            "ambiguous short sha",
            None,
        )
        .unwrap();
        assert!(
            !has_approved_or_waived_review(&conn, amb_mg.id).unwrap(),
            "ambiguous abbreviated SHA prefix must fail closed"
        );
    }

    #[test]
    fn explicit_rebase_only_equivalence_accepts_clean_rebase_and_amend_rejects_semantic_whitespace_and_revert() {
        let (_tmp, ws, conn) = init_git_ws_and_db();
        let root = &ws.repo_root;
        let now = now_iso();
        let dev_base = run_git(root, &["rev-parse", "dev"]);

        // Create feature branch with 1 real code change on `lib.rs` (far below header).
        run_git(root, &["checkout", "-b", "work/claude/rebase-test"]);
        std::fs::write(
            root.join("lib.rs"),
            "fn header() {}\n\n\n\n\n\n\n\n\n\nfn target() -> i32 {\n    42\n}\n",
        )
        .unwrap();
        run_git(root, &["add", "lib.rs"]);
        run_git(root, &["commit", "-m", "feat: return 42"]);
        let sha_approved = run_git(root, &["rev-parse", "HEAD"]);

        // Amend commit message only (identical tree, same base).
        run_git(root, &["checkout", "-b", "work/claude/amend-only", &sha_approved]);
        run_git(root, &["commit", "--amend", "-m", "feat: return 42 (clarified msg)"]);
        let sha_amended = run_git(root, &["rev-parse", "HEAD"]);
        assert_ne!(sha_approved, sha_amended);

        // Advance `dev` on both an unrelated file AND the top of `lib.rs` (outside -U3 hunk context).
        run_git(root, &["checkout", "dev"]);
        std::fs::write(root.join("other.rs"), "fn other() -> i32 { 99 }\n").unwrap();
        std::fs::write(
            root.join("lib.rs"),
            "// new dev banner\n// line 2\nfn header() { /* dev */ }\n\n\n\n\n\n\n\n\n\nfn target() -> i32 {\n    1\n}\n",
        )
        .unwrap();
        run_git(root, &["add", "other.rs", "lib.rs"]);
        run_git(root, &["commit", "-m", "dev: advance other + top of lib"]);
        let dev_new = run_git(root, &["rev-parse", "HEAD"]);

        // Pure rebase of `work/claude/rebase-test` onto newer `dev` -> identical patch-id!
        run_git(root, &["checkout", "work/claude/rebase-test"]);
        run_git(root, &["rebase", "dev"]);
        let sha_pure_rebase = run_git(root, &["rev-parse", "HEAD"]);
        assert_ne!(sha_approved, sha_pure_rebase);

        // Semantic edit after rebase -> MUST BE REJECTED!
        run_git(root, &["checkout", "-b", "work/claude/rebase-semantic", &sha_pure_rebase]);
        std::fs::write(
            root.join("lib.rs"),
            "// new dev banner\n// line 2\nfn header() { /* dev */ }\n\n\n\n\n\n\n\n\n\nfn target() -> i32 {\n    43\n}\n",
        )
        .unwrap();
        run_git(root, &["add", "lib.rs"]);
        run_git(root, &["commit", "--amend", "-m", "feat: sneak semantic edit"]);
        let sha_semantic_edit = run_git(root, &["rev-parse", "HEAD"]);

        // Whitespace/indentation edit after rebase -> MUST BE REJECTED (--verbatim)!
        run_git(root, &["checkout", "-b", "work/claude/rebase-ws", &sha_pure_rebase]);
        std::fs::write(
            root.join("lib.rs"),
            "// new dev banner\n// line 2\nfn header() { /* dev */ }\n\n\n\n\n\n\n\n\n\nfn target() -> i32 {\n        42\n}\n",
        )
        .unwrap();
        run_git(root, &["add", "lib.rs"]);
        run_git(root, &["commit", "--amend", "-m", "feat: whitespace change"]);
        let sha_whitespace_edit = run_git(root, &["rev-parse", "HEAD"]);

        // Sneaky revert on top of `dev_new` whose final tree equals `tree(sha_approved)` -> MUST BE REJECTED!
        run_git(root, &["checkout", "-b", "work/claude/sneaky-revert", &dev_new]);
        run_git(root, &["checkout", &sha_approved, "--", "other.rs", "lib.rs"]);
        run_git(root, &["commit", "-m", "sneaky revert of dev back to approved tree"]);
        let sha_sneaky_revert = run_git(root, &["rev-parse", "HEAD"]);
        assert_eq!(
            crate::ocr::git_commit_tree(root, &sha_approved),
            crate::ocr::git_commit_tree(root, &sha_sneaky_revert),
            "test setup: sneaky revert has identical final tree to sha_approved"
        );

        // Enqueue merge at `sha_approved` and approve full-branch review at `sha_approved`.
        let mg = merge::enqueue_merge_with_options(
            &conn,
            None,
            "work/claude/rebase-test",
            "dev",
            Some(&sha_approved),
            "claude",
            "standard",
            None,
            false,
            "rebase test",
            None,
        )
        .unwrap();
        conn.execute(
            "INSERT INTO reviews (kind, merge_id, author_peer, reviewer_peer, requested_tier, branch, head_sha, round, status, summary, created_at, updated_at)
             VALUES ('code', ?1, 'claude', 'codex', 'standard', 'work/claude/rebase-test', ?2, 1, 'approved', 'clean', ?3, ?3)",
            params![mg.id, sha_approved, now],
        )
        .unwrap();

        // 1. Pure rebase onto newer `dev` -> APPROVED via PatchIdEquivalent!
        let eval_rebase = evaluate_merge_approval_for_sha(Some(&ws), &conn, &mg, Some(&sha_pure_rebase)).unwrap();
        assert!(eval_rebase.approved, "pure rebase must keep approval: {:?}", eval_rebase);
        assert_eq!(eval_rebase.kind, Some(MergeApprovalKind::RebaseEquivalent));
        assert_eq!(eval_rebase.reviewed_sha.as_deref(), Some(sha_approved.as_str()));
        assert!(eval_rebase.state_label.contains("patch-id"), "{}", eval_rebase.state_label);

        // 2. Commit-message amend -> APPROVED via IdenticalTree!
        let eval_amend = evaluate_merge_approval_for_sha(Some(&ws), &conn, &mg, Some(&sha_amended)).unwrap();
        assert!(eval_amend.approved, "commit-message amend must keep approval: {:?}", eval_amend);
        assert_eq!(eval_amend.kind, Some(MergeApprovalKind::RebaseEquivalent));
        assert!(eval_amend.state_label.contains("same-tree"), "{}", eval_amend.state_label);

        // 3. Rebase with semantic edit -> REJECTED!
        let eval_sem = evaluate_merge_approval_for_sha(Some(&ws), &conn, &mg, Some(&sha_semantic_edit)).unwrap();
        assert!(!eval_sem.approved, "semantic edit during rebase MUST fail closed");
        assert!(eval_sem.stale);

        // 4. Rebase with whitespace/indentation edit -> REJECTED!
        let eval_ws = evaluate_merge_approval_for_sha(Some(&ws), &conn, &mg, Some(&sha_whitespace_edit)).unwrap();
        assert!(!eval_ws.approved, "whitespace edit during rebase MUST fail closed under --verbatim");
        assert!(eval_ws.stale);

        // 5. Sneaky revert back to approved tree on newer base -> REJECTED!
        let eval_rev = evaluate_merge_approval_for_sha(Some(&ws), &conn, &mg, Some(&sha_sneaky_revert)).unwrap();
        assert!(!eval_rev.approved, "reverting dev changes back to approved tree MUST fail closed");
        assert!(eval_rev.stale);

        // 6. Without Workspace/git verification, an unverified SHA move MUST fail closed!
        let eval_no_git = evaluate_merge_approval_for_sha(None, &conn, &mg, Some(&sha_pure_rebase)).unwrap();
        assert!(!eval_no_git.approved, "rebase equivalence MUST require git verification");

        // 7. Full-coverage exact-range (`base_sha <= merge-base`) vs partial exact-range (`base_sha > merge-base`)
        //    and overlapping ancestor delta (`base <= sha1 <= sha2`).
        run_git(root, &["checkout", "-b", "work/claude/exact-range", &dev_base]);
        std::fs::write(root.join("step1.rs"), "fn s1() -> i32 { 1 }\n").unwrap();
        run_git(root, &["add", "step1.rs"]);
        run_git(root, &["commit", "-m", "step 1"]);
        let c1 = run_git(root, &["rev-parse", "HEAD"]);
        std::fs::write(root.join("step2.rs"), "fn s2() -> i32 { 2 }\n").unwrap();
        run_git(root, &["add", "step2.rs"]);
        run_git(root, &["commit", "-m", "step 2"]);
        let c2 = run_git(root, &["rev-parse", "HEAD"]);

        let mg_partial = merge::enqueue_merge_with_options(
            &conn,
            None,
            "work/claude/exact-range",
            "dev",
            Some(&c2),
            "claude",
            "standard",
            None,
            false,
            "exact range",
            None,
        )
        .unwrap();
        // Partial pinned review covering only c1..c2 (step1 unreviewed!) -> REJECTED!
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, base_sha, round, status, summary, created_at, updated_at)
             VALUES ('code', 'claude', 'codex', 'standard', 'work/claude/exact-range', ?1, ?2, 1, 'approved', 'partial only', ?3, ?3)",
            params![c2, c1, now],
        )
        .unwrap();
        assert!(
            !has_approved_or_waived_review_in_workspace(&ws, &conn, mg_partial.id).unwrap(),
            "partial exact-range c1..c2 must NOT approve full merge dev_base..c2"
        );

        // Full-coverage exact-range dev_base..c2 -> APPROVED!
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, base_sha, round, status, summary, created_at, updated_at)
             VALUES ('code', 'claude', 'codex', 'standard', 'work/claude/exact-range', ?1, ?2, 2, 'approved', 'full exact range', ?3, ?3)",
            params![c2, dev_base, now],
        )
        .unwrap();
        assert!(
            has_approved_or_waived_review_in_workspace(&ws, &conn, mg_partial.id).unwrap(),
            "full-coverage exact-range dev_base..c2 must approve merge"
        );
    }

    #[test]
    fn auto_link_reviews_on_merge_enqueue_update_and_late_review_submit() {
        let (_tmp, ws, conn) = test_ws_and_db();

        // Flow A: review request -> review submit (approved) -> merge enqueue (NO --reviewer) -> auto-linked!
        let sha_a = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let req_a = request_review(
            &ws,
            &conn,
            RequestReviewInput {
                kind: "code",
                author_peer: "claude",
                reviewer_spec: "codex",
                requested_tier: "standard",
                merge_id: None,
                item_id: None,
                branch: Some("work/claude/flow-a"),
                head_sha: Some(sha_a),
                base_sha: None,
                artifact_path: None,
                summary: "Flow A pre-enqueue review",
                engine: "peer",
                send_mail: false,
                no_probe: true,
            },
        )
        .unwrap()
        .reviews
        .remove(0);
        submit_review(
            &ws,
            &conn,
            SubmitReviewInput {
                id: req_a.id,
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

        let mg_a = merge::enqueue_merge_with_options(
            &conn,
            None,
            "work/claude/flow-a",
            "dev",
            Some(&sha_a[..10]), // abbreviated SHA should also auto-link & canonicalize!
            "claude",
            "standard",
            None,
            false,
            "Flow A merge",
            None,
        )
        .unwrap();
        assert_eq!(mg_a.reviewer_peer.as_deref(), Some("codex"), "rev must not be -");
        assert_eq!(mg_a.status, "approved");
        assert_eq!(mg_a.head_sha.as_deref(), Some(sha_a));
        assert_eq!(get_review(&conn, req_a.id).unwrap().merge_id, Some(mg_a.id));

        // Flow B: merge enqueue (NO --reviewer) -> standalone review request -> review submit (approved) -> auto-linked!
        let sha_b = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
        let mg_b = merge::enqueue_merge_with_options(
            &conn,
            None,
            "work/claude/flow-b",
            "dev",
            Some(sha_b),
            "claude",
            "standard",
            None,
            false,
            "Flow B merge",
            None,
        )
        .unwrap();
        assert!(mg_b.reviewer_peer.is_none());
        assert_eq!(mg_b.status, "pending");

        let req_b = request_review(
            &ws,
            &conn,
            RequestReviewInput {
                kind: "code",
                author_peer: "claude",
                reviewer_spec: "codex",
                requested_tier: "standard",
                merge_id: None, // standalone review created without --merge!
                item_id: None,
                branch: Some("work/claude/flow-b"),
                head_sha: Some(sha_b),
                base_sha: None,
                artifact_path: None,
                summary: "Flow B review",
                engine: "peer",
                send_mail: false,
                no_probe: true,
            },
        )
        .unwrap()
        .reviews
        .remove(0);
        let done_b = submit_review(
            &ws,
            &conn,
            SubmitReviewInput {
                id: req_b.id,
                actor: "codex",
                verdict: "approved",
                actual_tier: Some("standard"),
                blockers_count: 0,
                important_count: 0,
                nits_count: 0,
                summary: "LGTM Flow B",
                report_path: None,
                send_mail: false,
            },
        )
        .unwrap();
        assert_eq!(done_b.merge_id, Some(mg_b.id));
        let mg_b_after = merge::get_merge(&conn, mg_b.id).unwrap();
        assert_eq!(mg_b_after.reviewer_peer.as_deref(), Some("codex"));
        assert_eq!(mg_b_after.status, "approved");

        // Flow C: Stale linked review finishing AFTER merge moved to a newer SHA MUST NOT approve merge!
        let sha_c1 = "cccccccccccccccccccccccccccccccccccccc01";
        let sha_c2 = "cccccccccccccccccccccccccccccccccccccc02";
        let mg_c = merge::enqueue_merge_with_options(
            &conn,
            None,
            "work/claude/flow-c",
            "dev",
            Some(sha_c1),
            "claude",
            "standard",
            None,
            false,
            "Flow C",
            None,
        )
        .unwrap();
        let req_c1 = request_review(
            &ws,
            &conn,
            RequestReviewInput {
                kind: "code",
                author_peer: "claude",
                reviewer_spec: "codex",
                requested_tier: "standard",
                merge_id: Some(mg_c.id),
                item_id: None,
                branch: Some("work/claude/flow-c"),
                head_sha: Some(sha_c1),
                base_sha: None,
                artifact_path: None,
                summary: "C1 review",
                engine: "peer",
                send_mail: false,
                no_probe: true,
            },
        )
        .unwrap()
        .reviews
        .remove(0);
        // Merge moves to sha_c2 BEFORE req_c1 completes.
        merge::set_merge_status(&conn, mg_c.id, "pending", "claude", None, Some(sha_c2), None).unwrap();
        submit_review(
            &ws,
            &conn,
            SubmitReviewInput {
                id: req_c1.id,
                actor: "codex",
                verdict: "approved",
                actual_tier: Some("standard"),
                blockers_count: 0,
                important_count: 0,
                nits_count: 0,
                summary: "Approved stale C1",
                report_path: None,
                send_mail: false,
            },
        )
        .unwrap();
        let mg_c_after = merge::get_merge(&conn, mg_c.id).unwrap();
        assert_eq!(
            mg_c_after.status, "pending",
            "late approval on stale sha_c1 must NOT promote merge at sha_c2 to approved"
        );
        assert!(!has_approved_or_waived_review(&conn, mg_c.id).unwrap());

        // Flow D: Requesting a new review with `--merge` and a new SHA clears stale `approved` status!
        let sha_d1 = "dddddddddddddddddddddddddddddddddddddd01";
        let sha_d2 = "dddddddddddddddddddddddddddddddddddddd02";
        let mg_d = merge::enqueue_merge_with_options(
            &conn,
            None,
            "work/claude/flow-d",
            "dev",
            Some(sha_d1),
            "claude",
            "standard",
            None,
            false,
            "Flow D",
            None,
        )
        .unwrap();
        let r_d1 = request_review(
            &ws,
            &conn,
            RequestReviewInput {
                kind: "code",
                author_peer: "claude",
                reviewer_spec: "codex",
                requested_tier: "standard",
                merge_id: Some(mg_d.id),
                item_id: None,
                branch: Some("work/claude/flow-d"),
                head_sha: Some(sha_d1),
                base_sha: None,
                artifact_path: None,
                summary: "D1",
                engine: "peer",
                send_mail: false,
                no_probe: true,
            },
        )
        .unwrap()
        .reviews
        .remove(0);
        submit_review(
            &ws,
            &conn,
            SubmitReviewInput {
                id: r_d1.id,
                actor: "codex",
                verdict: "approved",
                actual_tier: Some("standard"),
                blockers_count: 0,
                important_count: 0,
                nits_count: 0,
                summary: "D1 ok",
                report_path: None,
                send_mail: false,
            },
        )
        .unwrap();
        assert_eq!(merge::get_merge(&conn, mg_d.id).unwrap().status, "approved");

        // Author pushes sha_d2 and requests R2 on the same merge -> resets merge to pending at sha_d2!
        let _r_d2 = request_review(
            &ws,
            &conn,
            RequestReviewInput {
                kind: "code",
                author_peer: "claude",
                reviewer_spec: "codex",
                requested_tier: "standard",
                merge_id: Some(mg_d.id),
                item_id: None,
                branch: Some("work/claude/flow-d"),
                head_sha: Some(sha_d2),
                base_sha: None,
                artifact_path: None,
                summary: "D2",
                engine: "peer",
                send_mail: false,
                no_probe: true,
            },
        )
        .unwrap();
        let mg_d_moved = merge::get_merge(&conn, mg_d.id).unwrap();
        assert_eq!(mg_d_moved.status, "pending");
        assert_eq!(mg_d_moved.head_sha.as_deref(), Some(sha_d2));
        assert!(!has_approved_or_waived_review(&conn, mg_d.id).unwrap());

        // Flow E: Updating merge SHA via `set_merge_status` to an already-approved SHA auto-links it!
        let sha_e = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee";
        let req_e = request_review(
            &ws,
            &conn,
            RequestReviewInput {
                kind: "code",
                author_peer: "claude",
                reviewer_spec: "codex",
                requested_tier: "standard",
                merge_id: None,
                item_id: None,
                branch: Some("work/claude/flow-e"),
                head_sha: Some(sha_e),
                base_sha: None,
                artifact_path: None,
                summary: "E review",
                engine: "peer",
                send_mail: false,
                no_probe: true,
            },
        )
        .unwrap()
        .reviews
        .remove(0);
        submit_review(
            &ws,
            &conn,
            SubmitReviewInput {
                id: req_e.id,
                actor: "codex",
                verdict: "approved",
                actual_tier: Some("standard"),
                blockers_count: 0,
                important_count: 0,
                nits_count: 0,
                summary: "E ok",
                report_path: None,
                send_mail: false,
            },
        )
        .unwrap();
        let mg_e = merge::enqueue_merge_with_options(
            &conn,
            None,
            "work/claude/flow-e",
            "dev",
            Some("eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee00"),
            "claude",
            "standard",
            None,
            false,
            "Flow E initial",
            None,
        )
        .unwrap();
        assert!(mg_e.reviewer_peer.is_none());
        let mg_e_upd =
            merge::set_merge_status(&conn, mg_e.id, "pending", "claude", None, Some(sha_e), None)
                .unwrap();
        assert_eq!(mg_e_upd.reviewer_peer.as_deref(), Some("codex"));
        assert_eq!(get_review(&conn, req_e.id).unwrap().merge_id, Some(mg_e.id));
        assert!(has_approved_or_waived_review(&conn, mg_e.id).unwrap());
    }

    #[test]
    fn attach_or_request_merge_review_attributes_approval_to_covering_review_not_partial_pinned() {
        // Review #2967 Finding #1: When lookup matches a partial pinned-range review (`existing`),
        // but `evaluate_merge_approval` finds coverage via a DIFFERENT review, attribution
        // (`merges.reviewer_peer`, status note, `merge.review_reused` event, and returned review)
        // MUST belong to the covering review — never to the partial pinned review.
        let (_tmp, ws, conn) = init_git_ws_and_db();
        let root = &ws.repo_root;
        let now = now_iso();
        let dev_base = run_git(root, &["rev-parse", "dev"]);

        run_git(root, &["checkout", "-b", "work/claude/f1-attrib", &dev_base]);
        std::fs::write(root.join("f1_a.rs"), "pub fn a() -> i32 { 1 }\n").unwrap();
        run_git(root, &["add", "f1_a.rs"]);
        run_git(root, &["commit", "-m", "step 1"]);
        let c1 = run_git(root, &["rev-parse", "HEAD"]);
        std::fs::write(root.join("f1_b.rs"), "pub fn b() -> i32 { 2 }\n").unwrap();
        run_git(root, &["add", "f1_b.rs"]);
        run_git(root, &["commit", "-m", "step 2"]);
        let c2 = run_git(root, &["rev-parse", "HEAD"]);

        // Scenario A (different reviewer): `agy` approved full-branch review at c2, while
        // `codex` approved only a partial pinned-range review `c1..c2`.
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, round, status, summary, created_at, updated_at)
             VALUES ('code', 'claude', 'agy', 'standard', 'work/claude/f1-attrib', ?1, 1, 'approved', 'full branch ok', ?2, ?2)",
            params![c2, now],
        )
        .unwrap();
        let full_agy_rev_id = conn.last_insert_rowid();

        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, base_sha, round, status, summary, created_at, updated_at)
             VALUES ('code', 'claude', 'codex', 'standard', 'work/claude/f1-attrib', ?1, ?2, 1, 'approved', 'partial c1..c2 only', ?3, ?3)",
            params![c2, c1, now],
        )
        .unwrap();
        let partial_codex_rev_id = conn.last_insert_rowid();

        let mg_a = merge::enqueue_merge_with_options_inner(
            Some(&ws),
            &conn,
            None,
            "work/claude/f1-attrib",
            "dev",
            Some(&c2),
            "claude",
            "standard",
            None,
            false,
            "f1 scenario A",
            None,
            false,
        )
        .unwrap();

        // Explicit `reviewer_spec = "codex"` makes `find_reusable_merge_review` return `partial_codex_rev_id`,
        // while `evaluate_merge_approval` finds coverage via `full_agy_rev_id`.
        let res_a = attach_or_request_merge_review(
            &ws,
            &conn,
            RequestReviewInput {
                kind: "code",
                author_peer: "claude",
                reviewer_spec: "codex",
                requested_tier: "standard",
                merge_id: Some(mg_a.id),
                item_id: None,
                branch: Some("work/claude/f1-attrib"),
                head_sha: Some(&c2),
                base_sha: None,
                artifact_path: None,
                summary: "f1 scenario A",
                engine: "peer",
                send_mail: false,
                no_probe: true,
            },
        )
        .unwrap();

        assert!(res_a.reused);
        assert_eq!(
            res_a.review.as_ref().map(|r| r.id),
            Some(full_agy_rev_id),
            "returned review MUST be the covering review (#{full_agy_rev_id}), not partial #{partial_codex_rev_id}"
        );
        let mg_a_after = merge::get_merge(&conn, mg_a.id).unwrap();
        assert_eq!(mg_a_after.status, "approved");
        assert_eq!(
            mg_a_after.reviewer_peer.as_deref(),
            Some("agy"),
            "merges.reviewer_peer MUST reflect covering reviewer 'agy', not partial reviewer 'codex'"
        );
        let note_a = mg_a_after.note.as_deref().unwrap_or("");
        assert!(
            note_a.contains(&format!("#{full_agy_rev_id}")) && note_a.contains("agy"),
            "merge status note must cite covering review #{full_agy_rev_id} by agy: {note_a}"
        );
        assert!(
            !note_a.contains(&format!("#{partial_codex_rev_id}")),
            "merge status note must NOT attribute approval to partial review #{partial_codex_rev_id}: {note_a}"
        );
        assert_eq!(get_review(&conn, full_agy_rev_id).unwrap().merge_id, Some(mg_a.id));
        assert_eq!(get_review(&conn, partial_codex_rev_id).unwrap().merge_id, None);
        let ev_details: String = conn
            .query_row(
                "SELECT details_json FROM events WHERE kind = 'merge.review_reused' ORDER BY id DESC LIMIT 1",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let ev_json: serde_json::Value = serde_json::from_str(&ev_details).unwrap();
        assert_eq!(ev_json["review_id"].as_i64(), Some(full_agy_rev_id));
        assert_eq!(ev_json["reviewer"].as_str(), Some("agy"));
        assert_eq!(ev_json["matched_pinned_review_id"].as_i64(), Some(partial_codex_rev_id));

        // Scenario B (same reviewer, older full-coverage exact-range vs newer partial range):
        // Submit as `agy` so `full_agy_rev_id` is excluded by submitter governance.
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, base_sha, round, status, summary, created_at, updated_at)
             VALUES ('code', 'agy', 'codex', 'standard', 'work/claude/f1-attrib', ?1, ?2, 1, 'approved', 'full dev..c2', ?3, ?3)",
            params![c2, dev_base, now],
        )
        .unwrap();
        let full_range_codex_id = conn.last_insert_rowid();
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, base_sha, round, status, summary, created_at, updated_at)
             VALUES ('code', 'agy', 'codex', 'standard', 'work/claude/f1-attrib', ?1, ?2, 2, 'approved', 'newer partial c1..c2', ?3, ?3)",
            params![c2, c1, now],
        )
        .unwrap();
        let newer_partial_codex_id = conn.last_insert_rowid();

        let mg_b = merge::enqueue_merge_with_options_inner(
            Some(&ws),
            &conn,
            None,
            "work/claude/f1-attrib",
            "dev",
            Some(&c2),
            "agy",
            "standard",
            None,
            false,
            "f1 scenario B",
            None,
            false,
        )
        .unwrap();
        let res_b = attach_or_request_merge_review(
            &ws,
            &conn,
            RequestReviewInput {
                kind: "code",
                author_peer: "agy",
                reviewer_spec: "codex",
                requested_tier: "standard",
                merge_id: Some(mg_b.id),
                item_id: None,
                branch: Some("work/claude/f1-attrib"),
                head_sha: Some(&c2),
                base_sha: None,
                artifact_path: None,
                summary: "f1 scenario B",
                engine: "peer",
                send_mail: false,
                no_probe: true,
            },
        )
        .unwrap();
        assert!(res_b.reused);
        assert_eq!(
            res_b.review.as_ref().map(|r| r.id),
            Some(full_range_codex_id),
            "must attribute to full-coverage review #{full_range_codex_id}, not newer partial #{newer_partial_codex_id}"
        );
        let note_b = merge::get_merge(&conn, mg_b.id).unwrap().note.unwrap_or_default();
        assert!(note_b.contains(&format!("#{full_range_codex_id}")), "{note_b}");
        assert!(!note_b.contains(&format!("#{newer_partial_codex_id}")), "{note_b}");
    }

    #[test]
    fn auto_link_open_merges_propagates_promotion_failure_and_rolls_back_atomically() {
        // Review #2967 Finding #2: A failed status promotion during auto-link MUST NOT be
        // discarded — partial link/metadata writes must roll back, no success event or
        // ready-to-land mail may be emitted, and the error must propagate.
        let (_tmp, ws, conn) = test_ws_and_db();
        let sha = "f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2";

        let mg = merge::enqueue_merge_with_options(
            &conn,
            None,
            "work/claude/f2-atomic",
            "dev",
            Some(sha),
            "claude",
            "standard",
            None,
            false,
            "F2 atomic rollback",
            None,
        )
        .unwrap();
        let rv = request_review(
            &ws,
            &conn,
            RequestReviewInput {
                kind: "code",
                author_peer: "claude",
                reviewer_spec: "codex",
                requested_tier: "standard",
                merge_id: None,
                item_id: None,
                branch: Some("work/claude/f2-atomic"),
                head_sha: Some(sha),
                base_sha: None,
                artifact_path: None,
                summary: "F2 standalone review",
                engine: "peer",
                send_mail: false,
                no_probe: true,
            },
        )
        .unwrap()
        .reviews
        .remove(0);

        // Simulate a write failure specifically on promoting `merges.status` to `approved`
        // (after `reviews.merge_id` and `merges.reviewer_peer` have been written).
        conn.execute_batch(
            "CREATE TRIGGER test_fail_merge_approve
             BEFORE UPDATE OF status ON merges
             WHEN NEW.status = 'approved'
             BEGIN
                 SELECT RAISE(ABORT, 'simulated promotion failure');
             END;",
        )
        .unwrap();

        let err = submit_review(
            &ws,
            &conn,
            SubmitReviewInput {
                id: rv.id,
                actor: "codex",
                verdict: "approved",
                actual_tier: Some("standard"),
                blockers_count: 0,
                important_count: 0,
                nits_count: 0,
                summary: "LGTM",
                report_path: None,
                send_mail: true,
            },
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("simulated promotion failure"),
            "promotion error must propagate: {err}"
        );

        // Verify zero partial writes persisted (rolled back atomically), zero auto-link events,
        // and zero ready-to-land mail messages sent!
        assert_eq!(
            get_review(&conn, rv.id).unwrap().merge_id,
            None,
            "failed promotion must roll back reviews.merge_id"
        );
        let mg_after = merge::get_merge(&conn, mg.id).unwrap();
        assert_eq!(mg_after.status, "pending");
        assert_eq!(
            mg_after.reviewer_peer, None,
            "failed promotion must roll back merges.reviewer_peer"
        );
        let auto_link_events: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM events WHERE kind IN ('review.merge_auto_linked', 'merge.review_auto_linked')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(auto_link_events, 0, "must NOT log auto-link event on failed promotion");
        let ready_mail: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM messages WHERE subject LIKE 'Ready to land%'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(ready_mail, 0, "must NOT send ready-to-land mail when promotion fails");

        // Also verify `auto_link_matching_reviews_for_merge` propagates & rolls back atomically.
        let err2 = auto_link_matching_reviews_for_merge(Some(&ws), &conn, mg.id, true).unwrap_err();
        assert!(
            err2.to_string().contains("simulated promotion failure"),
            "auto_link_matching_reviews_for_merge must propagate error: {err2}"
        );
        assert_eq!(get_review(&conn, rv.id).unwrap().merge_id, None);
        assert_eq!(merge::get_merge(&conn, mg.id).unwrap().reviewer_peer, None);
        let auto_link_events_after: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM events WHERE kind IN ('review.merge_auto_linked', 'merge.review_auto_linked')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(auto_link_events_after, 0);
    }

    #[test]
    fn objection_scope_distinguishes_repos_branches_and_bases_through_promotion() {
        let (_tmp, mut ws, conn) = init_git_ws_and_db();
        let root = &ws.repo_root;
        let branch = "work/claude/shared";
        let fork = root.join("sparkinfer");
        std::fs::create_dir(&fork).unwrap();
        run_git(&fork, &["init", "-b", branch]);
        run_git(&fork, &["commit", "--allow-empty", "-m", "fork only"]);
        let foreign = run_git(&fork, &["rev-parse", "HEAD"]);
        ws.config.ocr.extra_repos.push("sparkinfer".into());

        run_git(root, &["checkout", "-b", branch]);
        run_git(root, &["commit", "--allow-empty", "-m", "first"]);
        let first = run_git(root, &["rev-parse", "HEAD"]);
        run_git(root, &["commit", "--allow-empty", "-m", "fixed"]);
        let fixed = run_git(root, &["rev-parse", "HEAD"]);
        let mut mg = merge::enqueue_merge_with_options(
            &conn, None, branch, "dev", Some(&fixed), "agy", "standard", None, false, "", None,
        ).unwrap();
        let other = merge::enqueue_merge_with_options(
            &conn, None, branch, "release", Some(&first), "agy", "standard", None, false, "", None,
        ).unwrap();
        let now = now_iso();
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch,
                base_sha, head_sha, round, status, created_at, updated_at)
             VALUES ('code','claude','codex','standard',?1,NULL,?2,1,'changes_requested',?4,?4),
                    ('code','claude','codex','standard',?1,?2,?3,1,'approved',?4,?4)",
            params![branch, first, fixed, now],
        ).unwrap();
        for (name, head, linked) in [
            (format!("sparkinfer:{branch}"), None, None),
            (branch.to_owned(), Some(&foreign), None),
            (format!("other/{branch}"), Some(&first), None),
            (branch.to_owned(), Some(&first), Some(other.id)),
        ] {
            conn.execute(
                "INSERT INTO reviews (merge_id, kind, author_peer, reviewer_peer, requested_tier,
                    branch, head_sha, round, status, created_at, updated_at)
                 VALUES (?1,'code','claude','agy','standard',?2,?3,1,'changes_requested',?4,?4)",
                params![linked, name, head, now],
            ).unwrap();
        }
        mg.submitted_by = "codex".into();
        assert!(!evaluate_merge_approval(Some(&ws), &conn, &mg).unwrap().approved);
        mg.submitted_by = "agy".into();
        let eval = evaluate_merge_approval(Some(&ws), &conn, &mg).unwrap();
        assert!(eval.approved);
        assert_eq!(eval.foreign_objections.len(), 2);
        // Revalidation must not reuse a foreign classification after a scope change.
        conn.execute_batch("SAVEPOINT changed").unwrap();
        conn.execute("UPDATE reviews SET branch=?1 WHERE branch=?2",
                     params![branch, format!("sparkinfer:{branch}")]).unwrap();
        assert!(!revalidate_merge_and_reviews_in_tx(&conn, &mg, &eval.chain_reviews, Some(&eval)).unwrap());
        conn.execute_batch("ROLLBACK TO changed; RELEASE changed").unwrap();
        auto_link_matching_reviews_for_merge(Some(&ws), &conn, mg.id, true).unwrap().unwrap();
        assert_eq!(merge::get_merge(&conn, mg.id).unwrap().status, "approved");
    }

    #[test]
    fn standalone_pinned_followup_is_reused_after_dev_advances() {
        let (_tmp, ws, conn) = init_git_ws_and_db();
        let root = &ws.repo_root;
        let branch = "work/claude/standalone";
        let start = run_git(root, &["rev-parse", "HEAD"]);
        run_git(root, &["checkout", "-b", branch]);
        let submit = |base: &str, verdict: &str| {
            std::fs::write(root.join("other.rs"), verdict).unwrap();
            run_git(root, &["commit", "-am", verdict]);
            let head = run_git(root, &["rev-parse", "HEAD"]);
            // Standalone OCR requests each start at round 1. Use completed
            // local verdicts so no external OCR worker is launched.
            conn.execute(
                "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch,
                    base_sha, head_sha, round, status, review_engine, created_at, updated_at)
                 VALUES ('code','claude','codex','standard',?1,?2,?3,1,'pending','ocr',?4,?4)",
                params![branch, base, head, now_iso()],
            ).unwrap();
            submit_review(&ws, &conn, SubmitReviewInput {
                id: conn.last_insert_rowid(), actor: "codex", verdict, actual_tier: None,
                blockers_count: 0, important_count: i64::from(verdict == "changes_requested"),
                nits_count: 0, summary: verdict, report_path: None, send_mail: false,
            }).unwrap()
        };
        let first = submit(&start, "changes_requested");
        run_git(root, &["checkout", "dev"]);
        std::fs::write(root.join("lib.rs"), "fn unrelated() {}").unwrap();
        run_git(root, &["commit", "-am", "advance dev"]);
        run_git(root, &["checkout", branch]);
        let fixed = submit(first.head_sha.as_deref().unwrap(), "approved");
        let head = fixed.head_sha.as_deref();
        let mg = merge::enqueue_merge_with_options_inner(
            Some(&ws), &conn, None, branch, "dev", head, "operator", "standard", None,
            false, "operator enqueue", None, false,
        ).unwrap();
        let result = attach_or_request_merge_review_with_preflight(
            &ws, &conn, RequestReviewInput {
                kind: "code", author_peer: "claude", reviewer_spec: "codex",
                requested_tier: "standard", merge_id: Some(mg.id), item_id: None,
                branch: Some(branch), head_sha: head, base_sha: None, artifact_path: None,
                summary: "reuse", engine: "peer", send_mail: false, no_probe: true,
            }, None,
        ).unwrap();
        assert!(result.reused);
        assert_eq!(result.review.unwrap().id, fixed.id);
        assert_eq!(merge::get_merge(&conn, mg.id).unwrap().status, "approved");
        for id in [first.id, fixed.id] {
            assert_eq!(get_review(&conn, id).unwrap().merge_id, None);
        }
    }

    #[test]
    fn approved_r2_resolves_only_its_contiguous_full_branch_change_request() {
        let (_tmp, ws, conn) = init_git_ws_and_db();
        let root = &ws.repo_root;
        let branch = "work/claude/fix";
        let dev = run_git(root, &["rev-parse", "HEAD"]);
        run_git(root, &["checkout", "-b", branch]);
        let commit = |name: &str| {
            std::fs::write(root.join("other.rs"), name).unwrap();
            run_git(root, &["commit", "-am", name]);
            run_git(root, &["rev-parse", "HEAD"])
        };
        let early = commit("early");
        let first = commit("reviewed");
        let fixed = commit("fixed");
        run_git(root, &["commit", "--allow-empty", "-m", "equivalent tree"]);
        let equivalent = run_git(root, &["rev-parse", "HEAD"]);
        let later = commit("later");
        let now = now_iso();
        conn.execute(
            "INSERT INTO items (title, created_at, updated_at) VALUES ('fix', ?1, ?1)",
            params![now],
        ).unwrap();
        let item = conn.last_insert_rowid();
        let mg = merge::enqueue_merge_with_options(
            &conn, Some(item), branch, "dev", Some(&fixed), "claude", "standard", None, false, "", None,
        ).unwrap();
        conn.execute(
            "INSERT INTO reviews (item_id, kind, author_peer, reviewer_peer, requested_tier, branch,
                base_sha, head_sha, round, status, important_count, created_at, updated_at)
             VALUES (?6,'code','claude','codex','standard',?1,?2,?3,1,'changes_requested',2,?5,?5),
                    (?6,'code','claude','codex','standard',?1,?3,?4,2,'approved',0,?5,?5)",
            params![branch, dev, first, fixed, now, item],
        ).unwrap();
        let r2 = conn.last_insert_rowid();
        let evaluate = || evaluate_merge_approval(Some(&ws), &conn, &mg).unwrap();
        let hit = evaluate();
        assert_eq!(hit.kind, Some(MergeApprovalKind::DeltaChain));
        assert!(hit.approved && !hit.stale);
        assert_eq!(hit.base_review_id, Some(r2 - 1));
        assert_eq!(hit.review_id, Some(r2));
        assert_eq!(hit.chain_reviews.len(), 2);
        assert!(!evaluate_merge_approval(None, &conn, &mg).unwrap().approved);
        assert!(!evaluate_merge_approval_for_sha(Some(&ws), &conn, &mg, Some(&first)).unwrap().approved);

        // Resolution is scoped to the reviewed R2 head, even for identical trees.
        assert!(crate::ocr::check_rebase_only_equivalence(root, &dev, &fixed, &equivalent).is_some());
        assert!(!evaluate_merge_approval_for_sha(Some(&ws), &conn, &mg, Some(&equivalent)).unwrap().approved);

        // The two-round cap requires escalation after a second objection.
        conn.execute_batch("SAVEPOINT escalation; UPDATE reviews SET status='changes_requested' WHERE round=2").unwrap();
        conn.execute(
            "INSERT INTO reviews (item_id, kind, author_peer, reviewer_peer, requested_tier,
                branch, base_sha, head_sha, round, status, created_at, updated_at)
             VALUES (?1,'code','claude','codex','standard',?2,?3,?4,3,'approved',?5,?5)",
            params![item, branch, fixed, later, now],
        ).unwrap();
        assert!(!evaluate_merge_approval_for_sha(Some(&ws), &conn, &mg, Some(&later)).unwrap().approved);
        conn.execute_batch("ROLLBACK TO escalation; RELEASE escalation").unwrap();

        for change in [
            "item_id=NULL WHERE round=1",
            "item_id=NULL WHERE round=2",
            "reviewer_peer='agy' WHERE round=2",
            "author_peer='agy' WHERE round=1",
            "branch='other' WHERE round=1",
            "branch='other' WHERE round=2",
            "status='waived' WHERE round=2",
            "important_count=1 WHERE round=2",
            "blockers_count=1 WHERE round=2",
            "status='pending' WHERE round=1",
            "updated_at='9999' WHERE round=1",
            &format!("head_sha='{later}' WHERE round=1; UPDATE reviews SET base_sha='{later}' WHERE round=2"),
            &format!("base_sha='{early}' WHERE round=1"),
            &format!("head_sha='{early}' WHERE round=1"),
        ] {
            conn.execute_batch(&format!("SAVEPOINT scenario; UPDATE reviews SET {change}")).unwrap();
            assert!(!evaluate().approved, "{change}");
            conn.execute_batch("ROLLBACK TO scenario; RELEASE scenario").unwrap();
        }
        conn.execute("UPDATE reviews SET base_sha=NULL WHERE round=1", []).unwrap();
        // Item-wide round numbers can reflect other branches and intervening requests.
        for followup in [4, 5] {
            conn.execute("UPDATE reviews SET round=CASE WHEN id=?1 THEN ?2 ELSE 3 END",
                         params![r2, followup]).unwrap();
            assert!(evaluate_merge_approval(None, &conn, &mg).unwrap().approved);
        }
        let other = merge::enqueue_merge_with_options(
            &conn, None, "other", "dev", Some(&later), "claude", "standard", None, false, "", None,
        ).unwrap();
        let full = evaluate_merge_approval(None, &conn, &mg).unwrap();
        for (name, head, linked) in [
            (Some(branch.to_owned()), first.clone(), None),
            (Some(format!("refs/heads/{branch}")), first.clone(), None),
            (Some(format!("origin/{branch}")), first.clone(), None),
            (Some(branch.to_owned()), first.clone(), Some(other.id)),
            (None, fixed.to_uppercase(), None),
            (None, fixed[..9].to_uppercase(), None),
            (None, first.clone(), None),
            (None, first[..9].to_uppercase(), None),
            (None, first.clone(), Some(mg.id)),
        ] {
            conn.execute(
                "INSERT INTO reviews (merge_id, kind, author_peer, reviewer_peer, requested_tier,
                    branch, head_sha, round, status, created_at, updated_at)
                 VALUES (?1,'code','claude','agy','standard',?2,?3,1,'changes_requested',?4,?4)",
                params![linked, name, head, now],
            ).unwrap();
            let objection = conn.last_insert_rowid();
            assert!(!evaluate().approved, "{name:?} {linked:?}");
            let tx = merge::WriteTx::begin(&conn).unwrap();
            assert!(!revalidate_merge_and_reviews_in_tx(
                &conn, &mg, &full.chain_reviews, Some(&full),
            ).unwrap());
            tx.commit().unwrap();
            conn.execute("DELETE FROM reviews WHERE id=?1", params![objection]).unwrap();
        }
        // An ordinary approved chain takes precedence over the resolution fallback.
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch,
                head_sha, round, status, created_at, updated_at)
             VALUES ('code','claude','agy','standard',?1,?2,1,'approved',?3,?3)",
            params![branch, first, now],
        ).unwrap();
        let approved = conn.last_insert_rowid();
        assert_eq!(evaluate().base_review_id, Some(approved));
        conn.execute("DELETE FROM reviews WHERE id=?1", params![approved]).unwrap();
        auto_link_matching_reviews_for_merge(None, &conn, mg.id, true).unwrap().unwrap();
        assert_eq!(merge::get_merge(&conn, mg.id).unwrap().status, "approved");
        assert_eq!(get_review(&conn, r2 - 1).unwrap().merge_id, None);
        assert!(evaluate().approved);
    }

    #[test]
    fn ambiguous_short_delta_base_sha_fails_closed_in_db_only_mode() {
        // Review #2967 Finding #3: In DB-only mode (without local Git), an abbreviated delta
        // `base_sha` matching more than one recorded commit MUST fail closed so it cannot
        // falsely bridge an unreviewed gap.
        let (_tmp, _ws, conn) = test_ws_and_db();
        let now = now_iso();

        let covered_sha = "abcdef1111111111111111111111111111111111";
        let unreviewed_gap_sha = "abcdef2222222222222222222222222222222222";
        let final_sha = "9999999999999999999999999999999999999999";

        // 1. Approved full-branch review at `covered_sha`.
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, round, status, summary, created_at, updated_at)
             VALUES ('code', 'claude', 'codex', 'standard', 'work/claude/delta-amb', ?1, 1, 'approved', 'base ok', ?2, ?2)",
            params![covered_sha, now],
        )
        .unwrap();
        // 2. Unapproved/changes_requested review at another commit sharing prefix `abcdef`.
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, round, status, summary, created_at, updated_at)
             VALUES ('code', 'claude', 'codex', 'standard', 'work/claude/delta-amb', ?1, 2, 'changes_requested', 'unreviewed gap commit', ?2, ?2)",
            params![unreviewed_gap_sha, now],
        )
        .unwrap();
        // 3. Approved delta review with AMBIGUOUS abbreviated `base_sha = "abcdef"` -> `final_sha`.
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, base_sha, round, status, summary, created_at, updated_at)
             VALUES ('code', 'claude', 'codex', 'standard', 'work/claude/delta-amb', ?1, 'abcdef', 3, 'approved', 'ambiguous delta base', ?2, ?2)",
            params![final_sha, now],
        )
        .unwrap();

        let mg = merge::enqueue_merge_with_options(
            &conn,
            None,
            "work/claude/delta-amb",
            "dev",
            Some(final_sha),
            "claude",
            "standard",
            None,
            false,
            "final commit after ambiguous delta base",
            None,
        )
        .unwrap();

        let eval = evaluate_merge_approval(None, &conn, &mg).unwrap();
        assert!(
            !eval.approved,
            "ambiguous short delta base_sha 'abcdef' MUST fail closed in DB-only mode: {:?}",
            eval
        );
        assert!(!has_approved_or_waived_review(&conn, mg.id).unwrap());

        // Control: an UNAMBIGUOUS abbreviated prefix (`abcdef1111`, matching ONLY `covered_sha`) succeeds.
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, base_sha, round, status, summary, created_at, updated_at)
             VALUES ('code', 'claude', 'codex', 'standard', 'work/claude/delta-amb', ?1, 'abcdef1111', 4, 'approved', 'unambiguous delta base', ?2, ?2)",
            params![final_sha, now],
        )
        .unwrap();
        let eval_ok = evaluate_merge_approval(None, &conn, &mg).unwrap();
        assert!(
            eval_ok.approved && eval_ok.kind == Some(MergeApprovalKind::DeltaChain),
            "unambiguous prefix matching strictly one commit should still link delta: {:?}",
            eval_ok
        );
    }

    #[test]
    fn unresolvable_explicit_base_branch_returns_no_base_evidence_and_rejects_partial_range() {
        // Review #2967 Finding #4: When an explicit `merge.base_branch` cannot be resolved locally,
        // DO NOT substitute a default/configured branch (`main`/`dev`) that could have a later
        // merge-base and falsely turn a partial exact-range review into full coverage.
        let (_tmp, ws, conn) = init_git_ws_and_db();
        let root = &ws.repo_root;
        let now = now_iso();
        let dev_base = run_git(root, &["rev-parse", "dev"]);

        // Create `dev_base -> c1 -> c2`, and place a local `main` branch at `c1` (later than `dev_base`!).
        run_git(root, &["checkout", "-b", "work/claude/f4-base", &dev_base]);
        std::fs::write(root.join("unreviewed.rs"), "pub fn secret() -> i32 { 1 }\n").unwrap();
        run_git(root, &["add", "unreviewed.rs"]);
        run_git(root, &["commit", "-m", "c1 unreviewed"]);
        let c1 = run_git(root, &["rev-parse", "HEAD"]);
        run_git(root, &["branch", "main", &c1]);

        std::fs::write(root.join("reviewed.rs"), "pub fn ok() -> i32 { 2 }\n").unwrap();
        run_git(root, &["add", "reviewed.rs"]);
        run_git(root, &["commit", "-m", "c2 reviewed"]);
        let c2 = run_git(root, &["rev-parse", "HEAD"]);

        // `release-missing` does NOT exist locally -> MUST return `base_commit == None`!
        let ctx = crate::ocr::resolve_local_merge_repo_context(
            &ws,
            "work/claude/f4-base",
            "release-missing",
            Some(&c2),
        )
        .expect("repo context should resolve via c2");
        assert_eq!(
            ctx.base_commit, None,
            "unresolvable explicit base_branch MUST return no base evidence (must NOT substitute `main`)"
        );

        // Partial exact-range review `c1..c2` MUST NOT approve a merge targeting `release-missing`!
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, base_sha, round, status, summary, created_at, updated_at)
             VALUES ('code', 'claude', 'codex', 'standard', 'work/claude/f4-base', ?1, ?2, 1, 'approved', 'partial c1..c2', ?3, ?3)",
            params![c2, c1, now],
        )
        .unwrap();
        let mg = merge::enqueue_merge_with_workspace(
            &ws,
            &conn,
            None,
            "work/claude/f4-base",
            "release-missing",
            Some(&c2),
            "claude",
            "standard",
            None,
            false,
            "merge targeting missing base",
            None,
        )
        .unwrap();
        assert_eq!(mg.status, "pending");
        assert!(
            !has_approved_or_waived_review_in_workspace(&ws, &conn, mg.id).unwrap(),
            "unresolvable base_branch MUST fail closed and NEVER treat partial c1..c2 as full coverage"
        );
    }

    #[test]
    fn short_sha_and_stale_diagnostics_handle_multibyte_utf8_without_panic() {
        // Review #2967 Finding #6: Multi-byte UTF-8 characters spanning byte index 12 MUST NOT
        // panic in `short_sha`, stale approval diagnostics, or pinned-range warnings.
        assert_eq!(short_sha("aaaaaaaaaaa🦀deadbeef"), "aaaaaaaaaaa🦀");
        assert_eq!(short_sha("0123456789ééééextra"), "0123456789éé");
        assert_eq!(short_sha("🚀🔥✨🎉💡⚡🎯🔒📦🧩🌟✨extra"), "🚀🔥✨🎉💡⚡🎯🔒📦🧩🌟✨");
        assert_eq!(short_sha("short🦀"), "short🦀");
        assert_eq!(short_sha("0123456789abcdef"), "0123456789ab");

        let (_tmp, ws, conn) = test_ws_and_db();
        let now = now_iso();
        let utf8_merge_sha = "aaaaaaaaaaa🦀deadbeef";
        let utf8_rev_sha = "bbbbbbbbbbb🦀12345678";
        let utf8_base_sha = "ccccccccccc🦀base0000";

        let mg = merge::enqueue_merge_with_options(
            &conn,
            None,
            "work/claude/utf8-sha",
            "dev",
            Some(utf8_merge_sha),
            "claude",
            "standard",
            None,
            false,
            "utf8 sha merge",
            None,
        )
        .unwrap();
        conn.execute(
            "INSERT INTO reviews (kind, merge_id, author_peer, reviewer_peer, requested_tier, branch, head_sha, round, status, summary, created_at, updated_at)
             VALUES ('code', ?1, 'claude', 'codex', 'standard', 'work/claude/utf8-sha', ?2, 1, 'approved', 'old utf8 sha', ?3, ?3)",
            params![mg.id, utf8_rev_sha, now],
        )
        .unwrap();

        let eval = evaluate_merge_approval(None, &conn, &mg).unwrap();
        assert!(!eval.approved);
        assert!(eval.stale);
        assert!(eval.state_label.contains("aaaaaaaaaaa🦀"), "{}", eval.state_label);

        // Also exercise pinned-range warning truncation (`short_head` and `short_base`) on UTF-8 SHAs.
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, base_sha, round, status, summary, created_at, updated_at)
             VALUES ('code', 'claude', 'codex', 'standard', 'work/claude/utf8-pin', ?1, ?2, 1, 'approved', 'utf8 pin', ?3, ?3)",
            params![utf8_merge_sha, utf8_base_sha, now],
        )
        .unwrap();
        let mg_pin = merge::enqueue_merge_with_options(
            &conn,
            None,
            "work/claude/utf8-pin",
            "dev",
            Some(utf8_merge_sha),
            "claude",
            "standard",
            None,
            false,
            "utf8 pin merge",
            None,
        )
        .unwrap();
        let pre = MergeReviewPreflight {
            resolved_sha: Some(utf8_merge_sha.to_string()),
            verified_sha: None,
            unverified_reason: None,
            warnings: Vec::new(),
        };
        let res_pin = attach_or_request_merge_review_with_preflight(
            &ws,
            &conn,
            RequestReviewInput {
                kind: "code",
                author_peer: "claude",
                reviewer_spec: "codex",
                requested_tier: "standard",
                merge_id: Some(mg_pin.id),
                item_id: None,
                branch: Some("work/claude/utf8-pin"),
                head_sha: Some(utf8_merge_sha),
                base_sha: None,
                artifact_path: None,
                summary: "utf8 pin",
                engine: "peer",
                send_mail: false,
                no_probe: true,
            },
            Some(&pre),
        )
        .unwrap();
        assert!(res_pin.reused);
        assert!(res_pin.warnings.iter().any(|w| w.contains("ccccccccccc🦀") && w.contains("aaaaaaaaaaa🦀")));
    }

    struct BeforeLinkWriteTxHookGuard;

    impl BeforeLinkWriteTxHookGuard {
        fn install(f: impl FnMut(&Connection) + 'static) -> Self {
            TEST_BEFORE_LINK_WRITE_TX_HOOK.with(|slot| {
                *slot.borrow_mut() = Some(Box::new(f));
            });
            Self
        }
    }

    impl Drop for BeforeLinkWriteTxHookGuard {
        fn drop(&mut self) {
            TEST_BEFORE_LINK_WRITE_TX_HOOK.with(|slot| {
                *slot.borrow_mut() = None;
            });
        }
    }

    #[test]
    fn toctou_concurrent_mutations_before_write_tx_are_rejected_across_all_three_link_paths() {
        // Review #2977 Finding #1: If another connection modifies the target merge row or any
        // review in the evaluated approval chain between evaluation and acquiring `WriteTx`,
        // all three link/promote paths MUST abort/skip cleanly without promoting stale evidence
        // or overwriting newer state.
        let (_tmp, ws, conn) = test_ws_and_db();
        let db_path = ws.db_path.clone();
        let now = now_iso();

        let sha_old = "a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1";
        let sha_old_abbrev = &sha_old[..10];
        let sha_new = "b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2";

        let count_link_or_status_events = |c: &Connection| -> i64 {
            c.query_row(
                "SELECT COUNT(*) FROM events
                 WHERE kind IN ('merge.status', 'merge.review_auto_linked', 'review.merge_auto_linked', 'merge.review_reused', 'merge.review_skipped_pinned')",
                [],
                |r| r.get(0),
            )
            .unwrap()
        };

        // --- Path A1: `auto_link_matching_reviews_for_merge` when `merges.head_sha` moves ---
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, round, status, summary, created_at, updated_at)
             VALUES ('code', 'claude', 'codex', 'standard', 'work/claude/toctou-a1', ?1, 1, 'approved', 'ok', ?2, ?2)",
            params![sha_old, now],
        )
        .unwrap();
        let rv_a1 = conn.last_insert_rowid();
        let mg_a1 = merge::enqueue_merge_with_options_inner(
            None, &conn, None, "work/claude/toctou-a1", "dev", Some(sha_old_abbrev),
            "claude", "standard", None, false, "toctou a1", None, false,
        )
        .unwrap();
        let events_before = count_link_or_status_events(&conn);
        {
            let db_p = db_path.clone();
            let mid = mg_a1.id;
            let _guard = BeforeLinkWriteTxHookGuard::install(move |_| {
                let conn2 = crate::db::open_db(&db_p).unwrap();
                conn2
                    .execute(
                        "UPDATE merges SET head_sha = ?1 WHERE id = ?2",
                        params![sha_new, mid],
                    )
                    .unwrap();
            });
            let res = auto_link_matching_reviews_for_merge(None, &conn, mg_a1.id, true).unwrap();
            assert!(res.is_none(), "stale head_sha must skip auto-link cleanly");
        }
        let mg_a1_after = merge::get_merge(&conn, mg_a1.id).unwrap();
        assert_eq!(mg_a1_after.status, "pending");
        assert_eq!(mg_a1_after.head_sha.as_deref(), Some(sha_new), "must not overwrite newer SHA with old canonical SHA");
        assert_eq!(mg_a1_after.reviewer_peer, None);
        assert_eq!(get_review(&conn, rv_a1).unwrap().merge_id, None);
        assert_eq!(count_link_or_status_events(&conn), events_before);

        // --- Path A2: `auto_link_matching_reviews_for_merge` when selected review is revoked ---
        let sha_a2 = "a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2";
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, round, status, summary, created_at, updated_at)
             VALUES ('code', 'claude', 'codex', 'standard', 'work/claude/toctou-a2', ?1, 1, 'approved', 'ok', ?2, ?2)",
            params![sha_a2, now],
        )
        .unwrap();
        let rv_a2 = conn.last_insert_rowid();
        let mg_a2 = merge::enqueue_merge_with_options_inner(
            None, &conn, None, "work/claude/toctou-a2", "dev", Some(sha_a2),
            "claude", "standard", None, false, "toctou a2", None, false,
        )
        .unwrap();
        {
            let db_p = db_path.clone();
            let _guard = BeforeLinkWriteTxHookGuard::install(move |_| {
                let conn2 = crate::db::open_db(&db_p).unwrap();
                conn2
                    .execute(
                        "UPDATE reviews SET status = 'changes_requested' WHERE id = ?1",
                        params![rv_a2],
                    )
                    .unwrap();
            });
            let res = auto_link_matching_reviews_for_merge(None, &conn, mg_a2.id, true).unwrap();
            assert!(res.is_none(), "revoked review must skip auto-link cleanly");
        }
        let mg_a2_after = merge::get_merge(&conn, mg_a2.id).unwrap();
        assert_eq!(mg_a2_after.status, "pending");
        assert_eq!(mg_a2_after.reviewer_peer, None);
        assert_eq!(get_review(&conn, rv_a2).unwrap().merge_id, None);
        assert_eq!(count_link_or_status_events(&conn), events_before);

        // --- Path A3: multi-hop delta chain where ROOT review (not direct base_review_id) is revoked ---
        let c1 = "c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1";
        let c2 = "c2c2c2c2c2c2c2c2c2c2c2c2c2c2c2c2c2c2c2c2";
        let c3 = "c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3";
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, round, status, summary, created_at, updated_at)
             VALUES ('code', 'claude', 'codex', 'standard', 'work/claude/toctou-chain', ?1, 1, 'approved', 'root c1', ?2, ?2)",
            params![c1, now],
        )
        .unwrap();
        let rv_root = conn.last_insert_rowid();
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, base_sha, round, status, summary, created_at, updated_at)
             VALUES ('code', 'claude', 'codex', 'standard', 'work/claude/toctou-chain', ?1, ?2, 2, 'approved', 'delta c1..c2', ?3, ?3)",
            params![c2, c1, now],
        )
        .unwrap();
        let rv_mid = conn.last_insert_rowid();
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, base_sha, round, status, summary, created_at, updated_at)
             VALUES ('code', 'claude', 'codex', 'standard', 'work/claude/toctou-chain', ?1, ?2, 3, 'approved', 'delta c2..c3', ?3, ?3)",
            params![c3, c2, now],
        )
        .unwrap();
        let rv_tip = conn.last_insert_rowid();
        let mg_chain = merge::enqueue_merge_with_options_inner(
            None, &conn, None, "work/claude/toctou-chain", "dev", Some(c3),
            "claude", "standard", None, false, "toctou chain", None, false,
        )
        .unwrap();
        {
            let db_p = db_path.clone();
            let _guard = BeforeLinkWriteTxHookGuard::install(move |_| {
                let conn2 = crate::db::open_db(&db_p).unwrap();
                conn2
                    .execute(
                        "UPDATE reviews SET status = 'cancelled' WHERE id = ?1",
                        params![rv_root],
                    )
                    .unwrap();
            });
            let res = auto_link_matching_reviews_for_merge(None, &conn, mg_chain.id, true).unwrap();
            assert!(res.is_none(), "revoking root review in multi-hop chain must abort promotion");
        }
        let mg_chain_after = merge::get_merge(&conn, mg_chain.id).unwrap();
        assert_eq!(mg_chain_after.status, "pending");
        assert_eq!(mg_chain_after.reviewer_peer, None);
        assert_eq!(get_review(&conn, rv_root).unwrap().merge_id, None);
        assert_eq!(get_review(&conn, rv_mid).unwrap().merge_id, None);
        assert_eq!(get_review(&conn, rv_tip).unwrap().merge_id, None);
        assert_eq!(count_link_or_status_events(&conn), events_before);

        // --- Path B1 & B2: `auto_link_open_merges_for_approved_review` ---
        let sha_b1 = "b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1";
        let sha_b1_moved = "b9b9b9b9b9b9b9b9b9b9b9b9b9b9b9b9b9b9b9b9";
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, round, status, summary, created_at, updated_at)
             VALUES ('code', 'claude', 'codex', 'standard', 'work/claude/toctou-b1', ?1, 1, 'approved', 'ok b1', ?2, ?2)",
            params![sha_b1, now],
        )
        .unwrap();
        let rv_b1_id = conn.last_insert_rowid();
        let rv_b1 = get_review(&conn, rv_b1_id).unwrap();
        let mg_b1 = merge::enqueue_merge_with_options_inner(
            None, &conn, None, "work/claude/toctou-b1", "dev", Some(sha_b1),
            "claude", "standard", None, false, "toctou b1", None, false,
        )
        .unwrap();
        {
            let db_p = db_path.clone();
            let mid = mg_b1.id;
            let _guard = BeforeLinkWriteTxHookGuard::install(move |_| {
                let conn2 = crate::db::open_db(&db_p).unwrap();
                conn2
                    .execute(
                        "UPDATE merges SET head_sha = ?1 WHERE id = ?2",
                        params![sha_b1_moved, mid],
                    )
                    .unwrap();
            });
            let linked =
                auto_link_open_merges_for_approved_review(&ws, &conn, &rv_b1, "codex", &now)
                    .unwrap();
            assert_eq!(linked, None, "stale open merge head_sha must be skipped cleanly");
        }
        let mg_b1_after = merge::get_merge(&conn, mg_b1.id).unwrap();
        assert_eq!(mg_b1_after.status, "pending");
        assert_eq!(mg_b1_after.head_sha.as_deref(), Some(sha_b1_moved));
        assert_eq!(mg_b1_after.reviewer_peer, None);
        assert_eq!(get_review(&conn, rv_b1_id).unwrap().merge_id, None);
        assert_eq!(count_link_or_status_events(&conn), events_before);

        // Path B2: review status revoked concurrently before `WriteTx`.
        let sha_b2 = "b3b3b3b3b3b3b3b3b3b3b3b3b3b3b3b3b3b3b3b3";
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, round, status, summary, created_at, updated_at)
             VALUES ('code', 'claude', 'codex', 'standard', 'work/claude/toctou-b2', ?1, 1, 'approved', 'ok b2', ?2, ?2)",
            params![sha_b2, now],
        )
        .unwrap();
        let rv_b2_id = conn.last_insert_rowid();
        let rv_b2 = get_review(&conn, rv_b2_id).unwrap();
        let mg_b2 = merge::enqueue_merge_with_options_inner(
            None, &conn, None, "work/claude/toctou-b2", "dev", Some(sha_b2),
            "claude", "standard", None, false, "toctou b2", None, false,
        )
        .unwrap();
        {
            let db_p = db_path.clone();
            let _guard = BeforeLinkWriteTxHookGuard::install(move |_| {
                let conn2 = crate::db::open_db(&db_p).unwrap();
                conn2
                    .execute(
                        "UPDATE reviews SET status = 'cancelled' WHERE id = ?1",
                        params![rv_b2_id],
                    )
                    .unwrap();
            });
            let linked =
                auto_link_open_merges_for_approved_review(&ws, &conn, &rv_b2, "codex", &now)
                    .unwrap();
            assert_eq!(linked, None, "revoked review must skip open-merge promotion");
        }
        let mg_b2_after = merge::get_merge(&conn, mg_b2.id).unwrap();
        assert_eq!(mg_b2_after.status, "pending");
        assert_eq!(mg_b2_after.reviewer_peer, None);
        assert_eq!(get_review(&conn, rv_b2_id).unwrap().merge_id, None);
        assert_eq!(count_link_or_status_events(&conn), events_before);

        // Path B3: concurrent `merges.reviewer_peer` reroute before `WriteTx` must not be overwritten.
        let sha_b3 = "b4b4b4b4b4b4b4b4b4b4b4b4b4b4b4b4b4b4b4b4";
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, round, status, summary, created_at, updated_at)
             VALUES ('code', 'claude', 'codex', 'standard', 'work/claude/toctou-b3', ?1, 1, 'approved', 'ok b3', ?2, ?2)",
            params![sha_b3, now],
        )
        .unwrap();
        let rv_b3_id = conn.last_insert_rowid();
        let rv_b3 = get_review(&conn, rv_b3_id).unwrap();
        let mg_b3 = merge::enqueue_merge_with_options_inner(
            None, &conn, None, "work/claude/toctou-b3", "dev", Some(sha_b3),
            "claude", "standard", None, false, "toctou b3", None, false,
        )
        .unwrap();
        {
            let db_p = db_path.clone();
            let mid = mg_b3.id;
            let _guard = BeforeLinkWriteTxHookGuard::install(move |_| {
                let conn2 = crate::db::open_db(&db_p).unwrap();
                conn2
                    .execute(
                        "UPDATE merges SET reviewer_peer = 'agy' WHERE id = ?1",
                        params![mid],
                    )
                    .unwrap();
            });
            let linked =
                auto_link_open_merges_for_approved_review(&ws, &conn, &rv_b3, "codex", &now)
                    .unwrap();
            assert_eq!(
                linked, None,
                "concurrent reviewer_peer reroute must abort open-merge promotion"
            );
        }
        let mg_b3_after = merge::get_merge(&conn, mg_b3.id).unwrap();
        assert_eq!(mg_b3_after.status, "pending");
        assert_eq!(mg_b3_after.reviewer_peer.as_deref(), Some("agy"));
        assert_eq!(get_review(&conn, rv_b3_id).unwrap().merge_id, None);
        assert_eq!(count_link_or_status_events(&conn), events_before);

        // --- Path C1 & C2: `attach_or_request_merge_review_with_preflight` full-branch reuse ---
        let sha_c1 = "d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1";
        let sha_c1_moved = "d9d9d9d9d9d9d9d9d9d9d9d9d9d9d9d9d9d9d9d9";
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, round, status, summary, created_at, updated_at)
             VALUES ('code', 'claude', 'codex', 'standard', 'work/claude/toctou-c1', ?1, 1, 'approved', 'ok c1', ?2, ?2)",
            params![sha_c1, now],
        )
        .unwrap();
        let rv_c1 = conn.last_insert_rowid();
        let mg_c1 = merge::enqueue_merge_with_options_inner(
            None, &conn, None, "work/claude/toctou-c1", "dev", Some(sha_c1),
            "claude", "standard", None, false, "toctou c1", None, false,
        )
        .unwrap();
        {
            let db_p = db_path.clone();
            let mid = mg_c1.id;
            let _guard = BeforeLinkWriteTxHookGuard::install(move |_| {
                let conn2 = crate::db::open_db(&db_p).unwrap();
                conn2
                    .execute(
                        "UPDATE merges SET head_sha = ?1 WHERE id = ?2",
                        params![sha_c1_moved, mid],
                    )
                    .unwrap();
            });
            let pre = MergeReviewPreflight {
                resolved_sha: Some(sha_c1.to_string()),
                verified_sha: Some(sha_c1.to_string()),
                unverified_reason: None,
                warnings: Vec::new(),
            };
            let err = attach_or_request_merge_review_with_preflight(
                &ws,
                &conn,
                RequestReviewInput {
                    kind: "code",
                    author_peer: "claude",
                    reviewer_spec: "codex",
                    requested_tier: "standard",
                    merge_id: Some(mg_c1.id),
                    item_id: None,
                    branch: Some("work/claude/toctou-c1"),
                    head_sha: Some(sha_c1),
                    base_sha: None,
                    artifact_path: None,
                    summary: "toctou c1",
                    engine: "peer",
                    send_mail: false,
                    no_probe: true,
                },
                Some(&pre),
            )
            .unwrap_err();
            assert!(
                err.to_string().contains("concurrent modification"),
                "must fail closed on stale merge snapshot: {err}"
            );
        }
        let mg_c1_after = merge::get_merge(&conn, mg_c1.id).unwrap();
        assert_eq!(mg_c1_after.status, "pending");
        assert_eq!(mg_c1_after.head_sha.as_deref(), Some(sha_c1_moved));
        assert_eq!(mg_c1_after.reviewer_peer, None);
        assert_eq!(get_review(&conn, rv_c1).unwrap().merge_id, None);
        assert_eq!(count_link_or_status_events(&conn), events_before);

        // Path C2: pinned-range covering reuse when covering review is concurrently revoked.
        let (_git_tmp, git_ws, git_conn) = init_git_ws_and_db();
        let root = &git_ws.repo_root;
        let dev_base = run_git(root, &["rev-parse", "dev"]);
        run_git(root, &["checkout", "-b", "work/claude/toctou-c2", &dev_base]);
        std::fs::write(root.join("t1.rs"), "pub fn t1() -> i32 { 1 }\n").unwrap();
        run_git(root, &["add", "t1.rs"]);
        run_git(root, &["commit", "-m", "t1"]);
        let g1 = run_git(root, &["rev-parse", "HEAD"]);
        std::fs::write(root.join("t2.rs"), "pub fn t2() -> i32 { 2 }\n").unwrap();
        run_git(root, &["add", "t2.rs"]);
        run_git(root, &["commit", "-m", "t2"]);
        let g2 = run_git(root, &["rev-parse", "HEAD"]);

        git_conn
            .execute(
                "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, round, status, summary, created_at, updated_at)
                 VALUES ('code', 'claude', 'agy', 'standard', 'work/claude/toctou-c2', ?1, 1, 'approved', 'full agy', ?2, ?2)",
                params![g2, now],
            )
            .unwrap();
        let rv_cover_id = git_conn.last_insert_rowid();
        git_conn
            .execute(
                "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, base_sha, round, status, summary, created_at, updated_at)
                 VALUES ('code', 'claude', 'codex', 'standard', 'work/claude/toctou-c2', ?1, ?2, 1, 'approved', 'partial codex', ?3, ?3)",
                params![g2, g1, now],
            )
            .unwrap();
        let mg_c2 = merge::enqueue_merge_with_options_inner(
            Some(&git_ws), &git_conn, None, "work/claude/toctou-c2", "dev", Some(&g2),
            "claude", "standard", None, false, "toctou c2", None, false,
        )
        .unwrap();
        let git_events_before = count_link_or_status_events(&git_conn);
        {
            let db_p = git_ws.db_path.clone();
            let _guard = BeforeLinkWriteTxHookGuard::install(move |_| {
                let conn2 = crate::db::open_db(&db_p).unwrap();
                conn2
                    .execute(
                        "UPDATE reviews SET status = 'changes_requested' WHERE id = ?1",
                        params![rv_cover_id],
                    )
                    .unwrap();
            });
            let err = attach_or_request_merge_review(
                &git_ws,
                &git_conn,
                RequestReviewInput {
                    kind: "code",
                    author_peer: "claude",
                    reviewer_spec: "codex",
                    requested_tier: "standard",
                    merge_id: Some(mg_c2.id),
                    item_id: None,
                    branch: Some("work/claude/toctou-c2"),
                    head_sha: Some(&g2),
                    base_sha: None,
                    artifact_path: None,
                    summary: "toctou c2",
                    engine: "peer",
                    send_mail: false,
                    no_probe: true,
                },
            )
            .unwrap_err();
            assert!(
                err.to_string().contains("concurrent modification"),
                "must fail closed when covering review is revoked concurrently: {err}"
            );
        }
        let mg_c2_after = merge::get_merge(&git_conn, mg_c2.id).unwrap();
        assert_eq!(mg_c2_after.status, "pending");
        assert_eq!(mg_c2_after.reviewer_peer, None);
        assert_eq!(get_review(&git_conn, rv_cover_id).unwrap().merge_id, None);
        assert_eq!(count_link_or_status_events(&git_conn), git_events_before);
    }

    #[test]
    fn audit_event_insert_failure_rolls_back_state_atomically_across_all_three_link_paths() {
        // Review #2977 Finding #2: `merge::log_merge_status_event` and `db::log_event` MUST run
        // inside `WriteTx` before `tx.commit()` across all three link/promote paths so any audit
        // insert failure rolls back merge status/head_sha/reviewer_peer, reviews.merge_id, and
        // earlier events in the same transaction atomically.
        let (_tmp, ws, conn) = test_ws_and_db();
        let now = now_iso();

        // Fail specifically on the SECOND audit insert in each path (`merge.review_reused`,
        // `merge.review_auto_linked`, `review.merge_auto_linked`) so we prove BOTH state updates
        // AND the preceding `merge.status` event roll back together atomically!
        conn.execute_batch(
            "CREATE TRIGGER test_fail_link_audit_events
             BEFORE INSERT ON events
             WHEN NEW.kind IN ('merge.review_reused', 'merge.review_auto_linked', 'review.merge_auto_linked')
             BEGIN
                 SELECT RAISE(ABORT, 'simulated audit event failure');
             END;",
        )
        .unwrap();

        let count_tx_events = |c: &Connection| -> i64 {
            c.query_row(
                "SELECT COUNT(*) FROM events
                 WHERE kind IN ('merge.status', 'merge.review_reused', 'merge.review_auto_linked', 'review.merge_auto_linked')",
                [],
                |r| r.get(0),
            )
            .unwrap()
        };

        // --- Path 1: `attach_or_request_merge_review_with_preflight` (full-branch reuse) ---
        let sha1 = "e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1";
        let sha1_abbrev = &sha1[..10];
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, round, status, summary, created_at, updated_at)
             VALUES ('code', 'claude', 'codex', 'standard', 'work/claude/ev-1', ?1, 1, 'approved', 'ok1', ?2, ?2)",
            params![sha1, now],
        )
        .unwrap();
        let rv1 = conn.last_insert_rowid();
        let mg1 = merge::enqueue_merge_with_options_inner(
            None, &conn, None, "work/claude/ev-1", "dev", Some(sha1_abbrev),
            "claude", "standard", None, false, "ev 1", None, false,
        )
        .unwrap();
        let pre1 = MergeReviewPreflight {
            resolved_sha: Some(sha1_abbrev.to_string()),
            verified_sha: None,
            unverified_reason: None,
            warnings: Vec::new(),
        };
        let err1 = attach_or_request_merge_review_with_preflight(
            &ws,
            &conn,
            RequestReviewInput {
                kind: "code",
                author_peer: "claude",
                reviewer_spec: "codex",
                requested_tier: "standard",
                merge_id: Some(mg1.id),
                item_id: None,
                branch: Some("work/claude/ev-1"),
                head_sha: Some(sha1_abbrev),
                base_sha: None,
                artifact_path: None,
                summary: "ev 1",
                engine: "peer",
                send_mail: false,
                no_probe: true,
            },
            Some(&pre1),
        )
        .unwrap_err();
        assert!(err1.to_string().contains("simulated audit event failure"), "{err1}");
        let mg1_after = merge::get_merge(&conn, mg1.id).unwrap();
        assert_eq!(mg1_after.status, "pending", "merges.status must roll back");
        assert_eq!(mg1_after.reviewer_peer, None, "merges.reviewer_peer must roll back");
        assert_eq!(mg1_after.head_sha.as_deref(), Some(sha1_abbrev), "merges.head_sha must roll back");
        assert_eq!(get_review(&conn, rv1).unwrap().merge_id, None, "reviews.merge_id must roll back");
        assert_eq!(count_tx_events(&conn), 0, "preceding merge.status event must roll back atomically");

        // --- Path 2: `auto_link_matching_reviews_for_merge` ---
        let err2 = auto_link_matching_reviews_for_merge(None, &conn, mg1.id, true).unwrap_err();
        assert!(err2.to_string().contains("simulated audit event failure"), "{err2}");
        let mg1_after2 = merge::get_merge(&conn, mg1.id).unwrap();
        assert_eq!(mg1_after2.status, "pending");
        assert_eq!(mg1_after2.reviewer_peer, None);
        assert_eq!(mg1_after2.head_sha.as_deref(), Some(sha1_abbrev));
        assert_eq!(get_review(&conn, rv1).unwrap().merge_id, None);
        assert_eq!(count_tx_events(&conn), 0);

        // --- Path 3: `auto_link_open_merges_for_approved_review` (via `submit_review`) ---
        let sha3 = "e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3";
        let sha3_abbrev = &sha3[..10];
        let mg3 = merge::enqueue_merge_with_options_inner(
            None, &conn, None, "work/claude/ev-3", "dev", Some(sha3_abbrev),
            "claude", "standard", None, false, "ev 3", None, false,
        )
        .unwrap();
        let rv3 = request_review(
            &ws,
            &conn,
            RequestReviewInput {
                kind: "code",
                author_peer: "claude",
                reviewer_spec: "codex",
                requested_tier: "standard",
                merge_id: None,
                item_id: None,
                branch: Some("work/claude/ev-3"),
                head_sha: Some(sha3),
                base_sha: None,
                artifact_path: None,
                summary: "ev 3 standalone",
                engine: "peer",
                send_mail: false,
                no_probe: true,
            },
        )
        .unwrap()
        .reviews
        .remove(0);
        let err3 = submit_review(
            &ws,
            &conn,
            SubmitReviewInput {
                id: rv3.id,
                actor: "codex",
                verdict: "approved",
                actual_tier: Some("standard"),
                blockers_count: 0,
                important_count: 0,
                nits_count: 0,
                summary: "LGTM",
                report_path: None,
                send_mail: true,
            },
        )
        .unwrap_err();
        assert!(err3.to_string().contains("simulated audit event failure"), "{err3}");
        let mg3_after = merge::get_merge(&conn, mg3.id).unwrap();
        assert_eq!(mg3_after.status, "pending");
        assert_eq!(mg3_after.reviewer_peer, None);
        assert_eq!(mg3_after.head_sha.as_deref(), Some(sha3_abbrev));
        assert_eq!(get_review(&conn, rv3.id).unwrap().merge_id, None);
        assert_eq!(count_tx_events(&conn), 0);
        let ready_mail: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM messages WHERE subject LIKE 'Ready to land%'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(ready_mail, 0, "must not send ready-to-land mail on rolled-back audit event");

        // --- Path 1b: `attach_or_request_merge_review_with_preflight` (pinned-range covering reuse) ---
        let (_git_tmp, git_ws, git_conn) = init_git_ws_and_db();
        let root = &git_ws.repo_root;
        let dev_base = run_git(root, &["rev-parse", "dev"]);
        run_git(root, &["checkout", "-b", "work/claude/ev-pin", &dev_base]);
        std::fs::write(root.join("p1.rs"), "pub fn p1() -> i32 { 1 }\n").unwrap();
        run_git(root, &["add", "p1.rs"]);
        run_git(root, &["commit", "-m", "p1"]);
        let p1 = run_git(root, &["rev-parse", "HEAD"]);
        std::fs::write(root.join("p2.rs"), "pub fn p2() -> i32 { 2 }\n").unwrap();
        run_git(root, &["add", "p2.rs"]);
        run_git(root, &["commit", "-m", "p2"]);
        let p2 = run_git(root, &["rev-parse", "HEAD"]);

        git_conn
            .execute(
                "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, round, status, summary, created_at, updated_at)
                 VALUES ('code', 'claude', 'agy', 'standard', 'work/claude/ev-pin', ?1, 1, 'approved', 'full agy', ?2, ?2)",
                params![p2, now],
            )
            .unwrap();
        let rv_cover = git_conn.last_insert_rowid();
        git_conn
            .execute(
                "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, base_sha, round, status, summary, created_at, updated_at)
                 VALUES ('code', 'claude', 'codex', 'standard', 'work/claude/ev-pin', ?1, ?2, 1, 'approved', 'partial codex', ?3, ?3)",
                params![p2, p1, now],
            )
            .unwrap();
        let mg_pin = merge::enqueue_merge_with_options_inner(
            Some(&git_ws), &git_conn, None, "work/claude/ev-pin", "dev", Some(&p2),
            "claude", "standard", None, false, "ev pin", None, false,
        )
        .unwrap();
        git_conn
            .execute_batch(
                "CREATE TRIGGER test_fail_pin_audit
                 BEFORE INSERT ON events
                 WHEN NEW.kind = 'merge.review_reused'
                 BEGIN
                     SELECT RAISE(ABORT, 'simulated pinned audit failure');
                 END;",
            )
            .unwrap();
        let err_pin = attach_or_request_merge_review(
            &git_ws,
            &git_conn,
            RequestReviewInput {
                kind: "code",
                author_peer: "claude",
                reviewer_spec: "codex",
                requested_tier: "standard",
                merge_id: Some(mg_pin.id),
                item_id: None,
                branch: Some("work/claude/ev-pin"),
                head_sha: Some(&p2),
                base_sha: None,
                artifact_path: None,
                summary: "ev pin",
                engine: "peer",
                send_mail: false,
                no_probe: true,
            },
        )
        .unwrap_err();
        assert!(err_pin.to_string().contains("simulated pinned audit failure"), "{err_pin}");
        let mg_pin_after = merge::get_merge(&git_conn, mg_pin.id).unwrap();
        assert_eq!(mg_pin_after.status, "pending");
        assert_eq!(mg_pin_after.reviewer_peer, None);
        assert_eq!(get_review(&git_conn, rv_cover).unwrap().merge_id, None);
        assert_eq!(count_tx_events(&git_conn), 0);
    }
}
