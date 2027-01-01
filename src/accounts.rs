use crate::config::Workspace;
use crate::db::log_event;
use crate::mail;
use crate::models::{now_iso, AccountRecord};
use crate::sessions;
use crate::tmux;
use crate::usage::{self, account_past_reset, effective_remaining};
use anyhow::{bail, Result};
use chrono::{DateTime, Local, Utc};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde::Serialize;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Serialize)]
pub struct AccountSwitchOutcome {
    pub peer_id: String,
    pub from_account: String,
    pub to_account: String,
    pub relaunched: bool,
    pub probed: bool,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct RecheckOutcome {
    pub peer_id: String,
    pub active_account: String,
    pub cleared_exhaustion: usize,
    pub probed: bool,
    pub switched_to: Option<String>,
}

pub fn list_accounts(conn: &Connection, peer_filter: Option<&str>) -> Result<Vec<AccountRecord>> {
    let sql = if peer_filter.is_some() {
        "SELECT peer_id, account_id, plan_usd, is_active, five_hour_remaining_pct,
                five_hour_resets_at, weekly_remaining_pct, weekly_resets_at,
                secondary_pool_remaining_pct, credits_balance, exhausted, exhausted_at,
                last_checked_at, last_switched_at, source, raw_note
         FROM accounts WHERE peer_id = ?1
         ORDER BY is_active DESC, account_id ASC"
    } else {
        "SELECT peer_id, account_id, plan_usd, is_active, five_hour_remaining_pct,
                five_hour_resets_at, weekly_remaining_pct, weekly_resets_at,
                secondary_pool_remaining_pct, credits_balance, exhausted, exhausted_at,
                last_checked_at, last_switched_at, source, raw_note
         FROM accounts
         ORDER BY peer_id ASC, is_active DESC, account_id ASC"
    };
    let mut stmt = conn.prepare(sql)?;
    let map_row = |r: &rusqlite::Row<'_>| -> rusqlite::Result<AccountRecord> {
        Ok(AccountRecord {
            peer_id: r.get(0)?,
            account_id: r.get(1)?,
            plan_usd: r.get(2)?,
            is_active: r.get::<_, i64>(3)? != 0,
            five_hour_remaining_pct: r.get(4)?,
            five_hour_resets_at: r.get(5)?,
            weekly_remaining_pct: r.get(6)?,
            weekly_resets_at: r.get(7)?,
            secondary_pool_remaining_pct: r.get(8)?,
            credits_balance: r.get(9)?,
            exhausted: r.get::<_, i64>(10)? != 0,
            exhausted_at: r.get(11)?,
            last_checked_at: r.get(12)?,
            last_switched_at: r.get(13)?,
            source: r.get(14)?,
            raw_note: r.get(15)?,
        })
    };

    let mut out = Vec::new();
    if let Some(p) = peer_filter {
        let rows = stmt.query_map(params![p], map_row)?;
        for r in rows {
            out.push(r?);
        }
    } else {
        let rows = stmt.query_map([], map_row)?;
        for r in rows {
            out.push(r?);
        }
    }
    Ok(out)
}

pub fn active_account_id(conn: &Connection, peer_id: &str) -> Result<String> {
    let found: Option<String> = conn
        .query_row(
            "SELECT account_id FROM accounts WHERE peer_id = ?1 AND is_active = 1 LIMIT 1",
            params![peer_id],
            |r| r.get(0),
        )
        .optional()?;
    Ok(found.unwrap_or_else(|| "default".to_string()))
}

/// Choose the best bidirectional failover target in a peer's account pool.
/// Respects `failover_cooldown_secs` so two exhausted accounts never ping-pong endlessly.
pub fn pick_failover_candidate(
    accounts: &[AccountRecord],
    failover_below_pct: f64,
    cooldown_secs: u64,
    now: DateTime<Utc>,
) -> Option<AccountRecord> {
    let mut candidates: Vec<(i32, f64, &AccountRecord)> = Vec::new();
    for acc in accounts {
        if acc.is_active {
            continue;
        }
        let past_reset = account_past_reset(acc, now);
        if acc.exhausted && !past_reset {
            // Check if exhaustion cooldown expired AND we have no known future reset
            let recently_exhausted = acc
                .exhausted_at
                .as_deref()
                .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
                .map(|dt| (now - dt.with_timezone(&Utc)).num_seconds() < cooldown_secs as i64)
                .unwrap_or(true);
            let known_future_reset = acc
                .weekly_resets_at
                .as_deref()
                .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
                .map(|dt| dt.with_timezone(&Utc) > now)
                .unwrap_or(false);
            if recently_exhausted || known_future_reset {
                continue;
            }
        }
        // Also guard against switching right back to an account switched out within cooldown
        if !past_reset {
            if let Some(last_sw) = acc
                .last_switched_at
                .as_deref()
                .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
            {
                if (now - last_sw.with_timezone(&Utc)).num_seconds() < cooldown_secs as i64
                    && acc.exhausted
                {
                    continue;
                }
            }
        }

        if past_reset {
            // Freshly reset account gets highest priority!
            candidates.push((3, 100.0, acc));
        } else if let Some(rem) = effective_remaining(acc, now) {
            if rem > failover_below_pct {
                candidates.push((2, rem, acc));
            }
        } else {
            // Never checked yet -> "try switch and see"!
            candidates.push((1, 50.0, acc));
        }
    }

    candidates.sort_by(|a, b| {
        b.0.cmp(&a.0)
            .then_with(|| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal))
            .then_with(|| a.2.account_id.cmp(&b.2.account_id))
    });
    candidates.first().map(|(_, _, a)| (*a).clone())
}

/// Switch a peer's active account, relaunching its tmux pane with `--resume` so context persists.
pub fn switch_account(
    ws: &Workspace,
    conn: &Connection,
    peer_id: &str,
    target_account: Option<&str>,
    reason: &str,
    probe_after: bool,
    notify_master: bool,
) -> Result<AccountSwitchOutcome> {
    switch_account_impl(ws, conn, peer_id, target_account, reason, probe_after, notify_master, false)?
        .ok_or_else(|| anyhow::anyhow!(tmux::INPUT_REFUSED))
}

#[allow(clippy::too_many_arguments)]
fn switch_account_impl(
    ws: &Workspace,
    conn: &Connection,
    peer_id: &str,
    target_account: Option<&str>,
    reason: &str,
    probe_after: bool,
    notify_master: bool,
    automatic: bool,
) -> Result<Option<AccountSwitchOutcome>> {
    let Some(input_guard) = tmux::try_peer_input_lock(ws, conn, peer_id)? else { return Ok(None); };
    let peer_cfg = ws
        .config
        .peers
        .get(peer_id)
        .ok_or_else(|| anyhow::anyhow!("unknown peer '{peer_id}'"))?;
    let accounts = list_accounts(conn, Some(peer_id))?;
    if accounts.len() < 2 && target_account.is_none() {
        bail!(
            "peer '{}' only has {} configured account(s); add [[peers.{}.accounts]] in peerswarm.toml",
            peer_id,
            accounts.len(),
            peer_id
        );
    }

    let from_account = active_account_id(conn, peer_id)?;
    let chosen_id = match target_account {
        Some(id) => {
            if peer_cfg.find_account(id).is_none() {
                bail!(
                    "unknown account '{}' for peer '{}' (configured: {})",
                    id,
                    peer_id,
                    accounts
                        .iter()
                        .map(|a| a.account_id.as_str())
                        .collect::<Vec<_>>()
                        .join(", ")
                );
            }
            id.to_string()
        }
        None => {
            // Pick best candidate; if none passes cooldown, pick next account in round-robin order
            if let Some(best) = pick_failover_candidate(
                &accounts,
                ws.config.budget.failover_below_pct,
                ws.config.budget.failover_cooldown_secs,
                Utc::now(),
            ) {
                best.account_id
            } else {
                accounts
                    .iter()
                    .find(|a| a.account_id != from_account)
                    .map(|a| a.account_id.clone())
                    .ok_or_else(|| anyhow::anyhow!("no alternate account configured for {peer_id}"))?
            }
        }
    };

    // Re-evaluate immediately before committing to an automatic cutoff switch.
    // Still require a trusted numerical depletion reading and healthy standby
    // candidate, but act immediately at the cutoff for all peers (`kill -9` +
    // relaunch on standby) without deferring behind active turns, subagents,
    // shells, or waiters.
    if automatic {
        let accounts = list_accounts(conn, Some(peer_id))?;
        let now = Utc::now();
        let Some(active) = accounts.iter().find(|a| a.is_active) else { return Ok(None); };
        if active.account_id != from_account
            || !confirmed_depleted(active, ws.config.budget.failover_below_pct, now)
            || pick_failover_candidate(&accounts, ws.config.budget.failover_below_pct,
                ws.config.budget.failover_cooldown_secs, now).is_none_or(|a| a.account_id != chosen_id) {
            return Ok(None);
        }
    }
    let session_name = tmux::dated_session_name(ws, peer_id, peer_cfg, Some(&chosen_id));
    let fresh_session = peer_cfg.session_id.is_none();
    let handoff_snap = capture_switch_handoff(
        ws,
        conn,
        peer_id,
        &from_account,
        &chosen_id,
        reason,
        &session_name,
    );

    let mode = if automatic {
        tmux::RelaunchMode::AutoImmediate
    } else {
        tmux::RelaunchMode::Manual
    };
    // Keep the input lock (and tmux's lifecycle fence) but do not hold a
    // SQLite transaction during respawn, session file I/O or process cleanup.
    let relaunched = switch_with_relaunch(
        conn,
        peer_id,
        &from_account,
        &chosen_id,
        automatic,
        &handoff_snap.interrupted_subagents,
        |publish| tmux::relaunch_peer_account_mode(
            ws, conn, peer_id, mode, fresh_session, Some((&from_account, &chosen_id)), publish,
        ),
    )?;
    if automatic && !relaunched { return Ok(None); }
    drop(input_guard);
    let handoff_path = if relaunched {
        write_switch_handoff(ws, &handoff_snap).ok()
    } else {
        None
    };
    let mut probed = false;
    if relaunched && probe_after {
        if peer_cfg.cli == "agy" {
            probed = usage::probe_agy_cli_usage_for_account(ws, conn, peer_id, &chosen_id)
                .ok()
                .flatten()
                .is_some();
        } else if peer_cfg.cli == "grok" {
            probed = usage::probe_grok_cli_usage_for_account(ws, conn, peer_id, &chosen_id)
                .ok()
                .flatten()
                .is_some();
        }
        if !probed {
            std::thread::sleep(std::time::Duration::from_secs(7));
            probed = usage::probe_peer_usage(ws, conn, peer_id, false)
                .ok()
                .flatten()
                .is_some();
        }
    }
    if relaunched {
        tmux::schedule_account_switch_kickoff(
            ws,
            peer_id,
            &from_account,
            &chosen_id,
            &session_name,
            handoff_path.as_deref(),
        );
    }

    let handoff_path_str = handoff_path.as_ref().map(|p| p.display().to_string());
    log_event(
        conn,
        "account.switch",
        peer_id,
        &format!(
            "Switched {peer_id} account {from_account} -> {chosen_id} ({reason}; relaunched={relaunched}; fresh={fresh_session})"
        ),
        Some(&serde_json::json!({
            "peer_id": peer_id,
            "from_account": from_account,
            "to_account": chosen_id,
            "reason": reason,
            "relaunched": relaunched,
            "probed": probed,
            "fresh_session": fresh_session,
            "session_name": session_name,
            "handoff_path": handoff_path_str,
            "interrupted_subagents": handoff_snap.interrupted_subagents.len(),
        })),
    )?;

    if notify_master && peer_id != ws.config.project.master {
        let subj = format!("Account switched: {peer_id} ({from_account} -> {chosen_id})");
        let handoff_line = handoff_path_str
            .as_deref()
            .map(|p| format!("\nHandoff snapshot: `{p}`"))
            .unwrap_or_default();
        let body = format!(
            "Peer `{peer_id}` switched credentials from `{from_account}` to `{chosen_id}`.\nReason: {reason}\nPane relaunched into fresh session (`{session_name}`): {relaunched}{handoff_line}\nRun `peerswarm budget` for updated vendor headroom."
        );
        let _ = mail::send_mail(
            ws,
            conn,
            mail::SendMailInput {
                from_peer: peer_id,
                to_target: "master",
                subject: &subj,
                body: &body,
                kind: "alert",
                priority: "high",
                item_id: None,
                tier_hint: None,
                thread_id: None,
                artifact_path: None,
                allow_nudge: true,
            },
        );
    }

    Ok(Some(AccountSwitchOutcome {
        peer_id: peer_id.to_string(),
        from_account,
        to_account: chosen_id,
        relaunched,
        probed,
        reason: reason.to_string(),
    }))
}

/// Confirm the account rows and peer pointer agree with the source account,
/// and that the selected account still exists. Do not overwrite newer state.
pub(crate) fn require_switch_source(conn: &Connection, peer_id: &str, from: &str, to: &str) -> Result<()> {
    let (active_count, source_count, target_count): (i64, i64, i64) = conn.query_row(
        "SELECT COUNT(CASE WHEN is_active=1 THEN 1 END),
                COUNT(CASE WHEN is_active=1 AND account_id=?2 THEN 1 END),
                COUNT(CASE WHEN account_id=?3 THEN 1 END)
         FROM accounts WHERE peer_id=?1",
        params![peer_id, from, to],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )?;
    let peer_account: Option<String> = conn.query_row(
        "SELECT active_account_id FROM peers WHERE id=?1", [peer_id], |r| r.get(0),
    ).optional()?.flatten();
    if (active_count, source_count, target_count) != (1, 1, 1)
        || peer_account.as_deref() != Some(from)
    {
        bail!("account selection changed for {peer_id}; refusing stale switch {from} -> {to}");
    }
    Ok(())
}

/// The relaunch contract calls publish only after a confirmed respawn or a
/// benign absence. A failed relaunch publishes nothing; an automatic absence
/// preserves the old selection. Publish while lifecycle and input locks still
/// fence the peer, in a short read/check/write transaction.
fn switch_with_relaunch(
    conn: &Connection,
    peer_id: &str,
    from: &str,
    to: &str,
    automatic: bool,
    interrupted: &[HandoffSubagent],
    relaunch: impl FnOnce(&dyn Fn(Option<&tmux::AccountRelaunchReceipt>) -> Result<()>) -> Result<bool>,
) -> Result<bool> {
    if !conn.is_autocommit() {
        bail!("account switch requires an autocommit connection");
    }
    // Preflight before touching tmux. Repeat the check *inside* the publishing
    // transaction after the slow external operation.
    require_switch_source(conn, peer_id, from, to)?;
    relaunch(&|receipt| {
        if automatic && receipt.is_none() {
            return Ok(());
        }
        if receipt.is_some_and(|r| r.account_id != to) {
            bail!("account relaunch receipt did not match the selected account for {peer_id}");
        }
        let now = now_iso();
        let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
        require_switch_source(&tx, peer_id, from, to)?;
        tx.execute(
            "UPDATE accounts SET is_active = CASE WHEN account_id = ?2 THEN 1 ELSE 0 END,
                                 last_switched_at = CASE WHEN account_id IN (?2, ?3) THEN ?4 ELSE last_switched_at END
             WHERE peer_id = ?1",
            params![peer_id, to, from, now],
        )?;
        tx.execute(
            "UPDATE peers SET active_account_id = ?1,
                              status_evidence = NULL,
                              status_dismissed_status = NULL,
                              status_dismissed_hash = NULL,
                              status_dismissed_at = NULL,
                              breaker_state = CASE WHEN breaker_reason LIKE '%quota%' OR breaker_reason LIKE '%limit%' THEN 'closed' ELSE breaker_state END,
                              breaker_reason = CASE WHEN breaker_reason LIKE '%quota%' OR breaker_reason LIKE '%limit%' THEN NULL ELSE breaker_reason END
             WHERE id = ?2",
            params![to, peer_id],
        )?;
        if let Some(receipt) = receipt {
            tx.execute(
                "UPDATE peers SET session_id = ?1, pane_pid = ?2, status = 'starting', last_seen_at = ?3
                 WHERE id = ?4",
                params![receipt.session_id, receipt.pane_pid, now, peer_id],
            )?;
            for sub in interrupted {
                tx.execute(
                    "UPDATE subagents SET status = 'interrupted', ended_at = COALESCE(ended_at, ?1)
                     WHERE id = ?2 AND peer_id = ?3 AND status = 'running'",
                    params![now, sub.id, peer_id],
                )?;
            }
        }
        tx.commit()?;
        Ok(())
    })
}

/// Clear exhaustion/cooldown flags (e.g., after operator redeems a reset or switches manually),
/// immediately probe `/usage`, and optionally failover if active account is still depleted.
pub fn recheck_accounts(
    ws: &Workspace,
    conn: &Connection,
    peer_filter: Option<&str>,
    auto_switch: bool,
) -> Result<Vec<RecheckOutcome>> {
    let peer_ids: Vec<String> = match peer_filter {
        Some(p) => {
            if !ws.config.peers.contains_key(p) {
                bail!("unknown peer '{p}'");
            }
            vec![p.to_string()]
        }
        None => ws.config.peers.keys().cloned().collect(),
    };

    let mut outcomes = Vec::new();
    for peer_id in peer_ids {
        let input_guard = tmux::peer_input_lock_or_why(ws, conn, &peer_id)?
            .map_err(|why| anyhow::anyhow!(why))?;
        let cleared = conn.execute(
            "UPDATE accounts SET exhausted = 0, exhausted_at = NULL, last_switched_at = NULL WHERE peer_id = ?1",
            params![peer_id],
        )?;
        let _ = tmux::reset_breaker(conn, &peer_id);
        let active = active_account_id(conn, &peer_id)?;
        let probed_res = usage::probe_peer_usage_locked(ws, conn, &peer_id, true)?;
        let probed = probed_res.is_some();
        drop(input_guard);

        let mut switched_to = None;
        if auto_switch {
            let accounts = list_accounts(conn, Some(&peer_id))?;
            let active_depleted = accounts
                .iter()
                .find(|a| a.is_active)
                .map(|a| {
                    a.exhausted
                        || effective_remaining(a, Utc::now())
                            .map(|r| r <= ws.config.budget.failover_below_pct)
                            .unwrap_or(false)
                })
                .unwrap_or(false);
            if active_depleted {
                if let Some(cand) = pick_failover_candidate(
                    &accounts,
                    ws.config.budget.failover_below_pct,
                    0, // manual recheck bypasses cooldown
                    Utc::now(),
                ) {
                    let sw = switch_account(
                        ws,
                        conn,
                        &peer_id,
                        Some(&cand.account_id),
                        "manual recheck found active account depleted",
                        true,
                        true,
                    )?;
                    switched_to = Some(sw.to_account);
                }
            }
        }

        log_event(
            conn,
            "account.recheck",
            "operator",
            &format!(
                "Rechecked accounts for {peer_id} (active={active}, probed={probed}, switched={:?})",
                switched_to
            ),
            None,
        )?;
        outcomes.push(RecheckOutcome {
            peer_id,
            active_account: active,
            cleared_exhaustion: cleared,
            probed,
            switched_to,
        });
    }

    Ok(outcomes)
}

fn confirmed_depleted(acc: &AccountRecord, threshold: f64, now: DateTime<Utc>) -> bool {
    // Only numerical provider readings or explicit operator calibration
    // authorize automatic quota failover, never a pane-classifier flag.
    matches!(acc.source.as_deref(), Some("usage_cmd" | "claude_cache" | "standby_probe" | "jsonl" | "manual"))
        && effective_remaining(acc, now).is_some_and(|remaining| remaining <= threshold)
}

/// One-time repair of legacy screen-derived flags contradicted by the last
/// saved trusted usage snapshot. Unknown short-window quota is not proof of
/// available capacity; this is safe only because old screen-derived marks
/// were not quota evidence. Never repeat the repair for later real marks.
/// Restore the reading's actual timestamp, not now.
/// No session input, account switch, or quota override is performed.
pub fn reconcile_legacy_quota_flags(conn: &Connection) -> Result<usize> {
    const KEY: &str = "quota.evidence_cleanup_v1";
    if crate::db::get_meta(conn, KEY).is_some() { return Ok(0); }
    let tx = rusqlite::Transaction::new_unchecked(conn, rusqlite::TransactionBehavior::Immediate)?;
    if crate::db::get_meta(&tx, KEY).is_some() { return Ok(0); }
    let rows = {
        let mut stmt = tx.prepare(
            "SELECT a.peer_id,a.account_id,s.created_at,s.source FROM accounts a
             JOIN usage_snapshots s ON s.id=(SELECT id FROM usage_snapshots
                 WHERE peer_id=a.peer_id AND account_id=a.account_id ORDER BY id DESC LIMIT 1)
             WHERE a.exhausted=1 AND a.exhausted_at IS NOT NULL AND a.last_checked_at=a.exhausted_at
               AND s.created_at<=a.exhausted_at
               AND a.source IN ('usage_cmd','claude_cache','standby_probe','jsonl','manual') AND s.source IN ('usage_cmd','claude_cache','standby_probe','jsonl','manual')
               AND a.weekly_remaining_pct IS s.weekly_remaining_pct
               AND a.five_hour_remaining_pct IS s.five_hour_remaining_pct
               AND (a.weekly_remaining_pct IS NULL OR a.weekly_remaining_pct>0.5)
               AND (a.five_hour_remaining_pct IS NULL OR a.five_hour_remaining_pct>0.5)
               AND (a.weekly_remaining_pct>0.5 OR a.five_hour_remaining_pct>0.5)"
        )?;
        let rows = stmt.query_map([], |r| Ok((r.get::<_,String>(0)?, r.get::<_,String>(1)?,
            r.get::<_,String>(2)?, r.get::<_,String>(3)?)))?;
        rows.collect::<rusqlite::Result<Vec<_>>>()?
    };
    for (peer, account, observed, source) in &rows {
        tx.execute("UPDATE accounts SET exhausted=0, exhausted_at=NULL, last_checked_at=?3, source=?4
            WHERE peer_id=?1 AND account_id=?2", params![peer, account, observed, source])?;
        log_event(&tx, "account.quota_reconciled", "system", &format!(
            "Cleared contradictory legacy quota flag for {peer}[{account}] from saved usage reading"), None)?;
    }
    crate::db::set_meta(&tx, KEY, &now_iso())?;
    tx.commit()?;
    Ok(rows.len())
}

/// Called periodically by the background collector daemon to handle automatic bidirectional failover.
pub fn evaluate_auto_failover(ws: &Workspace, conn: &Connection) -> Result<Vec<AccountSwitchOutcome>> {
    if !ws.config.budget.auto_failover {
        return Ok(Vec::new());
    }
    let now = Utc::now();
    let mut switches = Vec::new();

    for peer_id in ws.config.peers.keys() {
        let accounts = list_accounts(conn, Some(peer_id))?;
        if accounts.len() < 2 {
            continue;
        }
        let Some(active) = accounts.iter().find(|a| a.is_active) else {
            continue;
        };
        let deferred_key = format!("account.failover_deferred.{peer_id}");
        if !confirmed_depleted(active, ws.config.budget.failover_below_pct, now) {
            crate::db::delete_meta(conn, &deferred_key)?;
            continue;
        }
        let eff_rem = effective_remaining(active, now);
        if let Some(cand) = pick_failover_candidate(
            &accounts,
            ws.config.budget.failover_below_pct,
            ws.config.budget.failover_cooldown_secs,
            now,
        ) {
            let reason = if eff_rem.is_some_and(|rem| rem <= 0.5) {
                format!("auto-failover: {} confirmed depleted", active.account_id)
            } else {
                format!(
                    "auto-failover: {} at {:.1}% <= {:.1}% cutoff (immediate switch)",
                    active.account_id,
                    eff_rem.unwrap_or(0.0),
                    ws.config.budget.failover_below_pct
                )
            };
            let result = switch_account_impl(
                ws,
                conn,
                peer_id,
                Some(&cand.account_id),
                &reason,
                true,
                true,
                true,
            )?;
            let Some(sw) = result else {
                // One alert per active account/depletion episode when switch could not run
                // (e.g. operator currently holds terminal control, another input operation is
                // holding the lock, or no owned peer tmux pane exists).
                if crate::db::get_meta(conn, &deferred_key).as_deref() != Some(active.account_id.as_str()) {
                    let message = format!("Automatic account failover deferred for {peer_id}[{}]: terminal input lock busy, operator holds terminal control, or peer tmux pane is missing/unowned. Will retry automatically once clear.", active.account_id);
                    log_event(conn, "account.failover_deferred", "system", &message, None)?;
                    mail::send_mail(ws, conn, mail::SendMailInput {
                        from_peer: peer_id, to_target: "operator", subject: "Account failover deferred; waiting on terminal lock or pane",
                        body: &message, kind: "chat", priority: "high", item_id: None,
                        tier_hint: None, thread_id: None, artifact_path: None, allow_nudge: true,
                    })?;
                    crate::db::set_meta(conn, &deferred_key, &active.account_id)?;
                }
                continue;
            };
            crate::db::delete_meta(conn, &deferred_key)?;
            if crate::usage::emit_failover_notice(ws, conn, &sw).is_err() {
                crate::db::append_swarm_log(ws, "WARN", "failover",
                    "Account switch succeeded, but its operator notice could not be saved");
            }
            switches.push(sw);
        }
    }

    Ok(switches)
}

#[derive(Debug, Clone)]
pub(crate) struct HandoffSubagent {
    pub id: String,
    pub name: String,
    pub role: String,
    pub model: String,
    pub brief: String,
    pub worktree_path: Option<String>,
    pub started_at: String,
    pub source_path: Option<String>,
}

#[derive(Debug, Clone)]
pub(crate) struct HandoffJob {
    pub id: i64,
    pub name: String,
    pub status: String,
    pub host: String,
    pub item_id: Option<i64>,
    pub locks_json: String,
    pub workdir: String,
    pub log_path: String,
}

#[derive(Debug, Clone)]
pub(crate) struct HandoffItem {
    pub id: i64,
    pub title: String,
    pub status: String,
    pub priority: String,
    pub kind: String,
    pub branch: Option<String>,
    pub worktree_path: Option<String>,
}

#[derive(Debug, Clone)]
pub(crate) struct HandoffWorktree {
    pub task_slug: String,
    pub branch: String,
    pub item_id: Option<i64>,
    pub path: String,
}

#[derive(Debug, Clone)]
pub(crate) struct HandoffTurn {
    pub ts: String,
    pub role: String,
    pub text: String,
}

#[derive(Debug, Clone)]
pub(crate) struct SwitchHandoffSnapshot {
    pub peer_id: String,
    pub cli: String,
    pub from_account: String,
    pub to_account: String,
    pub reason: String,
    pub session_name: String,
    pub created_at_utc: String,
    pub outgoing_session_id: Option<String>,
    pub outgoing_transcript_path: Option<String>,
    pub interrupted_subagents: Vec<HandoffSubagent>,
    pub active_jobs: Vec<HandoffJob>,
    pub active_items: Vec<HandoffItem>,
    pub worktrees: Vec<HandoffWorktree>,
    pub recent_turns: Vec<HandoffTurn>,
}

fn clip_single_line(raw: &str, max_chars: usize) -> String {
    let mut collapsed = String::with_capacity(raw.len().min(max_chars + 16));
    let mut in_ws = false;
    for ch in raw.chars() {
        if ch.is_whitespace() {
            if !in_ws && !collapsed.is_empty() {
                collapsed.push(' ');
                in_ws = true;
            }
        } else {
            collapsed.push(ch);
            in_ws = false;
        }
    }
    let trimmed = collapsed.trim();
    if trimmed.chars().count() <= max_chars {
        return trimmed.to_string();
    }
    let mut out: String = trimmed.chars().take(max_chars.saturating_sub(1)).collect();
    out.push('…');
    out
}

fn is_nudge_boilerplate(text: &str) -> bool {
    let t = text.trim();
    t.starts_with("You have ") && t.contains("unread peerswarm message(s)")
}

fn resolve_outgoing_transcript_fallback(
    ws: &Workspace,
    peer_id: &str,
    cli: &str,
    from_account: &str,
    outgoing_sid: Option<&str>,
) -> Option<String> {
    let home = std::env::var("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("/root"));
    let peer_cfg = ws.config.peers.get(peer_id)?;
    match cli {
        "agy" => {
            let from_acc = peer_cfg.find_account(from_account);
            let prof_dir = usage::agy_profile_dir_for_account(&home, from_acc.as_ref());
            let sid = outgoing_sid
                .map(str::to_string)
                .or_else(|| usage::resolve_agy_live_root_session_id_in(&prof_dir, ws, peer_id))?;
            let path = usage::agy_transcript_path_in(&prof_dir, &sid);
            path.is_file().then(|| path.display().to_string())
        }
        "claude" => {
            let sid = outgoing_sid?;
            let projects_dir = home.join(".claude").join("projects");
            let peer_main = ws.peers_dir.join(peer_id).join("main");
            let mut candidates = vec![peer_main.clone()];
            if let Ok(canon) = std::fs::canonicalize(&peer_main) {
                if canon != peer_main {
                    candidates.push(canon);
                }
            }
            for dir in candidates {
                let encoded = usage::encode_claude_project_dir(&dir);
                let path = projects_dir.join(encoded).join(format!("{sid}.jsonl"));
                if path.is_file() {
                    return Some(path.display().to_string());
                }
            }
            None
        }
        "grok" => {
            let from_acc = peer_cfg.find_account(from_account);
            let grok_home = usage::grok_profile_dir_for_account(&home, peer_cfg, from_acc.as_ref());
            let sid = outgoing_sid
                .map(str::to_string)
                .or_else(|| usage::resolve_grok_live_root_session_id_in(&grok_home, ws, peer_id))?;
            let path = grok_home
                .join("agent-host")
                .join("sessions")
                .join(&sid)
                .join("session.sqlite");
            path.is_file().then(|| path.display().to_string())
        }
        _ => None,
    }
}

pub(crate) fn capture_switch_handoff(
    ws: &Workspace,
    conn: &Connection,
    peer_id: &str,
    from_account: &str,
    to_account: &str,
    reason: &str,
    session_name: &str,
) -> SwitchHandoffSnapshot {
    let cli = ws
        .config
        .peers
        .get(peer_id)
        .map(|p| p.cli.clone())
        .unwrap_or_default();

    let mut outgoing_session_id: Option<String> = conn
        .query_row(
            "SELECT session_id FROM peers WHERE id = ?1",
            params![peer_id],
            |r| r.get::<_, Option<String>>(0),
        )
        .ok()
        .flatten()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    if outgoing_session_id.is_none() && cli == "agy" {
        if let Some(peer_cfg) = ws.config.peers.get(peer_id) {
            let home = std::env::var("HOME")
                .map(PathBuf::from)
                .unwrap_or_else(|_| PathBuf::from("/root"));
            let from_acc = peer_cfg.find_account(from_account);
            let prof_dir = usage::agy_profile_dir_for_account(&home, from_acc.as_ref());
            outgoing_session_id = usage::resolve_agy_live_root_session_id_in(&prof_dir, ws, peer_id);
        }
    } else if outgoing_session_id.is_none() && cli == "grok" {
        if let Some(peer_cfg) = ws.config.peers.get(peer_id) {
            let home = std::env::var("HOME")
                .map(PathBuf::from)
                .unwrap_or_else(|_| PathBuf::from("/root"));
            let from_acc = peer_cfg.find_account(from_account);
            let grok_home = usage::grok_profile_dir_for_account(&home, peer_cfg, from_acc.as_ref());
            outgoing_session_id = usage::resolve_grok_live_root_session_id_in(&grok_home, ws, peer_id);
        }
    }

    let mut interrupted_subagents = Vec::new();
    if let Ok(mut stmt) = conn.prepare(
        "SELECT id, name, role, model, brief, worktree_path, started_at, source_path
         FROM subagents
         WHERE peer_id = ?1 AND status = 'running'
         ORDER BY last_seen_at DESC
         LIMIT 20",
    ) {
        if let Ok(rows) = stmt.query_map(params![peer_id], |r| {
            Ok(HandoffSubagent {
                id: r.get(0)?,
                name: r.get(1)?,
                role: r.get(2)?,
                model: r.get(3)?,
                brief: r.get(4)?,
                worktree_path: r.get(5)?,
                started_at: r.get(6)?,
                source_path: r.get(7)?,
            })
        }) {
            for r in rows.flatten() {
                interrupted_subagents.push(r);
            }
        }
    }

    let mut active_jobs = Vec::new();
    if let Ok(mut stmt) = conn.prepare(
        "SELECT id, name, status, host, item_id, locks_json, workdir, log_path
         FROM jobs
         WHERE peer_id = ?1 AND status IN ('running', 'queued')
         ORDER BY id DESC
         LIMIT 20",
    ) {
        if let Ok(rows) = stmt.query_map(params![peer_id], |r| {
            Ok(HandoffJob {
                id: r.get(0)?,
                name: r.get(1)?,
                status: r.get(2)?,
                host: r.get(3)?,
                item_id: r.get(4)?,
                locks_json: r.get(5)?,
                workdir: r.get(6)?,
                log_path: r.get(7)?,
            })
        }) {
            for r in rows.flatten() {
                active_jobs.push(r);
            }
        }
    }

    let mut active_items = Vec::new();
    if let Ok(mut stmt) = conn.prepare(
        "SELECT id, title, status, priority, kind, branch, worktree_path
         FROM items
         WHERE owner_peer = ?1 AND status NOT IN ('done', 'closed', 'cancelled')
         ORDER BY CASE priority WHEN 'p0' THEN 0 WHEN 'p1' THEN 1 WHEN 'p2' THEN 2 ELSE 3 END,
                  updated_at DESC
         LIMIT 25",
    ) {
        if let Ok(rows) = stmt.query_map(params![peer_id], |r| {
            Ok(HandoffItem {
                id: r.get(0)?,
                title: r.get(1)?,
                status: r.get(2)?,
                priority: r.get(3)?,
                kind: r.get(4)?,
                branch: r.get(5)?,
                worktree_path: r.get(6)?,
            })
        }) {
            for r in rows.flatten() {
                active_items.push(r);
            }
        }
    }

    let mut worktrees = Vec::new();
    if let Ok(mut stmt) = conn.prepare(
        "SELECT task_slug, branch, item_id, path
         FROM worktrees
         WHERE peer_id = ?1
         ORDER BY created_at DESC
         LIMIT 20",
    ) {
        if let Ok(rows) = stmt.query_map(params![peer_id], |r| {
            Ok(HandoffWorktree {
                task_slug: r.get(0)?,
                branch: r.get(1)?,
                item_id: r.get(2)?,
                path: r.get(3)?,
            })
        }) {
            for r in rows.flatten() {
                worktrees.push(r);
            }
        }
    }

    let mut outgoing_transcript_path: Option<String> = None;
    let mut recent_turns: Vec<HandoffTurn> = Vec::new();
    let sessions_db_path = ws.state_dir.join("work").join("sessions.db");
    if sessions_db_path.is_file() {
        if let Ok(sconn) = sessions::open_sessions_db_at(&sessions_db_path) {
            if let Some(ref sid) = outgoing_session_id {
                outgoing_transcript_path = sconn
                    .query_row(
                        "SELECT file_path FROM session_events
                         WHERE peer_id = ?1 AND session_id = ?2 AND agent = 'main' AND file_path != ''
                         ORDER BY ts_ms DESC, rowid DESC LIMIT 1",
                        params![peer_id, sid],
                        |r| r.get::<_, String>(0),
                    )
                    .ok();
            }
            if outgoing_transcript_path.is_none() {
                outgoing_transcript_path = sconn
                    .query_row(
                        "SELECT file_path FROM session_events
                         WHERE peer_id = ?1 AND agent = 'main' AND file_path != ''
                         ORDER BY ts_ms DESC, rowid DESC LIMIT 1",
                        params![peer_id],
                        |r| r.get::<_, String>(0),
                    )
                    .ok();
            }

            let collect_turns = |scoped_sid: Option<&str>| -> Vec<HandoffTurn> {
                let mut collected = Vec::new();
                let query = if scoped_sid.is_some() {
                    "SELECT ts, role, text FROM session_events
                     WHERE peer_id = ?1 AND session_id = ?2 AND agent = 'main'
                       AND role IN ('user', 'assistant') AND kind = 'text' AND TRIM(text) != ''
                     ORDER BY ts_ms DESC, rowid DESC LIMIT 24"
                } else {
                    "SELECT ts, role, text FROM session_events
                     WHERE peer_id = ?1 AND agent = 'main'
                       AND role IN ('user', 'assistant') AND kind = 'text' AND TRIM(text) != ''
                     ORDER BY ts_ms DESC, rowid DESC LIMIT 24"
                };
                if let Ok(mut stmt) = sconn.prepare(query) {
                    let map_row = |r: &rusqlite::Row<'_>| -> rusqlite::Result<(String, String, String)> {
                        Ok((r.get(0)?, r.get(1)?, r.get(2)?))
                    };
                    let mapped = if let Some(sid) = scoped_sid {
                        stmt.query_map(params![peer_id, sid], map_row)
                    } else {
                        stmt.query_map(params![peer_id], map_row)
                    };
                    if let Ok(rows) = mapped {
                        for (ts, role, text) in rows.flatten() {
                            if is_nudge_boilerplate(&text) {
                                continue;
                            }
                            let cleaned =
                                clip_single_line(&sessions::redact_secrets_for_workspace(ws, &text), 280);
                            if cleaned.is_empty() {
                                continue;
                            }
                            collected.push(HandoffTurn {
                                ts,
                                role,
                                text: cleaned,
                            });
                            if collected.len() >= 8 {
                                break;
                            }
                        }
                    }
                }
                collected.reverse();
                collected
            };

            if let Some(ref sid) = outgoing_session_id {
                recent_turns = collect_turns(Some(sid.as_str()));
            }
            if recent_turns.is_empty() {
                recent_turns = collect_turns(None);
            }
        }
    }

    if outgoing_transcript_path.is_none() {
        outgoing_transcript_path = resolve_outgoing_transcript_fallback(
            ws,
            peer_id,
            &cli,
            from_account,
            outgoing_session_id.as_deref(),
        );
    }

    SwitchHandoffSnapshot {
        peer_id: peer_id.to_string(),
        cli,
        from_account: from_account.to_string(),
        to_account: to_account.to_string(),
        reason: reason.to_string(),
        session_name: session_name.to_string(),
        created_at_utc: now_iso(),
        outgoing_session_id,
        outgoing_transcript_path,
        interrupted_subagents,
        active_jobs,
        active_items,
        worktrees,
        recent_turns,
    }
}

pub(crate) fn render_switch_handoff_md(ws: &Workspace, snap: &SwitchHandoffSnapshot) -> String {
    let redact = |s: &str| sessions::redact_secrets_for_workspace(ws, s);
    let mut md = String::new();
    if snap.from_account == snap.to_account {
        md.push_str(&format!(
            "# Session Rotation Handoff: `{}` (account `{}`)\n\n",
            snap.peer_id, snap.to_account
        ));
    } else {
        md.push_str(&format!(
            "# Account Switch Handoff: `{}` (`{}` -> `{}`)\n\n",
            snap.peer_id, snap.from_account, snap.to_account
        ));
    }
    md.push_str(&format!("- **Timestamp (UTC):** {}\n", snap.created_at_utc));
    md.push_str(&format!("- **Fresh session name:** `{}`\n", snap.session_name));
    md.push_str(&format!("- **Reason:** {}\n", clip_single_line(&redact(&snap.reason), 240)));
    if let Some(ref sid) = snap.outgoing_session_id {
        md.push_str(&format!("- **Previous session ID:** `{sid}`\n"));
    }
    if let Some(ref path) = snap.outgoing_transcript_path {
        md.push_str(&format!("- **Previous transcript (read-only):** `{path}`\n"));
    }

    md.push_str("\n## Immediate Recovery Checklist\n");
    if snap.cli == "agy" {
        md.push_str(&format!(
            "1. Rename this conversation to `{}` via the `conversations` skill (`ConversationService/UpdateConversation` using `$ANTIGRAVITY_LS_ADDRESS`, `$ANTIGRAVITY_CSRF_TOKEN`, `$ANTIGRAVITY_CONVERSATION_ID`).\n",
            snap.session_name
        ));
    }
    md.push_str(&format!(
        "- Run `peerswarm activate --peer {}` and `peerswarm job list --all --peer {}`.\n",
        snap.peer_id, snap.peer_id
    ));
    md.push_str("- Reattach to any surviving durable jobs below (do NOT re-launch already-running durable jobs).\n");
    md.push_str("- Inspect worktrees / transcripts for interrupted subagents below and respawn only the work that is still needed.\n");

    md.push_str(&format!(
        "\n## Interrupted Subagents (Running Before Switch: {})\n",
        snap.interrupted_subagents.len()
    ));
    if snap.interrupted_subagents.is_empty() {
        md.push_str("_None recorded as running at switch time._\n");
    } else {
        for sub in &snap.interrupted_subagents {
            let label = if sub.name.trim().is_empty() {
                sub.id.as_str()
            } else {
                sub.name.as_str()
            };
            md.push_str(&format!(
                "- **{}** (`id={}`, role=`{}`, model=`{}`, started=`{}`)\n",
                clip_single_line(&redact(label), 140),
                sub.id,
                if sub.role.is_empty() { "subagent" } else { sub.role.as_str() },
                if sub.model.is_empty() { "default" } else { sub.model.as_str() },
                sub.started_at
            ));
            if let Some(ref wt) = sub.worktree_path {
                if !wt.trim().is_empty() {
                    md.push_str(&format!("  - worktree: `{wt}`\n"));
                }
            }
            if !sub.brief.trim().is_empty() {
                md.push_str(&format!(
                    "  - brief: {}\n",
                    clip_single_line(&redact(&sub.brief), 240)
                ));
            }
            if let Some(ref src) = sub.source_path {
                if !src.trim().is_empty() {
                    md.push_str(&format!("  - transcript (read-only): `{src}`\n"));
                }
            }
        }
    }

    md.push_str(&format!(
        "\n## Active Durable Jobs ({})\n",
        snap.active_jobs.len()
    ));
    if snap.active_jobs.is_empty() {
        md.push_str("_No running or queued durable jobs for this peer._\n");
    } else {
        for job in &snap.active_jobs {
            let item_part = job
                .item_id
                .map(|id| format!(" item=#{id}"))
                .unwrap_or_default();
            md.push_str(&format!(
                "- **Job #{}** `{}` [{} | host=`{}`{} | locks=`{}`]\n  - workdir: `{}`\n  - log: `{}`\n",
                job.id,
                clip_single_line(&redact(&job.name), 120),
                job.status,
                job.host,
                item_part,
                job.locks_json,
                job.workdir,
                job.log_path
            ));
        }
    }

    md.push_str(&format!(
        "\n## Owned Open / Active Items ({})\n",
        snap.active_items.len()
    ));
    if snap.active_items.is_empty() {
        md.push_str("_No open items owned by this peer._\n");
    } else {
        for it in &snap.active_items {
            let mut extras = Vec::new();
            if let Some(ref b) = it.branch {
                if !b.trim().is_empty() {
                    extras.push(format!("branch=`{b}`"));
                }
            }
            if let Some(ref wt) = it.worktree_path {
                if !wt.trim().is_empty() {
                    extras.push(format!("worktree=`{wt}`"));
                }
            }
            let extra_str = if extras.is_empty() {
                String::new()
            } else {
                format!(" ({})", extras.join(", "))
            };
            md.push_str(&format!(
                "- **#{}** [{} | {} | {}] {}{}\n",
                it.id,
                it.status,
                it.priority,
                it.kind,
                clip_single_line(&redact(&it.title), 160),
                extra_str
            ));
        }
    }

    md.push_str(&format!("\n## Active Worktrees ({})\n", snap.worktrees.len()));
    if snap.worktrees.is_empty() {
        md.push_str("_No registered task worktrees._\n");
    } else {
        for wt in &snap.worktrees {
            let item_part = wt
                .item_id
                .map(|id| format!(" (item #{id})"))
                .unwrap_or_default();
            md.push_str(&format!(
                "- `{}` -> branch `{}`{}: `{}`\n",
                wt.task_slug, wt.branch, item_part, wt.path
            ));
        }
    }

    md.push_str(&format!(
        "\n## Recent Outgoing Coordinator Turns ({})\n",
        snap.recent_turns.len()
    ));
    if snap.recent_turns.is_empty() {
        md.push_str("_No recent indexed coordinator text turns available._\n");
    } else {
        for turn in &snap.recent_turns {
            md.push_str(&format!("- [{}] **{}**: {}\n", turn.ts, turn.role, turn.text));
        }
    }

    md
}

fn prune_old_handoffs(dir: &Path, peer_prefix: &str, keep: usize) {
    let Ok(rd) = std::fs::read_dir(dir) else {
        return;
    };
    let mut files: Vec<PathBuf> = rd
        .flatten()
        .map(|e| e.path())
        .filter(|p| {
            p.is_file()
                && p.file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.starts_with(peer_prefix) && n.ends_with(".md"))
        })
        .collect();
    if files.len() <= keep {
        return;
    }
    files.sort();
    for old in &files[..files.len() - keep] {
        let _ = std::fs::remove_file(old);
    }
}

pub(crate) fn write_switch_handoff(
    ws: &Workspace,
    snap: &SwitchHandoffSnapshot,
) -> Result<PathBuf> {
    let dir = ws.state_dir.join("work").join("handoffs");
    std::fs::create_dir_all(&dir)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700));
    }

    let safe_peer: String = snap
        .peer_id
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '-' || c == '_' { c } else { '_' })
        .collect();
    let stamp = Local::now().format("%Y%m%d-%H%M%S").to_string();
    let base_name = format!("{safe_peer}-{stamp}");
    let mut target = dir.join(format!("{base_name}.md"));
    if target.exists() {
        let ms = Utc::now().timestamp_subsec_millis();
        target = dir.join(format!("{base_name}-{ms:03}.md"));
    }

    let tmp_name = format!(
        ".{base_name}.{}.{}.tmp",
        std::process::id(),
        Utc::now().timestamp_subsec_nanos()
    );
    let tmp_path = dir.join(tmp_name);
    let content = render_switch_handoff_md(ws, snap);
    {
        use std::io::Write;
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let mut f = opts.open(&tmp_path)?;
        f.write_all(content.as_bytes())?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp_path, &target)?;
    prune_old_handoffs(&dir, &format!("{safe_peer}-"), 25);
    Ok(target)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn switch_fixture() -> (tempfile::TempDir, Connection) {
        let tmp = tempfile::tempdir().unwrap();
        let conn = crate::db::open_db(&tmp.path().join("switch.db")).unwrap();
        conn.execute(
            "INSERT INTO peers(id,vendor,role,active_account_id,session_id,pane_pid,status,breaker_state,breaker_reason)
             VALUES ('peer','anthropic','coordinator','old','old-session',123,'quota_exhausted','open','quota exhausted')",
            [],
        ).unwrap();
        conn.execute(
            "INSERT INTO accounts(peer_id,account_id,is_active,last_switched_at)
             VALUES ('peer','old',1,'old-time'),('peer','new',0,NULL),('peer','other',0,NULL)",
            [],
        ).unwrap();
        conn.execute(
            "INSERT INTO subagents(id,peer_id,status,started_at,last_seen_at)
             VALUES ('sub','peer','running','start','seen')",
            [],
        ).unwrap();
        (tmp, conn)
    }

    fn switch_state(conn: &Connection) -> (String, String, Option<i64>, String, String) {
        conn.query_row(
            "SELECT active_account_id,session_id,pane_pid,status,breaker_state FROM peers WHERE id='peer'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        ).unwrap()
    }

    fn fake_receipt() -> tmux::AccountRelaunchReceipt {
        tmux::AccountRelaunchReceipt {
            account_id: "new".into(),
            session_id: Some("new-session".into()),
            pane_pid: Some(456),
        }
    }

    #[test]
    fn switch_relaunch_leaves_sqlite_writable_then_publishes_account_and_session_together() {
        let (tmp, conn) = switch_fixture();
        let other = Connection::open(tmp.path().join("switch.db")).unwrap();
        other.busy_timeout(std::time::Duration::ZERO).unwrap();
        let interrupted = vec![HandoffSubagent {
            id: "sub".into(), name: "sub".into(), role: String::new(),
            model: String::new(), brief: String::new(), worktree_path: None,
            started_at: "start".into(), source_path: None,
        }];
        assert!(switch_with_relaunch(&conn, "peer", "old", "new", true, &interrupted, |publish| {
            // This closure stands in for the slow lifecycle operation. A zero-timeout
            // independent writer must succeed before invoking the publication callback.
            assert!(conn.is_autocommit());
            assert_eq!(active_account_id(&other, "peer")?, "old");
            assert_eq!(switch_state(&other).0, "old");
            let tx = Transaction::new_unchecked(&other, TransactionBehavior::Immediate)?;
            tx.execute("UPDATE accounts SET weekly_remaining_pct=42 WHERE peer_id='peer' AND account_id='other'", [])?;
            tx.commit()?;
            publish(Some(&fake_receipt()))?;
            assert!(conn.is_autocommit());
            assert_eq!(active_account_id(&other, "peer")?, "new");
            assert_eq!(switch_state(&other), ("new".into(), "new-session".into(), Some(456), "starting".into(), "closed".into()));
            Ok(true)
        }).unwrap());
        let quota: f64 = other.query_row(
            "SELECT weekly_remaining_pct FROM accounts WHERE peer_id='peer' AND account_id='other'", [], |r| r.get(0)
        ).unwrap();
        assert_eq!(quota, 42.0);
        let state: String = other.query_row("SELECT status FROM subagents WHERE id='sub'", [], |r| r.get(0)).unwrap();
        assert_eq!(state, "interrupted");
    }

    #[test]
    fn switch_relaunch_decline_and_error_leave_old_selection_and_session() {
        let (_tmp, conn) = switch_fixture();
        let before = switch_state(&conn);
        assert!(!switch_with_relaunch(&conn, "peer", "old", "new", true, &[], |publish| {
            publish(None)?;
            Ok(false)
        }).unwrap());
        assert!(switch_with_relaunch(&conn, "peer", "old", "new", false, &[], |_publish| {
            bail!("injected relaunch error")
        }).is_err());
        assert_eq!(switch_state(&conn), before);
        assert_eq!(active_account_id(&conn, "peer").unwrap(), "old");
        let stamp: Option<String> = conn.query_row(
            "SELECT last_switched_at FROM accounts WHERE peer_id='peer' AND account_id='old'", [], |r| r.get(0),
        ).unwrap();
        assert_eq!(stamp.as_deref(), Some("old-time"));
    }

    #[test]
    fn switch_manual_absent_pane_preserves_offline_selection_semantics() {
        let (_tmp, conn) = switch_fixture();
        assert!(!switch_with_relaunch(&conn, "peer", "old", "new", false, &[], |publish| {
            publish(None)?;
            Ok(false)
        }).unwrap());
        assert_eq!(active_account_id(&conn, "peer").unwrap(), "new");
        assert_eq!(switch_state(&conn), ("new".into(), "old-session".into(), Some(123), "quota_exhausted".into(), "closed".into()));
    }

    #[test]
    fn switch_relaunch_publication_refuses_stale_selection_and_never_clobbers_newer_state() {
        let (tmp, conn) = switch_fixture();
        let other = Connection::open(tmp.path().join("switch.db")).unwrap();
        other.busy_timeout(std::time::Duration::ZERO).unwrap();
        let err = switch_with_relaunch(&conn, "peer", "old", "new", false, &[], |publish| {
            let tx = Transaction::new_unchecked(&other, TransactionBehavior::Immediate)?;
            tx.execute("UPDATE accounts SET is_active=(account_id='other') WHERE peer_id='peer'", [])?;
            tx.execute("UPDATE peers SET active_account_id='other', session_id='other-session' WHERE id='peer'", [])?;
            tx.commit()?;
            publish(Some(&fake_receipt()))?;
            Ok(true)
        }).unwrap_err();
        assert!(err.to_string().contains("account selection changed"));
        assert_eq!(active_account_id(&conn, "peer").unwrap(), "other");
        assert_eq!(switch_state(&conn).1, "other-session");
        assert!(conn.is_autocommit());
        // A bad source or missing target refuses *before* invoking any lifecycle work.
        assert!(switch_with_relaunch(&conn, "peer", "old", "new", false, &[], |_| {
            panic!("must not relaunch a stale switch")
        }).is_err());
        assert!(switch_with_relaunch(&conn, "peer", "other", "missing", false, &[], |_| {
            panic!("must not relaunch a missing target")
        }).is_err());
    }

    #[test]
    fn switch_relaunch_post_publication_error_does_not_roll_back_actual_account() {
        let (_tmp, conn) = switch_fixture();
        assert!(switch_with_relaunch(&conn, "peer", "old", "new", false, &[], |publish| {
            publish(Some(&fake_receipt()))?;
            bail!("injected session marker I/O error after respawn")
        }).is_err());
        assert_eq!(active_account_id(&conn, "peer").unwrap(), "new");
        assert_eq!(switch_state(&conn).1, "new-session");
    }

    #[test]
    fn switch_relaunch_refuses_an_ambient_transaction() {
        let (_tmp, conn) = switch_fixture();
        let _tx = Transaction::new_unchecked(&conn, TransactionBehavior::Immediate).unwrap();
        assert!(switch_with_relaunch(&conn, "peer", "old", "new", false, &[], |_| {
            panic!("must not relaunch with an open transaction")
        }).is_err());
    }

    #[test]
    fn legacy_quota_repair_zero_mark_run_is_still_one_time() {
        let tmp = tempfile::tempdir().unwrap();
        let conn = crate::db::open_db(&tmp.path().join("zero-marks.db")).unwrap();
        assert_eq!(reconcile_legacy_quota_flags(&conn).unwrap(), 0);
        assert!(crate::db::get_meta(&conn, "quota.evidence_cleanup_v1").is_some());

        // Even if a matching row appeared later, the migration must never
        // interpret a post-deployment account mark as a legacy screen flag.
        conn.execute("INSERT INTO accounts(peer_id,account_id,is_active,weekly_remaining_pct,exhausted,exhausted_at,last_checked_at,source)
            VALUES('fixture','default',1,80.0,1,'2026-11-30T12:01:00Z','2026-11-30T12:01:00Z','usage_cmd')", []).unwrap();
        conn.execute("INSERT INTO usage_snapshots(peer_id,account_id,weekly_remaining_pct,source,created_at)
            VALUES('fixture','default',80.0,'usage_cmd','2026-11-30T12:00:00Z')", []).unwrap();
        assert_eq!(reconcile_legacy_quota_flags(&conn).unwrap(), 0);
        let exhausted: i64 = conn.query_row("SELECT exhausted FROM accounts WHERE peer_id='fixture'", [], |r| r.get(0)).unwrap();
        assert_eq!(exhausted, 1);
    }

    #[test]
    fn switch_handoff_captures_state_redacts_secrets_and_prunes_old_files() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        std::fs::write(
            root.join("peerswarm.toml"),
            r#"
[project]
name = "demo"
integration_branch = "dev"
state_dir = "peerswarm.state"
master = "claude"

[peers.claude]
cli = "claude"
vendor = "anthropic"
model = "opus"
remote_control_name = "demo-claude"

[[peers.claude.accounts]]
id = "acc1"
plan_usd = 200

[[peers.claude.accounts]]
id = "acc2"
plan_usd = 200
"#,
        )
        .unwrap();
        let ws = Workspace::discover(Some(root)).unwrap();
        crate::state::init_workspace(&ws, true).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();

        let now = now_iso();
        conn.execute(
            "UPDATE peers SET session_id = 'old-sess-uuid' WHERE id = 'claude'",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO subagents(id, peer_id, parent_session_id, name, role, model, brief, worktree_path, status, started_at, last_seen_at, source_path)
             VALUES ('claude:s1', 'claude', 'old-sess-uuid', 'Kernel Fix', 'general-purpose', 'opus', 'Fix kernel with sk-ant-api03-AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA', '/tmp/wt-k', 'running', ?1, ?1, '/tmp/sub-s1.jsonl')",
            params![now],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO items(id, title, kind, status, priority, owner_peer, branch, worktree_path, created_at, updated_at)
             VALUES (42, 'Fix flash attention', 'bug', 'in_progress', 'p1', 'claude', 'work/claude/flash', '/tmp/wt-k', ?1, ?1)",
            params![now],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO jobs(name, unit_name, host, peer_id, item_id, workdir, locks_json, command, log_path, exit_file, status, started_at)
             VALUES ('gpu-gate-42', 'ps-unit-42', 'raptor', 'claude', 42, '/tmp/wt-k', '[\"gpu0\"]', 'cargo test', '/tmp/job42.log', '/tmp/job42.exit', 'running', ?1)",
            params![now],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO worktrees(path, peer_id, task_slug, branch, item_id, created_at)
             VALUES ('/tmp/wt-k', 'claude', 'flash', 'work/claude/flash', 42, ?1)",
            params![now],
        )
        .unwrap();

        let sconn = sessions::open_sessions_db(&ws).unwrap();
        sconn
            .execute(
                "INSERT INTO session_events(event_id, peer_id, session_id, agent, seq, ts, ts_ms, role, kind, text, full_text, file_path)
                 VALUES
                   ('e1', 'claude', 'old-sess-uuid', 'main', 1, '2026-12-07T10:00:00Z', 1000, 'user', 'text', 'You have 2 unread peerswarm message(s). Run inbox.', 'You have 2 unread peerswarm message(s).', '/tmp/old-sess-uuid.jsonl'),
                   ('e2', 'claude', 'old-sess-uuid', 'main', 2, '2026-12-07T10:01:00Z', 2000, 'assistant', 'text', 'Dispatched subagent for #42 with token ghp_123456789012345678901234567890123456', 'Dispatched subagent for #42', '/tmp/old-sess-uuid.jsonl')",
                [],
            )
            .unwrap();

        let session_name = tmux::dated_session_name(
            &ws,
            "claude",
            ws.config.peers.get("claude").unwrap(),
            Some("acc2"),
        );
        let snap = capture_switch_handoff(
            &ws,
            &conn,
            "claude",
            "acc1",
            "acc2",
            "auto-failover: acc1 at 2.0% <= 3% cutoff",
            &session_name,
        );
        assert_eq!(snap.outgoing_session_id.as_deref(), Some("old-sess-uuid"));
        assert_eq!(
            snap.outgoing_transcript_path.as_deref(),
            Some("/tmp/old-sess-uuid.jsonl")
        );
        assert_eq!(snap.interrupted_subagents.len(), 1);
        assert_eq!(snap.active_jobs.len(), 1);
        assert_eq!(snap.active_items.len(), 1);
        assert_eq!(snap.worktrees.len(), 1);
        assert_eq!(snap.recent_turns.len(), 1, "boilerplate nudge must be filtered");

        let handoff_file = write_switch_handoff(&ws, &snap).unwrap();
        assert!(handoff_file.is_file());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&handoff_file).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }
        let body = std::fs::read_to_string(&handoff_file).unwrap();
        assert!(body.contains("`claude` (`acc1` -> `acc2`)"));
        assert!(body.contains("Kernel Fix"));
        assert!(body.contains("/tmp/sub-s1.jsonl"));
        assert!(body.contains("gpu-gate-42"));
        assert!(body.contains("#42"));
        assert!(body.contains("work/claude/flash"));
        assert!(body.contains("/tmp/old-sess-uuid.jsonl"));
        assert!(body.contains("Dispatched subagent for #42"));
        assert!(!body.contains("sk-ant-api03-AAAA"), "API key must be redacted");
        assert!(!body.contains("ghp_1234567890"), "GitHub token must be redacted");

        // Pruning keeps at most 25 files for the same peer.
        let dir = handoff_file.parent().unwrap();
        for i in 0..28 {
            std::fs::write(dir.join(format!("claude-20250101-0000{i:02}.md")), "old").unwrap();
        }
        prune_old_handoffs(dir, "claude-", 25);
        let remaining = std::fs::read_dir(dir)
            .unwrap()
            .flatten()
            .filter(|e| e.file_name().to_string_lossy().starts_with("claude-"))
            .count();
        assert_eq!(remaining, 25);
    }
}
