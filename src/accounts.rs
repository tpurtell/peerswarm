use crate::config::Workspace;
use crate::db::log_event;
use crate::mail;
use crate::models::{now_iso, AccountRecord};
use crate::tmux;
use crate::usage::{self, account_past_reset, effective_remaining};
use anyhow::{bail, Result};
use chrono::{DateTime, Utc};
use rusqlite::{params, Connection, OptionalExtension};
use serde::Serialize;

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

    let now = now_iso();
    conn.execute(
        "UPDATE accounts SET is_active = CASE WHEN account_id = ?2 THEN 1 ELSE 0 END,
                             last_switched_at = CASE WHEN account_id IN (?2, ?3) THEN ?4 ELSE last_switched_at END
         WHERE peer_id = ?1",
        params![peer_id, chosen_id, from_account, now],
    )?;
    conn.execute(
        "UPDATE peers SET active_account_id = ?1,
                          breaker_state = CASE WHEN breaker_reason LIKE '%quota%' OR breaker_reason LIKE '%limit%' THEN 'closed' ELSE breaker_state END,
                          breaker_reason = CASE WHEN breaker_reason LIKE '%quota%' OR breaker_reason LIKE '%limit%' THEN NULL ELSE breaker_reason END
         WHERE id = ?2",
        params![chosen_id, peer_id],
    )?;

    let relaunched = tmux::relaunch_peer_with_active_account(ws, conn, peer_id)?;
    let mut probed = false;
    if relaunched && probe_after {
        std::thread::sleep(std::time::Duration::from_secs(7));
        probed = usage::probe_peer_usage(ws, conn, peer_id, false)
            .ok()
            .flatten()
            .is_some();
    }

    log_event(
        conn,
        "account.switch",
        peer_id,
        &format!(
            "Switched {peer_id} account {from_account} -> {chosen_id} ({reason}; relaunched={relaunched})"
        ),
        Some(&serde_json::json!({
            "peer_id": peer_id,
            "from_account": from_account,
            "to_account": chosen_id,
            "reason": reason,
            "relaunched": relaunched,
            "probed": probed,
        })),
    )?;

    if notify_master && peer_id != ws.config.project.master {
        let subj = format!("Account switched: {peer_id} ({from_account} -> {chosen_id})");
        let body = format!(
            "Peer `{peer_id}` switched credentials from `{from_account}` to `{chosen_id}`.\nReason: {reason}\nPane relaunched with session resume: {relaunched}\nRun `peerswarm budget` for updated vendor headroom."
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

    Ok(AccountSwitchOutcome {
        peer_id: peer_id.to_string(),
        from_account,
        to_account: chosen_id,
        relaunched,
        probed,
        reason: reason.to_string(),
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
        let cleared = conn.execute(
            "UPDATE accounts SET exhausted = 0, exhausted_at = NULL, last_switched_at = NULL WHERE peer_id = ?1",
            params![peer_id],
        )?;
        let _ = tmux::reset_breaker(conn, &peer_id);
        let active = active_account_id(conn, &peer_id)?;
        let probed_res = usage::probe_peer_usage(ws, conn, &peer_id, true)?;
        let probed = probed_res.is_some();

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
        let health = tmux::probe_peer_health(ws, conn, peer_id)?;
        let Some(active) = accounts.iter().find(|a| a.is_active) else {
            continue;
        };

        // Mark active account exhausted if screen shows quota_exhausted
        if health.status == "quota_exhausted" && !active.exhausted {
            conn.execute(
                "UPDATE accounts SET exhausted = 1, exhausted_at = COALESCE(exhausted_at, ?1), last_checked_at = ?1
                 WHERE peer_id = ?2 AND account_id = ?3",
                params![now_iso(), peer_id, active.account_id],
            )?;
        }

        let refreshed = list_accounts(conn, Some(peer_id))?;
        let Some(active_now) = refreshed.iter().find(|a| a.is_active) else {
            continue;
        };
        let eff_rem = effective_remaining(active_now, now);
        let needs_failover = if health.status == "quota_exhausted" || active_now.exhausted {
            true
        } else if let Some(rem) = eff_rem {
            rem <= ws.config.budget.failover_below_pct && health.status == "idle"
        } else {
            false
        };

        if !needs_failover {
            continue;
        }

        if let Some(cand) = pick_failover_candidate(
            &refreshed,
            ws.config.budget.failover_below_pct,
            ws.config.budget.failover_cooldown_secs,
            now,
        ) {
            let reason = if health.status == "quota_exhausted" || active_now.exhausted {
                format!("auto-failover: {} exhausted", active_now.account_id)
            } else {
                format!(
                    "auto-failover: {} at {:.1}% <= {:.0}% threshold (idle)",
                    active_now.account_id,
                    eff_rem.unwrap_or(0.0),
                    ws.config.budget.failover_below_pct
                )
            };
            let sw = switch_account(
                ws,
                conn,
                peer_id,
                Some(&cand.account_id),
                &reason,
                true,
                true,
            )?;
            let _ = crate::usage::emit_failover_notice(ws, conn, &sw);
            switches.push(sw);
        }
    }

    Ok(switches)
}
