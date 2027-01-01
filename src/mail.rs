use crate::config::Workspace;
use crate::db::log_event;
use crate::models::{now_iso, ContextRef, MailMessage};
use crate::proc_util::current_pid_and_ticks;
use crate::tmux::{maybe_nudge_peer, probe_peer_health, NudgeOutcome};
use anyhow::{bail, Result};
use rusqlite::{params, Connection, OptionalExtension};
use serde::Serialize;
use std::thread;
use std::time::{Duration, Instant};

pub const VALID_MAIL_KINDS: &[&str] = &[
    "request", "assign", "status", "proposal", "review", "decision", "blocker", "alert", "reply",
    "chat",
];
pub const VALID_MAIL_PRIORITIES: &[&str] = &["low", "normal", "high", "urgent"];

/// SQL filter matching messages whose kind/priority should actively wake `peerswarm wait`,
/// trigger immediate or catch-up tmux nudges, and count toward stale-unacked circuit breakers
/// (paired with `acked_at IS NULL AND read_at IS NULL` so already-read messages never re-wake
/// or trip the unresponsive-peer circuit breaker).
///
/// Peer-to-peer routine `status` updates (`priority IN ('low', 'normal')` and a sender other
/// than `operator` or `system`) are **quiet**: they are persisted in SQLite and delivered in full
/// on the recipient's next real wake or `mail inbox`, avoiding wasteful FYI/ACK wakeups.
pub const SQL_WAKING_MAIL_PREDICATE: &str =
    "(from_peer IN ('operator', 'system') OR kind != 'status' OR priority IN ('high', 'urgent'))";

/// The sender of every mail PeerSwarm writes by itself (job alerts, wake triggers, scheduling
/// pokes, audits, reminders). Nobody replies to it: `send_mail` refuses mail addressed to it.
pub const SYSTEM_SENDER: &str = "system";

/// Senders of automated mail that nobody may reply to: `system`, and the Colab and telemetry
/// `watchdog`.
const AUTOMATED_SENDERS: &[&str] = &[SYSTEM_SENDER, "watchdog"];

/// Whether a mail message should actively wake a waiting peer, trigger auto-nudges, or count
/// toward unacked circuit-breaker / stale-mail thresholds.
pub fn mail_is_waking(from_peer: &str, kind: &str, priority: &str) -> bool {
    if from_peer == "operator" || from_peer == SYSTEM_SENDER {
        return true;
    }
    !(kind == "status" && !matches!(priority, "high" | "urgent"))
}

/// Mail to `operator` is chat only. Any other kind used to become an Operator Inbox Ask, which
/// filled TJ's inbox with status replies to automated alerts (#700).
fn operator_mail_refusal(kind: &str) -> String {
    format!(
        "mail to 'operator' must be --kind chat (got --kind {kind}). Mail to operator is a chat reply on your op-<peer> thread and never becomes an Operator Inbox Ask. For a decision the operator must make, use `peerswarm ask create --from <peer> --item <id> --subject ... --body-file ... --options 'A|B'`; for a progress update, use `peerswarm item comment <id> --body-file ...`; to answer the operator in chat, use `peerswarm mail send --to operator --kind chat`."
    )
}

fn automated_sender_refusal(to: &str) -> String {
    format!(
        "'{to}' is PeerSwarm's automated sender and cannot receive mail: nobody reads replies to automated alerts. Act on the alert instead. For a decision the operator must make, use `peerswarm ask create`; for a progress update, use `peerswarm item comment <id>`; to tell the operator something, use `peerswarm mail send --to operator --kind chat`."
    )
}

/// Whether ordinary operational mail addressed to `master` may be routed to a healthy non-donor
/// duty steward when official `master` is over-burning/throttled or unavailable.
///
/// Important decisions (`decision`, `blocker`, `proposal`), human operator mail, `chat`, `alert`,
/// and `urgent` mail always stay pinned strictly to official `project.master`.
pub fn mail_allows_steward_routing(from_peer: &str, kind: &str, priority: &str) -> bool {
    from_peer != "operator"
        && from_peer != SYSTEM_SENDER
        && matches!(kind, "request" | "assign")
        && priority != "urgent"
}

#[derive(Debug, Clone)]
pub struct SendMailInput<'a> {
    pub from_peer: &'a str,
    pub to_target: &'a str,
    pub kind: &'a str,
    pub priority: &'a str,
    pub subject: &'a str,
    pub body: &'a str,
    pub item_id: Option<i64>,
    pub tier_hint: Option<&'a str>,
    pub thread_id: Option<&'a str>,
    pub artifact_path: Option<&'a str>,
    pub allow_nudge: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct SendMailResult {
    pub messages: Vec<MailMessage>,
    pub warnings: Vec<String>,
    pub nudges: Vec<NudgeOutcome>,
}

pub fn send_mail(ws: &Workspace, conn: &Connection, input: SendMailInput<'_>) -> Result<SendMailResult> {
    send_mail_with_attachments(ws, conn, input, None, None, &[])
}

pub fn send_mail_ext(
    ws: &Workspace,
    conn: &Connection,
    input: SendMailInput<'_>,
    reply_to: Option<i64>,
    client_id: Option<&str>,
) -> Result<SendMailResult> {
    send_mail_with_attachments(ws, conn, input, reply_to, client_id, &[])
}

pub fn send_mail_with_attachments(
    ws: &Workspace,
    conn: &Connection,
    input: SendMailInput<'_>,
    reply_to: Option<i64>,
    client_id: Option<&str>,
    attachment_ids: &[i64],
) -> Result<SendMailResult> {
    send_mail_with_attachments_and_context(ws, conn, input, reply_to, client_id, attachment_ids, &[])
}

pub fn send_mail_with_attachments_and_context(
    ws: &Workspace,
    conn: &Connection,
    input: SendMailInput<'_>,
    reply_to: Option<i64>,
    client_id: Option<&str>,
    attachment_ids: &[i64],
    context_refs: &[ContextRef],
) -> Result<SendMailResult> {
    send_mail_with_attachments_context_and_drain(
        ws,
        conn,
        input,
        reply_to,
        client_id,
        attachment_ids,
        context_refs,
        false,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn send_mail_with_attachments_context_and_drain(
    ws: &Workspace,
    conn: &Connection,
    input: SendMailInput<'_>,
    reply_to: Option<i64>,
    client_id: Option<&str>,
    attachment_ids: &[i64],
    context_refs: &[ContextRef],
    allow_draining: bool,
) -> Result<SendMailResult> {
    if !VALID_MAIL_KINDS.contains(&input.kind) {
        bail!(
            "invalid mail kind '{}' (expected one of: {})",
            input.kind,
            VALID_MAIL_KINDS.join(", ")
        );
    }
    if !VALID_MAIL_PRIORITIES.contains(&input.priority) {
        bail!(
            "invalid mail priority '{}' (expected one of: {})",
            input.priority,
            VALID_MAIL_PRIORITIES.join(", ")
        );
    }

    let mut warnings = Vec::new();
    let mut routed_body_prefix: Option<String> = None;

    let sender_bypasses_drain = allow_draining
        || matches!(input.from_peer, "operator" | "system" | "watchdog")
        || matches!(input.kind, "reply" | "status");

    let peer_drain_state = |peer_id: &str| -> Option<(String, Option<String>)> {
        conn.query_row(
            "SELECT schedule_state, schedule_note FROM peers WHERE id = ?1",
            params![peer_id],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?)),
        )
        .optional()
        .ok()
        .flatten()
        .filter(|(st, _)| matches!(st.as_str(), "draining" | "paused"))
    };

    let recipients: Vec<String> = match input.to_target {
        "all" => {
            let mut out = Vec::new();
            for k in ws.config.peers.keys() {
                if k.as_str() == input.from_peer {
                    continue;
                }
                if !sender_bypasses_drain {
                    if let Some((st, _)) = peer_drain_state(k) {
                        warnings.push(format!(
                            "NOTE: skipped {st} peer '{k}' from `--to all` broadcast (pass --allow-draining if urgent)."
                        ));
                        continue;
                    }
                }
                out.push(k.clone());
            }
            out
        }
        "steward" => {
            let choice = crate::schedule::select_duty_steward(ws, conn, &[input.from_peer])?;
            warnings.push(format!(
                "NOTE: routed --to steward -> '{}' ({}; official master '{}' is {}).",
                choice.peer_id, choice.reason, choice.official_master, choice.master_routing_status
            ));
            if choice.delegated_from_master {
                routed_body_prefix = Some(format!(
                    "[Duty steward: routed to '{}' ({}; official master '{}' is {}). Handle ordinary follow-up directly or escalate binding decisions via --to master --kind decision.]\n\n",
                    choice.peer_id, choice.reason, choice.official_master, choice.master_routing_status
                ));
            }
            vec![choice.peer_id]
        }
        "master" => {
            if mail_allows_steward_routing(input.from_peer, input.kind, input.priority) {
                match crate::schedule::select_duty_steward(ws, conn, &[input.from_peer]) {
                    Ok(choice) if choice.should_offload_master() => {
                        warnings.push(format!(
                            "NOTE: routed ordinary {} mail from master '{}' ({}) to duty steward '{}' ({}). Use --kind decision or --priority urgent to pin official master.",
                            input.kind,
                            choice.official_master,
                            choice.master_routing_status,
                            choice.peer_id,
                            choice.reason
                        ));
                        routed_body_prefix = Some(format!(
                            "[Duty steward routing: official master '{}' is {}; routed to '{}' ({}) to absorb ordinary follow-up. Handle directly or escalate binding decisions via --to master --kind decision.]\n\n",
                            choice.official_master, choice.master_routing_status, choice.peer_id, choice.reason
                        ));
                        vec![choice.peer_id]
                    }
                    _ => vec![ws.config.project.master.clone()],
                }
            } else {
                vec![ws.config.project.master.clone()]
            }
        }
        other => {
            // `system` and `watchdog` pass here so that the check below refuses them with its guidance.
            if !ws.config.peers.contains_key(other) && other != "operator" && !AUTOMATED_SENDERS.contains(&other) {
                bail!(
                    "unknown recipient '{}' (expected: master, steward, all, operator, or peer: {})",
                    other,
                    ws.config.peers.keys().cloned().collect::<Vec<_>>().join(", ")
                );
            }
            vec![other.to_string()]
        }
    };

    if recipients.is_empty() {
        bail!("no recipients resolved for '{}'", input.to_target);
    }
    // Checked on the resolved recipients, so `all`, `master` and `steward` cannot reach them either (review 2521).
    for recipient in &recipients {
        if AUTOMATED_SENDERS.contains(&recipient.as_str()) {
            bail!("{}", automated_sender_refusal(recipient));
        }
        if recipient == "operator" && input.kind != "chat" {
            bail!("{}", operator_mail_refusal(input.kind));
        }
        if !sender_bypasses_drain {
            if let Some((st, note)) = peer_drain_state(recipient) {
                let reason_suffix = note
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(|s| format!(" ({s})"))
                    .unwrap_or_default();
                bail!(
                    "peer '{}' is {}{} — do not send new work. If this is urgent, time-limited wind-down/handoff coordination on existing work, re-run with `--allow-draining` (or use `--kind reply` on an existing thread).",
                    recipient,
                    st,
                    reason_suffix
                );
            }
        }
    }

    let effective_body: std::borrow::Cow<'_, str> = match &routed_body_prefix {
        Some(prefix) => std::borrow::Cow::Owned(format!("{prefix}{}", input.body)),
        None => std::borrow::Cow::Borrowed(input.body),
    };

    let thread_id = input
        .thread_id
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| {
            if input.kind == "chat" {
                if input.from_peer == "operator" {
                    if input.to_target == "all" {
                        "op-all".to_string()
                    } else {
                        format!("op-{}", recipients[0])
                    }
                } else if input.to_target == "operator" {
                    format!("op-{}", input.from_peer)
                } else {
                    format!("thr-{}", &uuid::Uuid::new_v4().to_string()[..8])
                }
            } else {
                format!("thr-{}", &uuid::Uuid::new_v4().to_string()[..8])
            }
        });
    let now = now_iso();
    let clean_client_id = client_id.map(str::trim).filter(|s| !s.is_empty());
    let send_group_id = clean_client_id
        .map(str::to_string)
        .unwrap_or_else(|| format!("sg-{}", uuid::Uuid::new_v4()));

    let mut messages = Vec::new();
    let mut nudges = Vec::new();
    let wakes_recipient = mail_is_waking(input.from_peer, input.kind, input.priority);

    let attachments_json: Option<String> = if attachment_ids.is_empty() {
        None
    } else {
        Some(serde_json::to_string(attachment_ids)?)
    };
    let context_refs_json: Option<String> = if context_refs.is_empty() {
        None
    } else {
        Some(serde_json::to_string(context_refs)?)
    };

    enum RecipientPlan {
        Existing {
            id: i64,
        },
        Insert {
            recipient: String,
            initial_delivered_at: Option<String>,
        },
    }

    let mut plan: Vec<RecipientPlan> = Vec::with_capacity(recipients.len());
    let mut has_new_inserts = false;

    for recipient in &recipients {
        // Idempotent retry deduplication (Review #1747 N1): when callers supply a fixed `client_id`,
        // skip re-inserting and re-nudging any `(client_id, to_peer)` row already committed.
        if let Some(cid) = clean_client_id {
            if let Some(existing_id) = conn
                .query_row(
                    "SELECT id FROM messages WHERE client_id = ?1 AND to_peer = ?2 ORDER BY id ASC LIMIT 1",
                    params![cid, recipient],
                    |r| r.get::<_, i64>(0),
                )
                .optional()?
            {
                plan.push(RecipientPlan::Existing { id: existing_id });
                continue;
            }
        }

        let mut peer_waiter_alive = false;
        if ws.config.peers.contains_key(recipient) {
            if let Ok(health) = probe_peer_health(ws, conn, recipient) {
                peer_waiter_alive = health.waiter_alive;
                if health.status == "quota_exhausted" {
                    warnings.push(format!(
                        "WARNING: recipient '{}' appears QUOTA/AUTH EXHAUSTED ({}). Message queued in SQLite; avoid hammering or route work to another peer.",
                        recipient,
                        health.diagnostic.unwrap_or_default()
                    ));
                } else if health.breaker_state == "open" {
                    let suffix = if crate::tmux::breaker_blocks_nudge(&health, &ws.config.health) {
                        "Message stored in SQLite; auto-nudge suppressed."
                    } else {
                        "Message stored in SQLite."
                    };
                    warnings.push(format!(
                        "WARNING: recipient '{}' circuit breaker is OPEN ({}). {}",
                        recipient,
                        health.breaker_reason.unwrap_or_default(),
                        suffix
                    ));
                } else if wakes_recipient
                    && health.waking_unacked_count >= ws.config.health.max_unacked_depth - 2
                {
                    warnings.push(format!(
                        "NOTE: recipient '{}' already has {} waking unacked messages (threshold {}).",
                        recipient, health.waking_unacked_count, ws.config.health.max_unacked_depth
                    ));
                }
            }
        }

        let initial_delivered_at = if peer_waiter_alive && wakes_recipient {
            Some(now.clone())
        } else {
            None
        };
        has_new_inserts = true;
        plan.push(RecipientPlan::Insert {
            recipient: recipient.clone(),
            initial_delivered_at,
        });
    }

    // Atomic message + message_context_refs persistence (Review #109 I1):
    // use a SAVEPOINT so both standalone and nested transactions remain atomic and any
    // join-table insert failure rolls back the message row(s) completely before nudges/response.
    let mut inserted_ids: Vec<i64> = Vec::new();
    if has_new_inserts {
        conn.execute_batch("SAVEPOINT ps_mail_insert")?;
        let insert_res: Result<Vec<i64>> = (|| {
            let mut ids = Vec::new();
            for entry in &plan {
                let RecipientPlan::Insert {
                    recipient,
                    initial_delivered_at,
                } = entry
                else {
                    continue;
                };
                conn.execute(
                    "INSERT INTO messages (
                        thread_id, from_peer, to_peer, kind, priority, subject, body,
                        item_id, tier_hint, artifact_path, created_at, delivered_at, reply_to, client_id,
                        attachments_json, context_refs_json, send_group_id
                    ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17)",
                    params![
                        thread_id,
                        input.from_peer,
                        recipient,
                        input.kind,
                        input.priority,
                        input.subject,
                        effective_body.as_ref(),
                        input.item_id,
                        input.tier_hint,
                        input.artifact_path,
                        now,
                        initial_delivered_at.as_deref(),
                        reply_to,
                        clean_client_id,
                        attachments_json,
                        context_refs_json,
                        send_group_id
                    ],
                )?;
                let msg_id = conn.last_insert_rowid();
                for cref in context_refs {
                    conn.execute(
                        "INSERT OR IGNORE INTO message_context_refs (message_id, ref_kind, ref_id)
                         VALUES (?1, ?2, ?3)",
                        params![msg_id, cref.kind, cref.id],
                    )?;
                }
                ids.push(msg_id);
            }
            Ok(ids)
        })();
        inserted_ids = match insert_res {
            Ok(ids) => {
                conn.execute_batch("RELEASE SAVEPOINT ps_mail_insert")?;
                ids
            }
            Err(err) => {
                let _ = conn.execute_batch(
                    "ROLLBACK TO SAVEPOINT ps_mail_insert; RELEASE SAVEPOINT ps_mail_insert",
                );
                return Err(err);
            }
        };
    }

    let mut inserted_iter = inserted_ids.iter().copied();
    for entry in plan {
        match entry {
            RecipientPlan::Existing { id } => {
                messages.push(get_message(conn, id)?);
            }
            RecipientPlan::Insert {
                recipient,
                initial_delivered_at,
            } => {
                let id = inserted_iter
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("internal error: missing inserted message id"))?;
                let mut effective_delivered_at = initial_delivered_at;

                if input.allow_nudge
                    && wakes_recipient
                    && ws.config.health.auto_nudge_on_mail
                    && ws.config.peers.contains_key(&recipient)
                {
                    let chat_prompt = if input.kind == "chat" && input.from_peer == "operator" {
                        if !context_refs.is_empty() {
                            Some(format!(
                                "Operator sent a contextual chat message (msg #{id}, thread {thread_id}). Run `peerswarm mail inbox --peer {recipient} --unread` and reply promptly via `peerswarm mail send --from {recipient} --to operator --thread {thread_id} --reply-to {id} --kind chat`."
                            ))
                        } else {
                            Some(format!(
                                "Operator sent a chat message (msg #{id}, thread {thread_id}). Run `peerswarm mail inbox --peer {recipient} --unread` and reply promptly in the same thread via `peerswarm mail send --from {recipient} --to operator --thread {thread_id} --kind chat`."
                            ))
                        }
                    } else {
                        None
                    };
                    if let Ok(outcome) =
                        maybe_nudge_peer(ws, conn, &recipient, chat_prompt.as_deref(), false)
                    {
                        if outcome.nudged {
                            let delivered_ts = now_iso();
                            let _ = conn.execute(
                                "UPDATE messages SET delivered_at = COALESCE(delivered_at, ?1) WHERE id = ?2",
                                params![delivered_ts, id],
                            );
                            if effective_delivered_at.is_none() {
                                effective_delivered_at = Some(delivered_ts);
                            }
                        }
                        nudges.push(outcome);
                    }
                }

                let msg = match get_message(conn, id) {
                    Ok(m) => m,
                    Err(_) => {
                        // Message row is already committed; avoid returning an error after commit
                        // and nudge on a transient post-commit read failure (Review #1747 N1).
                        let mut m = MailMessage {
                            id,
                            thread_id: thread_id.clone(),
                            from_peer: input.from_peer.to_string(),
                            to_peer: recipient.clone(),
                            kind: input.kind.to_string(),
                            priority: input.priority.to_string(),
                            subject: input.subject.to_string(),
                            body: effective_body.as_ref().to_string(),
                            item_id: input.item_id,
                            tier_hint: input.tier_hint.map(str::to_string),
                            artifact_path: input.artifact_path.map(str::to_string),
                            created_at: now.clone(),
                            read_at: None,
                            acked_at: None,
                            delivered_at: effective_delivered_at,
                            reply_to,
                            client_id: clean_client_id.map(str::to_string),
                            attachments: Vec::new(),
                            context_refs: Vec::new(),
                        };
                        hydrate_message_meta(
                            conn,
                            &mut m,
                            attachments_json.as_deref(),
                            context_refs_json.as_deref(),
                        );
                        m
                    }
                };
                messages.push(msg);

                // Mail to `operator` is always chat (checked above): it goes to the operator chat
                // thread with a deep-linked chat Web Push and never becomes an Operator Inbox Ask.
                if recipient == "operator" && input.from_peer != "operator" && input.allow_nudge {
                    let preview = if input.subject.starts_with("[Colab Watchdog")
                        || crate::telemetry_cadence::source_of(input.subject).is_some()
                    {
                        input.subject
                    } else if input.body.trim().is_empty() {
                        input.subject
                    } else {
                        input.body
                    };
                    let payload = crate::push::build_chat_push_payload(input.from_peer, preview, id);
                    crate::push::notify_async(
                        ws,
                        payload["title"].as_str().unwrap_or("Peer replied").to_string(),
                        payload["body"].as_str().unwrap_or("").to_string(),
                        payload["url"].as_str().unwrap_or("/#chat").to_string(),
                        payload["tag"].as_str().unwrap_or("peerswarm-chat").to_string(),
                        None,
                    );
                }
            }
        }
    }

    if !inserted_ids.is_empty() {
        log_event(
            conn,
            "mail.send",
            input.from_peer,
            &format!(
                "[{}] {} -> {}: {}",
                input.kind, input.from_peer, input.to_target, input.subject
            ),
            Some(&serde_json::json!({
                "kind": input.kind,
                "from": input.from_peer,
                "to": input.to_target,
                "thread_id": thread_id,
                "message_ids": inserted_ids,
            })),
        )?;
    }

    Ok(SendMailResult {
        messages,
        warnings,
        nudges,
    })
}

fn hydrate_message_meta(
    conn: &Connection,
    msg: &mut MailMessage,
    att_json: Option<&str>,
    ctx_json: Option<&str>,
) {
    let ids = crate::artifact::parse_attachment_ids_json(att_json);
    if !ids.is_empty() {
        msg.attachments = crate::artifact::load_attachments_by_ids(conn, &ids);
    }
    let ctx_refs = crate::context::hydrate_context_refs_json(conn, ctx_json);
    if !ctx_refs.is_empty() {
        msg.context_refs = ctx_refs;
    }
}

pub fn get_message(conn: &Connection, id: i64) -> Result<MailMessage> {
    let triple = conn
        .query_row(
            "SELECT id, thread_id, from_peer, to_peer, kind, priority, subject, body,
                    item_id, tier_hint, artifact_path, created_at, read_at, acked_at,
                    delivered_at, reply_to, client_id, attachments_json, context_refs_json
             FROM messages WHERE id = ?1",
            params![id],
            map_message_with_meta_json,
        )
        .optional()?
        .ok_or_else(|| anyhow::anyhow!("message #{id} not found"))?;
    let (mut msg, att_json, ctx_json) = triple;
    hydrate_message_meta(conn, &mut msg, att_json.as_deref(), ctx_json.as_deref());
    Ok(msg)
}

pub fn inbox(
    conn: &Connection,
    peer: &str,
    unread_only: bool,
    limit: i64,
) -> Result<Vec<MailMessage>> {
    let sql = if unread_only {
        "SELECT id, thread_id, from_peer, to_peer, kind, priority, subject, body,
                item_id, tier_hint, artifact_path, created_at, read_at, acked_at,
                delivered_at, reply_to, client_id, attachments_json, context_refs_json
         FROM messages WHERE to_peer = ?1 AND acked_at IS NULL
         ORDER BY
           CASE WHEN kind = 'chat' AND from_peer = 'operator' THEN -1
                WHEN priority = 'urgent' THEN 0
                WHEN priority = 'high' THEN 1
                WHEN priority = 'normal' THEN 2
                ELSE 3 END ASC,
           id ASC
         LIMIT ?2"
    } else {
        "SELECT id, thread_id, from_peer, to_peer, kind, priority, subject, body,
                item_id, tier_hint, artifact_path, created_at, read_at, acked_at,
                delivered_at, reply_to, client_id, attachments_json, context_refs_json
         FROM messages WHERE to_peer = ?1
         ORDER BY id DESC LIMIT ?2"
    };
    let mut stmt = conn.prepare(sql)?;
    let mut triples = Vec::new();
    for r in stmt.query_map(params![peer, limit], map_message_with_meta_json)? {
        triples.push(r?);
    }
    let mut out = Vec::with_capacity(triples.len());
    for (mut m, att_json, ctx_json) in triples {
        hydrate_message_meta(conn, &mut m, att_json.as_deref(), ctx_json.as_deref());
        out.push(m);
    }
    Ok(out)
}

pub fn read_message(
    conn: &Connection,
    id: i64,
    ack: bool,
    peer: Option<&str>,
) -> Result<MailMessage> {
    let _msg = get_message(conn, id)?;
    let now = now_iso();
    if ack {
        conn.execute(
            "UPDATE messages SET read_at = COALESCE(read_at, ?1), acked_at = COALESCE(acked_at, ?1) WHERE id = ?2",
            params![now, id],
        )?;
    } else {
        conn.execute(
            "UPDATE messages SET read_at = COALESCE(read_at, ?1) WHERE id = ?2",
            params![now, id],
        )?;
    }
    if let Some(p) = peer {
        let _ = conn.execute(
            "UPDATE peers SET last_heartbeat_at = ?1, last_seen_at = ?1 WHERE id = ?2",
            params![now, p],
        );
    }
    get_message(conn, id)
}

pub fn ack_messages(conn: &Connection, ids: &[i64], peer: Option<&str>) -> Result<usize> {
    let now = now_iso();
    let mut count = 0usize;
    for id in ids {
        let n = conn.execute(
            "UPDATE messages SET read_at = COALESCE(read_at, ?1), acked_at = COALESCE(acked_at, ?1) WHERE id = ?2",
            params![now, id],
        )?;
        count += n;
    }
    if let Some(p) = peer {
        let _ = conn.execute(
            "UPDATE peers SET last_heartbeat_at = ?1, last_seen_at = ?1 WHERE id = ?2",
            params![now, p],
        );
    }
    Ok(count)
}

pub fn list_thread(conn: &Connection, thread_id: &str) -> Result<Vec<MailMessage>> {
    let mut stmt = conn.prepare(
        "SELECT id, thread_id, from_peer, to_peer, kind, priority, subject, body,
                item_id, tier_hint, artifact_path, created_at, read_at, acked_at,
                delivered_at, reply_to, client_id, attachments_json, context_refs_json
         FROM messages WHERE thread_id = ?1 ORDER BY id ASC",
    )?;
    let mut triples = Vec::new();
    for r in stmt.query_map(params![thread_id], map_message_with_meta_json)? {
        triples.push(r?);
    }
    let mut out = Vec::with_capacity(triples.len());
    for (mut m, att_json, ctx_json) in triples {
        hydrate_message_meta(conn, &mut m, att_json.as_deref(), ctx_json.as_deref());
        out.push(m);
    }
    Ok(out)
}

pub fn list_all_mail(
    conn: &Connection,
    peer_filter: Option<&str>,
    item_id: Option<i64>,
    limit: i64,
) -> Result<Vec<MailMessage>> {
    let mut clauses = Vec::new();
    let mut values: Vec<rusqlite::types::Value> = Vec::new();
    if let Some(p) = peer_filter {
        clauses.push(format!("(from_peer = ?{} OR to_peer = ?{})", values.len() + 1, values.len() + 1));
        values.push(rusqlite::types::Value::Text(p.to_string()));
    }
    if let Some(iid) = item_id {
        clauses.push(format!("item_id = ?{}", values.len() + 1));
        values.push(rusqlite::types::Value::Integer(iid));
    }
    let where_sql = if clauses.is_empty() {
        String::new()
    } else {
        format!("WHERE {}", clauses.join(" AND "))
    };
    let sql = format!(
        "SELECT id, thread_id, from_peer, to_peer, kind, priority, subject, body,
                item_id, tier_hint, artifact_path, created_at, read_at, acked_at,
                delivered_at, reply_to, client_id, attachments_json, context_refs_json
         FROM messages {where_sql} ORDER BY id DESC LIMIT ?{}",
        values.len() + 1
    );
    values.push(rusqlite::types::Value::Integer(limit));
    let mut stmt = conn.prepare(&sql)?;
    let mut triples = Vec::new();
    for r in stmt.query_map(rusqlite::params_from_iter(values.iter()), map_message_with_meta_json)? {
        triples.push(r?);
    }
    let mut out = Vec::with_capacity(triples.len());
    for (mut m, att_json, ctx_json) in triples {
        hydrate_message_meta(conn, &mut m, att_json.as_deref(), ctx_json.as_deref());
        out.push(m);
    }
    Ok(out)
}

#[derive(Debug, Clone, Serialize)]
pub struct WaitWakePayload {
    pub woken: bool,
    pub peer: String,
    pub unread_messages: Vec<MailMessage>,
    pub open_assigned_items: i64,
    pub pending_merges: i64,
    pub approved_merges: i64,
    pub pending_reviews: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pacing_hint: Option<crate::schedule::SoftPacingHint>,
}

/// Zero-token reactive waiter: registers PID in SQLite so peers know this coordinator is
/// actively listening (suppressing tmux nudges), and wakes immediately on unread mail or
/// requested work/merge triggers.
pub fn wait_for_events(
    ws: &Workspace,
    conn: &Connection,
    peer_id: &str,
    timeout_secs: u64,
    poll_ms: u64,
    wake_on_merges: bool,
) -> Result<WaitWakePayload> {
    if !ws.config.peers.contains_key(peer_id) {
        bail!("unknown peer '{}'", peer_id);
    }
    let (pid, ticks) = current_pid_and_ticks();
    let deadline = if timeout_secs > 0 {
        Some(Instant::now() + Duration::from_secs(timeout_secs))
    } else {
        None
    };
    let register_max_wait = deadline
        .map(|dl| dl.saturating_duration_since(Instant::now()).min(Duration::from_secs(10)))
        .unwrap_or_else(|| Duration::from_secs(10));
    let register_deadline = Instant::now() + register_max_wait;
    crate::db::retry_sqlite_busy_bounded(
        8,
        register_max_wait,
        crate::db::SQLITE_BUSY_RETRY_BASE,
        crate::db::SQLITE_BUSY_RETRY_MAX,
        || {
            let remaining = register_deadline.saturating_duration_since(Instant::now());
            let _busy_guard = crate::db::BusyTimeoutRefGuard::clamp(conn, remaining);
            let now = now_iso();
            conn.execute(
                "UPDATE peers SET
                    waiter_pid = ?1,
                    waiter_start_ticks = ?2,
                    status = 'waiting',
                    status_evidence = NULL,
                    status_dismissed_status = NULL,
                    status_dismissed_hash = NULL,
                    status_dismissed_at = NULL,
                    last_heartbeat_at = ?3,
                    last_seen_at = ?3
                 WHERE id = ?4",
                params![pid, ticks, now, peer_id],
            )?;
            Ok(())
        },
    )?;

    struct WaiterGuard<'a> {
        conn: &'a Connection,
        peer_id: String,
        pid: i64,
    }
    impl Drop for WaiterGuard<'_> {
        fn drop(&mut self) {
            let drop_budget = Duration::from_secs(2);
            let drop_deadline = Instant::now() + drop_budget;
            let _ = crate::db::retry_sqlite_busy_bounded(
                3,
                drop_budget,
                crate::db::SQLITE_BUSY_RETRY_BASE,
                crate::db::SQLITE_BUSY_RETRY_MAX,
                || {
                    let remaining = drop_deadline.saturating_duration_since(Instant::now());
                    let _busy_guard = crate::db::BusyTimeoutRefGuard::clamp(self.conn, remaining);
                    self.conn.execute(
                        "UPDATE peers SET waiter_pid = NULL, waiter_start_ticks = NULL WHERE id = ?1 AND waiter_pid = ?2",
                        params![self.peer_id, self.pid],
                    )?;
                    Ok(())
                },
            );
        }
    }
    let _guard = WaiterGuard {
        conn,
        peer_id: peer_id.to_string(),
        pid,
    };

    let sleep_dur = Duration::from_millis(poll_ms.clamp(50, 5000));
    let mut last_hb = Instant::now();
    let mut busy_attempt: u32 = 0;

    loop {
        let poll_res: Result<(Vec<MailMessage>, i64, i64, i64, i64, i64)> = (|| {
            let unread = inbox(conn, peer_id, true, 50)?;
            let unread_operator_chat: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM messages
                     WHERE to_peer = ?1 AND from_peer = 'operator' AND kind = 'chat'
                       AND acked_at IS NULL AND read_at IS NULL",
                    params![peer_id],
                    |r| r.get(0),
                )
                .unwrap_or(0);
            let pending_merges: i64 = conn.query_row(
                "SELECT COUNT(*) FROM merges WHERE status = 'pending'",
                [],
                |r| r.get(0),
            )?;
            let approved_merges: i64 = conn.query_row(
                "SELECT COUNT(*) FROM merges WHERE status = 'approved'",
                [],
                |r| r.get(0),
            )?;
            let pending_reviews: i64 = conn.query_row(
                "SELECT COUNT(*) FROM reviews WHERE reviewer_peer = ?1 AND status = 'pending' AND review_engine != 'ocr'",
                params![peer_id],
                |r| r.get(0),
            )?;
            let open_assigned_items: i64 = conn.query_row(
                "SELECT COUNT(*) FROM items WHERE owner_peer = ?1 AND status IN ('open', 'in_progress')",
                params![peer_id],
                |r| r.get(0),
            )?;
            Ok((
                unread,
                unread_operator_chat,
                pending_merges,
                approved_merges,
                pending_reviews,
                open_assigned_items,
            ))
        })();

        let (
            unread,
            unread_operator_chat,
            pending_merges,
            approved_merges,
            pending_reviews,
            open_assigned_items,
        ) = match poll_res {
            Ok(v) => {
                busy_attempt = 0;
                v
            }
            Err(err) if crate::db::is_sqlite_busy_or_locked(&err) => {
                crate::db::sleep_poll_loop_sqlite_busy(deadline, &mut busy_attempt, err, || {
                    "wait timed out while database remained locked".to_string()
                })?;
                continue;
            }
            Err(err) => return Err(err),
        };

        let has_waking_mail = unread
            .iter()
            .any(|m| m.read_at.is_none() && mail_is_waking(&m.from_peer, &m.kind, &m.priority));
        let actionable_merges = wake_on_merges
            && (pending_merges > 0 || approved_merges > 0)
            && has_actionable_merges_for_peer(ws, conn, peer_id);

        if has_waking_mail
            || unread_operator_chat > 0
            || pending_reviews > 0
            || actionable_merges
        {
            let pacing_hint = crate::schedule::build_soft_pacing_hint(ws, conn, peer_id)
                .ok()
                .flatten();
            return Ok(WaitWakePayload {
                woken: true,
                peer: peer_id.to_string(),
                unread_messages: unread,
                open_assigned_items,
                pending_merges,
                approved_merges,
                pending_reviews,
                pacing_hint,
            });
        }

        if let Some(dl) = deadline {
            if Instant::now() >= dl {
                let pacing_hint = crate::schedule::build_soft_pacing_hint(ws, conn, peer_id)
                    .ok()
                    .flatten();
                return Ok(WaitWakePayload {
                    woken: false,
                    peer: peer_id.to_string(),
                    unread_messages: Vec::new(),
                    open_assigned_items,
                    pending_merges,
                    approved_merges,
                    pending_reviews,
                    pacing_hint,
                });
            }
        }

        if last_hb.elapsed() >= Duration::from_secs(30) {
            let hb_budget = Duration::from_secs(2);
            let hb_deadline = Instant::now() + hb_budget;
            let _ = crate::db::retry_sqlite_busy_bounded(
                3,
                hb_budget,
                crate::db::SQLITE_BUSY_RETRY_BASE,
                crate::db::SQLITE_BUSY_RETRY_MAX,
                || {
                    let remaining = hb_deadline.saturating_duration_since(Instant::now());
                    let _busy_guard = crate::db::BusyTimeoutRefGuard::clamp(conn, remaining);
                    conn.execute(
                        "UPDATE peers SET last_heartbeat_at = ?1, last_seen_at = ?1 WHERE id = ?2",
                        params![now_iso(), peer_id],
                    )?;
                    Ok(())
                },
            );
            last_hb = Instant::now();
        }
        thread::sleep(sleep_dur);
    }
}

fn has_actionable_merges_for_peer(ws: &Workspace, conn: &Connection, peer_id: &str) -> bool {
    let Ok(mut stmt) = conn.prepare(
        "SELECT id, status, submitted_by, claimed_by, updated_at
         FROM merges
         WHERE status IN ('pending', 'approved')
         ORDER BY id ASC",
    ) else {
        return true;
    };
    let rows: Vec<(i64, String, String, Option<String>, String)> = match stmt.query_map([], |r| {
        Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
    }) {
        Ok(iter) => iter.filter_map(|r| r.ok()).collect(),
        Err(_) => return true,
    };

    let now = chrono::Utc::now();
    for (merge_id, status, submitted_by, claimed_by, updated_at) in rows {
        // Already claimed by another peer: never wake this peer for it.
        if claimed_by.as_deref().is_some_and(|c| c != peer_id) {
            continue;
        }
        // Pending merges still awaiting an open code review are not ready to land yet.
        if status == "pending" {
            let open_reviews: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM reviews
                     WHERE merge_id = ?1 AND kind = 'code' AND status IN ('pending', 'in_progress')",
                    params![merge_id],
                    |r| r.get(0),
                )
                .unwrap_or(0);
            if open_reviews > 0 {
                continue;
            }
        }
        // When official master is throttled/donor and a healthy non-donor duty steward exists,
        // avoid waking master via `--merges` unless master already claimed it or the merge has
        // waited >= 20 minutes unclaimed as a safety backstop.
        if peer_id == ws.config.project.master && claimed_by.as_deref() != Some(peer_id) {
            let age_mins = chrono::DateTime::parse_from_rfc3339(&updated_at)
                .ok()
                .map(|dt| (now - dt.with_timezone(&chrono::Utc)).num_minutes().max(0))
                .unwrap_or(0);
            if age_mins < 20 {
                if let Ok(choice) =
                    crate::schedule::select_duty_steward(ws, conn, &[submitted_by.as_str()])
                {
                    if choice.should_offload_master() {
                        continue;
                    }
                }
            }
        }
        return true;
    }
    false
}

fn map_message_with_meta_json(
    r: &rusqlite::Row<'_>,
) -> rusqlite::Result<(MailMessage, Option<String>, Option<String>)> {
    let msg = MailMessage {
        id: r.get(0)?,
        thread_id: r.get(1)?,
        from_peer: r.get(2)?,
        to_peer: r.get(3)?,
        kind: r.get(4)?,
        priority: r.get(5)?,
        subject: r.get(6)?,
        body: r.get(7)?,
        item_id: r.get(8)?,
        tier_hint: r.get(9)?,
        artifact_path: r.get(10)?,
        created_at: r.get(11)?,
        read_at: r.get(12)?,
        acked_at: r.get(13)?,
        delivered_at: r.get(14)?,
        reply_to: r.get(15)?,
        client_id: r.get(16)?,
        attachments: Vec::new(),
        context_refs: Vec::new(),
    };
    let att_json: Option<String> = r.get(17)?;
    let ctx_json: Option<String> = r.get(18)?;
    Ok((msg, att_json, ctx_json))
}

/// Compact standing pre-authorization footer printed by `peerswarm mail read` for actionable
/// internal peer-to-peer messages so coordinators (especially across context compactions) never
/// stall waiting in local terminal scrollback for operator approval to reply to sibling peers.
pub fn format_peer_reply_auth_footer(ws: &Workspace, msg: &MailMessage) -> Option<String> {
    if msg.from_peer == msg.to_peer
        || !ws.config.peers.contains_key(&msg.from_peer)
        || !ws.config.peers.contains_key(&msg.to_peer)
    {
        return None;
    }
    if !matches!(
        msg.kind.as_str(),
        "request" | "assign" | "proposal" | "review" | "decision" | "blocker"
    ) {
        return None;
    }
    Some(format!(
        "[swarm-auth] Internal peer mail from `{}` — pre-authorized to reply directly via `peerswarm mail send --from {} --to {} --thread {} --kind reply ...` (including local commit SHAs, branch/worktree/entry paths, and checksums) without asking the operator or waiting in scrollback.",
        msg.from_peer, msg.to_peer, msg.from_peer, msg.thread_id
    ))
}

/// Compact standing reminder printed on non-empty `peerswarm mail inbox`, `peerswarm wait`
/// mail wakes, and operator-sent `peerswarm mail read` so coordinators (especially across
/// context compactions) never leave operator updates or human-decision prompts stranded in
/// local terminal scrollback or interactive CLI prompt tools, while avoiding routine chat noise.
pub fn format_operator_comms_footer(peer_id: &str) -> String {
    format!(
        "[operator-comms] Operator does not monitor your console: use `peerswarm mail send --from {peer_id} --to operator --kind chat` for major milestones, unexpected blockers, or direct operator replies (skip routine job/review ticks), and ALWAYS use `peerswarm ask create --from {peer_id} ...` for human decisions (never `request_user_input*`, `message_user`, or console-only questions)."
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_wait_for_events_survives_transient_sqlite_busy() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        std::fs::create_dir_all(repo.join("peerswarm.state/work")).unwrap();
        std::fs::write(
            repo.join("peerswarm.toml"),
            r#"
[project]
name = "mail-wait-busy-test"
master = "agy"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"
"#,
        )
        .unwrap();
        let ws = Workspace::load_from_root(repo.to_path_buf()).unwrap();
        let mut locker = crate::db::open_workspace_db(&ws).unwrap();

        // Hold BEGIN IMMEDIATE longer than the waiter's 25ms busy_timeout while wait_for_events
        // registers its waiter_pid + initial heartbeat.
        let write_tx = locker
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .unwrap();
        let ws_wait = Workspace::load_from_root(ws.repo_root.clone()).unwrap();
        let db_path = ws.db_path.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        let h = thread::spawn(move || {
            let conn = crate::db::open_db(&db_path).unwrap();
            conn.busy_timeout(Duration::from_millis(25)).unwrap();
            let _ = tx.send(wait_for_events(&ws_wait, &conn, "agy", 5, 50, false));
        });

        let early = rx.recv_timeout(Duration::from_millis(400));
        assert!(
            matches!(early, Err(std::sync::mpsc::RecvTimeoutError::Timeout)),
            "wait_for_events must retry SQLITE_BUSY during registration: {early:?}"
        );

        // Insert a waking message inside the same write transaction and commit.
        write_tx
            .execute(
                "INSERT INTO messages (thread_id, from_peer, to_peer, kind, priority, subject, body, created_at)
                 VALUES ('thr-busy', 'operator', 'agy', 'request', 'normal', 'wake', 'hi', ?1)",
                params![now_iso()],
            )
            .unwrap();
        write_tx.commit().unwrap();

        let payload = rx
            .recv_timeout(Duration::from_secs(5))
            .expect("wait_for_events should finish after writer commits")
            .expect("wait_for_events must survive transient SQLITE_BUSY");
        h.join().unwrap();
        assert!(payload.woken);
        assert_eq!(payload.unread_messages.len(), 1);
    }

    /// #700 review 2521: the recipient checks apply to who a route resolves to, so a configured peer that happens to be
    /// named `system`, `watchdog` or `operator` cannot be reached through `all`, `master` or `steward` either.
    #[test]
    fn test_item700_routes_cannot_reach_refused_recipients() {
        let make_ws = |master: &str, extra: &str| {
            let tmp = tempfile::tempdir().unwrap();
            let repo = tmp.path().join("repo");
            std::fs::create_dir_all(repo.join("peerswarm.state/work")).unwrap();
            let peer = |id: &str| format!("\n[peers.{id}]\ncli = \"codex\"\nvendor = \"openai\"\nmodel = \"gpt-6.2-sol\"\n");
            let toml = format!(
                "[project]\nname = \"mail-700-test\"\nmaster = \"{master}\"\n\n[health]\nauto_nudge_on_mail = false\n{}{}{}",
                peer("agy"),
                peer("codex"),
                peer(extra)
            );
            std::fs::write(repo.join("peerswarm.toml"), toml).unwrap();
            let ws = Workspace::load_from_root(repo.to_path_buf()).unwrap();
            let conn = crate::db::open_workspace_db(&ws).unwrap();
            (tmp, ws, conn)
        };
        let input = |from: &'static str, to: &'static str, kind: &'static str| SendMailInput {
            from_peer: from,
            to_target: to,
            kind,
            priority: "normal",
            subject: "s",
            body: "b",
            item_id: None,
            tier_hint: None,
            thread_id: None,
            artifact_path: None,
            allow_nudge: false,
        };
        let stored = |conn: &Connection| -> i64 { conn.query_row("SELECT COUNT(*) FROM messages", [], |r| r.get(0)).unwrap() };

        for name in ["system", "watchdog"] {
            let (_tmp, ws, conn) = make_ws("agy", name);
            let err = send_mail(&ws, &conn, input("agy", "all", "request")).unwrap_err().to_string();
            assert!(err.contains("automated sender"), "--to all reaching '{name}': {err}");
            assert_eq!(stored(&conn), 0, "nothing is stored for any recipient when one is refused");
            let (_tmp, ws, conn) = make_ws(name, name);
            let err = send_mail(&ws, &conn, input("codex", "master", "request")).unwrap_err().to_string();
            assert!(err.contains("automated sender"), "--to master resolving to '{name}': {err}");
            let err = send_mail(&ws, &conn, input("codex", name, "chat")).unwrap_err().to_string();
            assert!(err.contains("automated sender"), "--to {name} directly: {err}");
            assert_eq!(stored(&conn), 0);
        }

        let (_tmp, ws, conn) = make_ws("agy", "operator");
        let err = send_mail(&ws, &conn, input("agy", "all", "status")).unwrap_err().to_string();
        assert!(err.contains("must be --kind chat"), "--to all reaching 'operator': {err}");
        assert_eq!(stored(&conn), 0);
        let (_tmp, ws, conn) = make_ws("operator", "operator");
        let err = send_mail(&ws, &conn, input("codex", "master", "request")).unwrap_err().to_string();
        assert!(err.contains("must be --kind chat"), "--to master resolving to 'operator': {err}");
        assert_eq!(stored(&conn), 0);

        // Ordinary routes are unchanged.
        let (_tmp, ws, conn) = make_ws("agy", "claude");
        assert_eq!(send_mail(&ws, &conn, input("agy", "all", "request")).unwrap().messages.len(), 2);
        assert_eq!(send_mail(&ws, &conn, input("codex", "master", "request")).unwrap().messages[0].to_peer, "agy");
    }

    #[test]
    fn test_send_mail_ext_deduplicates_fixed_client_id_per_recipient() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        std::fs::create_dir_all(repo.join("peerswarm.state/work")).unwrap();
        std::fs::write(
            repo.join("peerswarm.toml"),
            r#"
[project]
name = "mail-dedup-test"
master = "agy"

[health]
auto_nudge_on_mail = false

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"

[peers.codex]
cli = "codex"
vendor = "openai"
model = "gpt-6.2-sol"
"#,
        )
        .unwrap();
        let ws = Workspace::load_from_root(repo.to_path_buf()).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();

        let make_input = || SendMailInput {
            from_peer: "operator",
            to_target: "all",
            kind: "alert",
            priority: "high",
            subject: "Job #42 FAILED",
            body: "check logs",
            item_id: None,
            tier_hint: None,
            thread_id: None,
            artifact_path: None,
            allow_nudge: true,
        };

        let first = send_mail_ext(&ws, &conn, make_input(), None, Some("job-42-failed-all"))
            .expect("initial send_mail_ext must succeed");
        assert_eq!(first.messages.len(), 2);

        let second = send_mail_ext(&ws, &conn, make_input(), None, Some("job-42-failed-all"))
            .expect("retried send_mail_ext must succeed idempotently");
        assert_eq!(second.messages.len(), 2);
        assert_eq!(
            first.messages.iter().map(|m| m.id).collect::<Vec<_>>(),
            second.messages.iter().map(|m| m.id).collect::<Vec<_>>(),
            "retried send_mail_ext with same client_id must return existing rows"
        );
        assert!(
            second.nudges.is_empty(),
            "deduped retry must not trigger a second nudge"
        );

        let msg_count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM messages WHERE client_id = 'job-42-failed-all'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(msg_count, 2, "must have exactly 1 row per recipient");

        let ev_count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM events WHERE kind = 'mail.send'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(ev_count, 1, "deduped retry must not emit a duplicate mail.send event");

        // Simulate a post-commit failure (e.g. SQLITE_BUSY in log_event after RELEASE SAVEPOINT)
        // followed by a retry with the same fixed client_id: must never insert a duplicate row.
        conn.execute_batch(
            "CREATE TRIGGER fail_mail_send_event BEFORE INSERT ON events
             WHEN NEW.kind = 'mail.send'
             BEGIN SELECT RAISE(ABORT, 'simulated post-commit failure'); END",
        )
        .unwrap();
        let make_single = || SendMailInput {
            from_peer: "operator",
            to_target: "codex",
            kind: "alert",
            priority: "high",
            subject: "Job #99 FAILED",
            body: "check logs",
            item_id: None,
            tier_hint: None,
            thread_id: None,
            artifact_path: None,
            allow_nudge: true,
        };
        let err = send_mail_ext(&ws, &conn, make_single(), None, Some("job-99-failed-codex"))
            .expect_err("trigger must fail log_event after message commit");
        assert!(format!("{err:#}").contains("simulated post-commit failure"));
        conn.execute_batch("DROP TRIGGER fail_mail_send_event").unwrap();

        let retry_res = send_mail_ext(&ws, &conn, make_single(), None, Some("job-99-failed-codex"))
            .expect("retry after post-commit failure must succeed idempotently");
        assert_eq!(retry_res.messages.len(), 1);
        assert!(retry_res.nudges.is_empty());
        let single_count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM messages WHERE client_id = 'job-99-failed-codex'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            single_count, 1,
            "retry after post-commit failure must not create a duplicate message row"
        );
    }

    #[test]
    fn test_peer_reply_auth_footer_only_for_sibling_actionable_mail() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        std::fs::create_dir_all(repo.join("peerswarm.state/work")).unwrap();
        std::fs::write(
            repo.join("peerswarm.toml"),
            r#"
[project]
name = "auth-footer-test"
master = "agy"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"

[peers.codex]
cli = "codex"
vendor = "openai"
model = "gpt-6.3-astra"
"#,
        )
        .unwrap();
        let ws = Workspace::load_from_root(repo.to_path_buf()).unwrap();
        let make_msg = |from: &str, to: &str, kind: &str| MailMessage {
            id: 1,
            thread_id: "thr-test".to_string(),
            from_peer: from.to_string(),
            to_peer: to.to_string(),
            kind: kind.to_string(),
            priority: "high".to_string(),
            subject: "Send frozen paths".to_string(),
            body: "Please send paths".to_string(),
            item_id: Some(898),
            tier_hint: None,
            artifact_path: None,
            reply_to: None,
            client_id: None,
            delivered_at: None,
            read_at: None,
            acked_at: None,
            created_at: now_iso(),
            attachments: Vec::new(),
            context_refs: Vec::new(),
        };

        let footer = format_peer_reply_auth_footer(&ws, &make_msg("agy", "codex", "request"))
            .expect("sibling peer request must carry pre-authorization footer");
        assert!(footer.contains("[swarm-auth]"), "{footer}");
        assert!(footer.contains("--from codex --to agy --thread thr-test --kind reply"), "{footer}");

        // Must NOT fire for operator, system, self-mail, or quiet status mail.
        assert!(format_peer_reply_auth_footer(&ws, &make_msg("operator", "codex", "chat")).is_none());
        assert!(format_peer_reply_auth_footer(&ws, &make_msg("system", "codex", "alert")).is_none());
        assert!(format_peer_reply_auth_footer(&ws, &make_msg("codex", "codex", "request")).is_none());
        assert!(format_peer_reply_auth_footer(&ws, &make_msg("agy", "codex", "status")).is_none());
    }

    #[test]
    fn test_format_operator_comms_footer() {
        let footer = format_operator_comms_footer("codex");
        assert!(footer.contains("[operator-comms]"), "{footer}");
        assert!(
            footer.contains("peerswarm mail send --from codex --to operator --kind chat"),
            "{footer}"
        );
        assert!(footer.contains("peerswarm ask create --from codex"), "{footer}");
        assert!(footer.contains("request_user_input*"), "{footer}");
        assert!(!footer.contains('\n'), "footer must be single-line: {footer}");
    }

    #[test]
    fn test_send_mail_drain_guard_and_allow_draining() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path();
        std::fs::write(
            repo.join("peerswarm.toml"),
            r#"
[project]
name = "drain-mail-test"
master = "agy"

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
"#,
        )
        .unwrap();
        let ws = Workspace::load_from_root(repo.to_path_buf()).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();
        crate::schedule::set_schedule_state(&ws, &conn, "grok", "draining", Some("paid billing"))
            .unwrap();

        // 1. Peer-initiated request to a draining peer is refused unless --allow-draining.
        let blocked = send_mail(
            &ws,
            &conn,
            SendMailInput {
                from_peer: "agy",
                to_target: "grok",
                kind: "request",
                priority: "normal",
                subject: "Take #999",
                body: "Please implement #999",
                item_id: None,
                tier_hint: None,
                thread_id: None,
                artifact_path: None,
                allow_nudge: false,
            },
        );
        let err = blocked.unwrap_err().to_string();
        assert!(err.contains("is draining (paid billing)"), "{err}");
        assert!(err.contains("--allow-draining"), "{err}");

        // 2. Explicit allow_draining = true succeeds.
        let allowed = send_mail_with_attachments_context_and_drain(
            &ws,
            &conn,
            SendMailInput {
                from_peer: "agy",
                to_target: "grok",
                kind: "request",
                priority: "high",
                subject: "Urgent handoff SHA",
                body: "Need SHA before you stop",
                item_id: None,
                tier_hint: None,
                thread_id: None,
                artifact_path: None,
                allow_nudge: false,
            },
            None,
            None,
            &[],
            &[],
            true,
        )
        .unwrap();
        assert_eq!(allowed.messages.len(), 1);
        assert_eq!(allowed.messages[0].to_peer, "grok");

        // 3. Thread reply and status mail bypass drain guard without allow_draining.
        let reply_ok = send_mail(
            &ws,
            &conn,
            SendMailInput {
                from_peer: "agy",
                to_target: "grok",
                kind: "reply",
                priority: "normal",
                subject: "Re: handoff",
                body: "Got it, thanks",
                item_id: None,
                tier_hint: None,
                thread_id: Some(&allowed.messages[0].thread_id),
                artifact_path: None,
                allow_nudge: false,
            },
        )
        .unwrap();
        assert_eq!(reply_ok.messages.len(), 1);

        // 4. Operator/system mail bypasses drain guard.
        let op_ok = send_mail(
            &ws,
            &conn,
            SendMailInput {
                from_peer: "operator",
                to_target: "grok",
                kind: "request",
                priority: "high",
                subject: "Wind down",
                body: "Please wrap up",
                item_id: None,
                tier_hint: None,
                thread_id: None,
                artifact_path: None,
                allow_nudge: false,
            },
        )
        .unwrap();
        assert_eq!(op_ok.messages.len(), 1);

        // 5. Peer-sent `--to all` skips draining peer with a warning, still delivering to active peers.
        let bcast = send_mail(
            &ws,
            &conn,
            SendMailInput {
                from_peer: "agy",
                to_target: "all",
                kind: "request",
                priority: "normal",
                subject: "Broadcast",
                body: "Heads up",
                item_id: None,
                tier_hint: None,
                thread_id: None,
                artifact_path: None,
                allow_nudge: false,
            },
        )
        .unwrap();
        assert_eq!(bcast.messages.len(), 1);
        assert_eq!(bcast.messages[0].to_peer, "codex");
        assert!(
            bcast.warnings.iter().any(|w| w.contains("skipped draining peer 'grok'")),
            "{:?}",
            bcast.warnings
        );
    }
}
