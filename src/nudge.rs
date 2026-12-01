//! When to nudge a coordinator that has too much unacknowledged mail (item #144).
//!
//! That mail opens the circuit breaker, which stops every normal nudge. So if
//! it is the only reason, one normal nudge is allowed at least 10 minutes
//! after the last nudge of any kind, then after 20, 40 and 60 minutes (and 60
//! each time after that) while nothing that was waiting gets acknowledged.
//! The breaker itself is never closed or changed here.
//!
//! Each peer has one `schema_meta` row, so the waits continue after a restart
//! or `reset-breaker`. Times come from the system clock. KNOWN LIMIT: if the
//! clock jumps forward, one nudge can come early. The next wait starts from it.

use crate::models::PeerRecord;
use crate::proc_util::is_process_alive;
use crate::tmux::get_peer_record;
use anyhow::Result;
use chrono::{DateTime, Duration, SecondsFormat, Utc};
use rusqlite::types::Value;
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};

const WAITS_SECS: [i64; 4] = [600, 1200, 2400, 3600];
/// The wait after the record is found missing or invalid.
const HOLD_SECS: i64 = 3600;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    /// The last nudge, or when this record replaced a missing or invalid one.
    at: DateTime<Utc>,
    /// Which of WAITS_SECS is next, if nothing that was waiting is acknowledged.
    step: usize,
    /// The newest message at that time, and how many up to it were acknowledged.
    /// New mail is above `through`, so only older mail can raise that count.
    through: i64,
    acked: i64,
    /// No backlog nudge before this, whatever is acknowledged.
    hold_until: Option<DateTime<Utc>>,
}

fn key(peer_id: &str) -> String {
    format!("nudge.backlog.{peer_id}")
}

fn acked_through(conn: &Connection, peer_id: &str, through: i64) -> Result<i64> {
    Ok(conn.query_row(
        "SELECT COUNT(*) FROM messages WHERE to_peer = ?1 AND id <= ?2 AND acked_at IS NOT NULL",
        params![peer_id, through], |r| r.get(0),
    )?)
}

fn new_record(conn: &Connection, peer_id: &str, at: DateTime<Utc>, step: usize, hold_until: Option<DateTime<Utc>>) -> Result<Record> {
    let through = conn.query_row("SELECT COALESCE(MAX(id), 0) FROM messages WHERE to_peer = ?1", params![peer_id], |r| r.get(0))?;
    Ok(Record { at, step, through, acked: acked_through(conn, peer_id, through)?, hold_until })
}

fn save(conn: &Connection, peer_id: &str, record: &Record) -> Result<()> {
    crate::db::set_meta(conn, &key(peer_id), &serde_json::to_string(record)?)
}

/// `peers.last_nudge_at`: None if there is none, Some(None) if it cannot be right.
fn last_nudge(peer: &PeerRecord, now: DateTime<Utc>) -> Option<Option<DateTime<Utc>>> {
    match &peer.last_nudge_at {
        None => (peer.nudge_count != 0).then_some(None),
        Some(t) => Some(DateTime::parse_from_rfc3339(t).ok().map(|t| t.with_timezone(&Utc)).filter(|t| *t <= now)),
    }
}

/// The saved record. If it, or the last nudge's time, is missing or invalid,
/// returns Err with the record to save instead. That one waits 60 minutes, or
/// 10 if this peer clearly never had a nudge: no record, time, count or event.
fn load(conn: &Connection, peer: &PeerRecord, now: DateTime<Utc>) -> Result<std::result::Result<Record, Record>> {
    let id = peer.id.as_str();
    let raw: Option<Value> = conn
        .query_row("SELECT value FROM schema_meta WHERE key = ?1", params![key(id)], |r| r.get(0))
        .optional()?;
    let missing = raw.is_none();
    let record = match raw {
        Some(Value::Text(text)) => serde_json::from_str::<Record>(&text).ok(),
        _ => None,
    };
    let record = record.filter(|r| {
        r.at <= now && r.step < WAITS_SECS.len() && 0 <= r.acked && r.acked <= r.through
            && r.hold_until.is_none_or(|t| t <= now + Duration::seconds(HOLD_SECS))
    });
    let last = last_nudge(peer, now);
    if let Some(record) = record {
        // A bad last nudge time starts one 60-minute wait, not a new one each time it is seen.
        if last != Some(None) || record.hold_until.is_some() {
            return Ok(Ok(record));
        }
    }
    let events: i64 = conn.query_row(
        "SELECT COUNT(*) FROM events WHERE kind = 'peer.nudge' AND actor = ?1", params![id], |r| r.get(0),
    )?;
    let never_nudged = missing && last.is_none() && events == 0;
    Ok(Err(if never_nudged {
        new_record(conn, id, now, 0, None)?
    } else {
        new_record(conn, id, now, WAITS_SECS.len() - 1, Some(now + Duration::seconds(HOLD_SECS)))?
    }))
}

/// The next wait: back to the first once something that was waiting is acknowledged.
fn step_now(conn: &Connection, peer_id: &str, record: &Record) -> Result<usize> {
    Ok(if acked_through(conn, peer_id, record.through)? > record.acked { 0 } else { record.step })
}

/// Claims the one backlog nudge that may be due now. None means it is claimed
/// and saved, so it counts even if this process stops before it types. Some
/// is the reason not to nudge. The write lock is taken before anything is
/// read, so two processes cannot both claim it, and it is always released
/// before this returns, so nothing is typed while it is held.
pub fn claim_backlog_nudge(conn: &Connection, peer_id: &str) -> Result<Option<String>> {
    if !conn.is_autocommit() {
        return Ok(Some("backlog nudge skipped: the caller holds a database transaction".to_string()));
    }
    let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
    let now = Utc::now(); // after the lock, which can take seconds
    let peer = get_peer_record(&tx, peer_id)?;
    if peer.waiter_pid.is_some_and(|pid| is_process_alive(pid, peer.waiter_start_ticks.unwrap_or(0))) {
        return Ok(Some("peer has an active `peerswarm wait` listener (wakes automatically via SQLite)".to_string()));
    }
    let record = match load(&tx, &peer, now)? {
        Ok(record) => record,
        Err(new) => {
            save(&tx, peer_id, &new)?;
            tx.commit()?;
            return Ok(Some("backlog nudge: no valid record of earlier nudges, so a new wait starts now".to_string()));
        }
    };
    let step = step_now(&tx, peer_id, &record)?;
    let from = last_nudge(&peer, now).flatten().map_or(record.at, |t| t.max(record.at));
    let mut due = from + Duration::seconds(WAITS_SECS[step]);
    if let Some(hold) = record.hold_until {
        due = due.max(hold);
    }
    if now < due {
        return Ok(Some(format!("backlog nudge not due yet ({}s left)", (due - now).num_seconds())));
    }
    save(&tx, peer_id, &new_record(&tx, peer_id, now, (step + 1).min(WAITS_SECS.len() - 1), None)?)?;
    tx.execute(
        "UPDATE peers SET last_nudge_at = ?1 WHERE id = ?2",
        params![now.to_rfc3339_opts(SecondsFormat::Secs, true), peer_id],
    )?;
    tx.commit()?;
    Ok(None)
}

/// Records any other nudge, so that the next backlog nudge counts from it. It
/// never shortens a wait. Call it before `peers.last_nudge_at` is updated.
pub(crate) fn note_other_nudge(conn: &Connection, peer_id: &str) -> Result<()> {
    let now = Utc::now();
    let record = match load(conn, &get_peer_record(conn, peer_id)?, now)? {
        Ok(record) => new_record(conn, peer_id, now, step_now(conn, peer_id, &record)?, record.hold_until.filter(|t| *t > now))?,
        Err(new) => new,
    };
    save(conn, peer_id, &record)
}
