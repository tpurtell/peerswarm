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
use anyhow::{bail, Result};
use chrono::{DateTime, Duration, SecondsFormat, Utc};
use rusqlite::types::Value;
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};

const WAITS_SECS: [i64; 4] = [600, 1200, 2400, 3600];
/// The wait after the record is found missing or invalid.
const HOLD_SECS: i64 = 3600;
/// The longest wait for the write lock. The screen was already checked, so a long wait could type into a changed one.
const LOCK_WAIT: std::time::Duration = std::time::Duration::from_secs(1);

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

/// Takes the write lock, or returns None if the database stays busy for
/// LOCK_WAIT. The connection's usual wait is put back on every exit.
fn lock_briefly(conn: &Connection) -> Result<Option<Transaction<'_>>> {
    let usual_ms: i64 = conn.query_row("PRAGMA busy_timeout", [], |r| r.get(0))?;
    let locked = conn.busy_timeout(LOCK_WAIT).and_then(|()| Transaction::new_unchecked(conn, TransactionBehavior::Immediate));
    conn.busy_timeout(std::time::Duration::from_millis(usual_ms.max(0) as u64))?;
    match locked {
        Ok(tx) => Ok(Some(tx)),
        Err(e) if e.sqlite_error_code() == Some(rusqlite::ErrorCode::DatabaseBusy) => Ok(None),
        Err(e) => Err(e.into()),
    }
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
    let Some(tx) = lock_briefly(conn)? else {
        return Ok(Some("backlog nudge skipped: the database is busy".to_string()));
    };
    let now = Utc::now(); // after the lock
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

/// Saves any other nudge, so that the next backlog nudge counts from it. Call
/// it just before typing, and type nothing if it fails: after typing, a busy
/// database could lose both this and `peers.last_nudge_at`, and then a backlog
/// nudge could come early. The write lock is taken before the record is read,
/// so a claim cannot land in between and be replaced by an older step, time or
/// hold. The lock is released before this returns. It refuses inside the
/// caller's transaction: that would hold the lock while typing, and a rollback
/// after typing would lose the record. No caller nudges inside one.
pub(crate) fn note_other_nudge(conn: &Connection, peer_id: &str) -> Result<()> {
    if !conn.is_autocommit() {
        bail!("the caller holds a database transaction");
    }
    let Some(tx) = lock_briefly(conn)? else {
        bail!("the database is busy");
    };
    let now = Utc::now();
    let loaded = load(&tx, &get_peer_record(&tx, peer_id)?, now)?;
    #[cfg(test)]
    tests::after_read();
    let record = match loaded {
        Ok(record) => new_record(&tx, peer_id, now, step_now(&tx, peer_id, &record)?, record.hold_until.filter(|t| *t > now))?,
        Err(new) => new,
    };
    save(&tx, peer_id, &record)?;
    tx.commit()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;

    thread_local! {
        static AFTER_READ: RefCell<Option<Box<dyn FnOnce()>>> = const { RefCell::new(None) };
    }

    /// Runs the test's step, if any, between note_other_nudge's read and its save.
    pub(super) fn after_read() {
        if let Some(step) = AFTER_READ.with(|s| s.borrow_mut().take()) {
            step();
        }
    }

    fn saved(conn: &Connection) -> Record {
        serde_json::from_str(&crate::db::get_meta(conn, &key("agy")).unwrap()).unwrap()
    }

    /// When the next backlog nudge is due, if nothing is acknowledged.
    fn due(record: &Record) -> DateTime<Utc> {
        record.at + Duration::seconds(WAITS_SECS[record.step])
    }

    /// A claim is due between this save's read and its write. The order is fixed, and no timing is involved.
    #[test]
    fn another_nudges_save_never_shortens_a_claimed_wait() {
        let tmp = tempfile::TempDir::new().unwrap();
        let open = || {
            let conn = crate::db::open_db(&tmp.path().join("test.db")).unwrap();
            conn.busy_timeout(std::time::Duration::ZERO).unwrap();
            conn
        };
        let (conn, other) = (open(), open());
        let two_hours_ago = Utc::now() - Duration::hours(2);
        conn.execute("INSERT OR REPLACE INTO peers(id, vendor, role, last_nudge_at, nudge_count) VALUES('agy', 'google', 'peer', ?1, 1)",
            params![two_hours_ago.to_rfc3339()]).unwrap();
        let old = Record { at: two_hours_ago, step: 1, through: 0, acked: 0, hold_until: None };
        save(&conn, "agy", &old).unwrap();

        let claim = std::rc::Rc::new(RefCell::new(None));
        let result = claim.clone();
        AFTER_READ.with(|s| *s.borrow_mut() = Some(Box::new(move || {
            let outcome = claim_backlog_nudge(&other, "agy");
            let record = matches!(outcome, Ok(None)).then(|| saved(&other));
            *result.borrow_mut() = Some((outcome.map_err(|e| e.to_string()), record));
        })));
        note_other_nudge(&conn, "agy").unwrap();
        let (outcome, claimed) = claim.borrow_mut().take().expect("the claim was never tried, so this proves nothing");
        let last = saved(&conn);
        if let Some(claimed) = claimed {
            assert!(last.step >= claimed.step && last.at >= claimed.at && due(&last) >= due(&claimed),
                "wrong nudge: a later save shortened a claimed wait, from {claimed:?} to {last:?}");
        }
        assert!(outcome.unwrap().unwrap().contains("busy"), "the claim must not get in between");
        assert_eq!((last.step, last.hold_until), (1, None));
        assert!(last.at > old.at);
        assert!(claim_backlog_nudge(&conn, "agy").unwrap().is_some(), "wrong nudge: one was just saved");

        // The other order: the claim first. This save keeps its longer wait, and a hold.
        save(&conn, "agy", &old).unwrap();
        assert!(claim_backlog_nudge(&conn, "agy").unwrap().is_none());
        let claimed = saved(&conn);
        note_other_nudge(&conn, "agy").unwrap();
        let last = saved(&conn);
        assert_eq!((claimed.step, last.step), (2, 2));
        assert!(last.at >= claimed.at && due(&last) >= due(&claimed));
        let hold = Utc::now() + Duration::seconds(3000);
        save(&conn, "agy", &Record { hold_until: Some(hold), ..last }).unwrap();
        note_other_nudge(&conn, "agy").unwrap();
        assert_eq!(saved(&conn).hold_until, Some(hold));

        // A busy database, or a caller's transaction that does not hold the write lock: it fails and changes nothing.
        let before = crate::db::get_meta(&conn, &key("agy"));
        let busy = open();
        busy.execute_batch("BEGIN IMMEDIATE").unwrap();
        assert!(note_other_nudge(&conn, "agy").unwrap_err().to_string().contains("busy"));
        busy.execute_batch("ROLLBACK").unwrap();
        conn.execute_batch("BEGIN").unwrap();
        assert!(note_other_nudge(&conn, "agy").is_err());
        conn.execute_batch("ROLLBACK").unwrap();
        assert_eq!(crate::db::get_meta(&conn, &key("agy")), before);
        let timeout: i64 = conn.query_row("PRAGMA busy_timeout", [], |r| r.get(0)).unwrap();
        assert_eq!(timeout, 0, "the usual wait is put back");
    }
}
