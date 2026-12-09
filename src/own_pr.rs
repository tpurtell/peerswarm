//! Item #134: a pull request that `land-pr` created and the swarm merged counts as already seen.
//!
//! The proof is local: the landing record in the `merge.status` event must match the PR that the
//! normal read-only poll already cached. Nothing here calls GitHub. Any missing, invalid or
//! different value leaves the PR new. An exact revision is marked at most once, and a read mark is
//! never cleared here. All of it lives in `schema_meta` rows (no schema change).
use crate::config::GithubConfig;
use crate::github_intake::{validate_repo, MAX_BODY_CHARS, MAX_TITLE_CHARS};
use anyhow::{bail, Context, Result};
use chrono::{DateTime, Duration, NaiveDateTime, Utc};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::ffi::OsString;
use std::io::Read;
use std::os::unix::fs::OpenOptionsExt;

const MAX_RECORD_BYTES: usize = 1024;
const MAX_OPEN_SECS: i64 = 60;
const RECHECK_HOURS: i64 = 24;
const MAX_OBSERVATIONS: i64 = 200;
const STATE_KEY: &str = "gh_own_pr_state";
const OBS_PREFIX: &str = "gh_own_pr_obs:";

fn sha256_hex(text: &str) -> String {
    format!("{:x}", Sha256::digest(text.as_bytes()))
}
fn lower_hex(text: &str, len: usize) -> bool {
    text.len() == len && text.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}
fn instant(text: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(text).ok().map(|t| t.with_timezone(&Utc))
}

/// What `land-pr` writes when it creates a PR. Hashes cover the exact title and body it sent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LandingRecord {
    v: u32,
    repo: String,
    pr: i64,
    head_sha: String,
    created_at: String,
    title_sha256: String,
    body_sha256: String,
}

impl LandingRecord {
    fn valid(&self) -> bool {
        const TIME: &str = "%Y-%m-%dT%H:%M:%SZ";
        self.v == 1
            && validate_repo(&self.repo).is_ok()
            && self.pr > 0
            && lower_hex(&self.head_sha, 40)
            && NaiveDateTime::parse_from_str(&self.created_at, TIME)
                .is_ok_and(|t| t.format(TIME).to_string() == self.created_at)
            && lower_hex(&self.title_sha256, 64)
            && lower_hex(&self.body_sha256, 64)
    }

    /// Only the exact compact form is accepted: one object, these fields, once each, in order.
    fn parse(bytes: &[u8]) -> Option<Self> {
        if bytes.len() > MAX_RECORD_BYTES {
            return None;
        }
        let record: Self = serde_json::from_slice(bytes).ok()?;
        (record.valid() && serde_json::to_vec(&record).ok()? == bytes).then_some(record)
    }

    fn from_event(details: &Value) -> Option<Self> {
        let value = details.get("landing_record").filter(|v| v.is_object())?;
        serde_json::from_value::<Self>(value.clone()).ok().filter(Self::valid)
    }
}

/// Reads the optional `merge set-status --landing-record` file. The error is a short fixed reason
/// (no file contents, no path): the caller warns and carries on without a record.
pub fn load_landing_record(
    files: &[OsString],
    config: &GithubConfig,
    status: &str,
    sha: Option<&str>,
    pr: Option<i64>,
) -> std::result::Result<Option<LandingRecord>, &'static str> {
    let file = match files {
        [] => return Ok(None),
        [one] if !one.is_empty() => one,
        _ => return Err("exactly one file is needed"),
    };
    if status != "merged" {
        return Err("the status is not merged");
    }
    // Never follow a link, and never wait on a pipe or device.
    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC)
        .open(file)
        .map_err(|_| "the file cannot be opened")?;
    if !file.metadata().is_ok_and(|m| m.is_file()) {
        return Err("it is not a regular file");
    }
    let mut bytes = Vec::new();
    file.take(MAX_RECORD_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| "the file cannot be read")?;
    if bytes.len() > MAX_RECORD_BYTES {
        return Err("the file is too large");
    }
    let record = LandingRecord::parse(&bytes).ok_or("the record is invalid")?;
    let repo_matches = config
        .repo
        .as_deref()
        .is_some_and(|repo| repo.eq_ignore_ascii_case(&record.repo));
    if !repo_matches || pr != Some(record.pr) || sha != Some(record.head_sha.as_str()) {
        return Err("it does not match the configured repo, --pr and --sha");
    }
    Ok(Some(record))
}

/// The configured repository and at least one account ID are both needed. A login is never enough.
fn configured_repo(config: &GithubConfig) -> Option<&str> {
    config
        .repo
        .as_deref()
        .filter(|repo| !repo.is_empty() && !config.intake_owner_ids.is_empty())
}
pub(crate) fn is_configured_repo(config: &GithubConfig, repo: &str) -> bool {
    configured_repo(config).is_some_and(|own| own.eq_ignore_ascii_case(repo))
}

fn meta(conn: &Connection, key: &str) -> Result<Option<String>> {
    Ok(conn
        .query_row("SELECT value FROM schema_meta WHERE key=?1", [key], |r| r.get(0))
        .optional()?)
}
fn put_meta(conn: &Connection, key: &str, value: &str) -> Result<()> {
    conn.execute(
        "INSERT INTO schema_meta(key,value) VALUES(?1,?2)
         ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        params![key, value],
    )?;
    Ok(())
}
fn drop_meta(conn: &Connection, key: &str) -> Result<()> {
    conn.execute("DELETE FROM schema_meta WHERE key=?1", [key])?;
    Ok(())
}
fn sequence(conn: &Connection, table: &str) -> Result<i64> {
    Ok(conn
        .query_row("SELECT seq FROM sqlite_sequence WHERE name=?1", [table], |r| r.get(0))
        .optional()?
        .unwrap_or(0))
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct State {
    v: u32,
    start_id: i64,
    activity_seq: i64,
    check: String,
}
impl State {
    fn new(start_id: i64, activity_seq: i64) -> Self {
        let check = sha256_hex(&format!("v1:{start_id}:{activity_seq}"));
        Self { v: 1, start_id, activity_seq, check }
    }
    fn parse(text: &str) -> Option<Self> {
        let state: Self = serde_json::from_str(text).ok()?;
        let expected = Self::new(state.start_id, state.activity_seq);
        (state.v == 1 && state.start_id >= 0 && state.check == expected.check).then_some(state)
    }
    fn save(&self, conn: &Connection) -> Result<()> {
        put_meta(conn, STATE_KEY, &serde_json::to_string(self)?)
    }
}

/// Returns the starting ID: no entry up to it can ever be marked. A first run, a lost or damaged
/// row, and an older program's write (the activity sequence moved without us) all start again from
/// the highest ID there has been. SQLite's AUTOINCREMENT value covers every ID ever used, so the
/// starting ID never goes down, and a damaged value is never trusted to raise it.
fn starting_id(conn: &Connection) -> Result<i64> {
    let activity_seq = sequence(conn, "gh_intake_activity")?;
    let saved = meta(conn, STATE_KEY)?.as_deref().and_then(State::parse);
    if let Some(state) = &saved {
        if state.activity_seq == activity_seq {
            return Ok(state.start_id);
        }
    }
    let highest: i64 =
        conn.query_row("SELECT COALESCE(MAX(id),0) FROM gh_intake", [], |r| r.get(0))?;
    let verified = saved.map_or(0, |state| state.start_id);
    let start = sequence(conn, "gh_intake")?.max(highest).max(verified);
    State::new(start, activity_seq).save(conn)?;
    Ok(start)
}

fn observation_keys(conn: &Connection) -> Result<Vec<String>> {
    let mut stmt =
        conn.prepare("SELECT key FROM schema_meta WHERE key GLOB ?1 ORDER BY key")?;
    let keys = stmt
        .query_map([format!("{OBS_PREFIX}*")], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    Ok(keys)
}
fn entry_id(key: &str) -> Option<i64> {
    key.strip_prefix(OBS_PREFIX)?.parse().ok()
}

/// Runs `work` in a savepoint, so a failure in it undoes only its own writes. If SQLite undoes the
/// whole transaction instead, the callers check for that and stop.
fn guarded<T>(tx: &Connection, work: impl FnOnce() -> Result<T>) -> Result<T> {
    tx.execute_batch("SAVEPOINT own_pr")?;
    match work() {
        Ok(value) => {
            tx.execute_batch("RELEASE own_pr")?;
            Ok(value)
        }
        Err(error) => {
            tx.execute_batch("ROLLBACK TO own_pr; RELEASE own_pr")?;
            Err(error)
        }
    }
}

/// The GitHub time rule. Exactly 60 seconds passes. Returns false for any missing or odd order.
fn landing_times(created: &str, merged: &str, closed: &str, updated: &str) -> bool {
    let (Some(created), Some(merged), Some(closed), Some(updated)) =
        (instant(created), instant(merged), instant(closed), instant(updated))
    else {
        return false;
    };
    created <= merged
        && merged <= closed
        && closed == updated
        && closed - created <= Duration::seconds(MAX_OPEN_SECS)
}

/// The cached identity of one entry.
pub(crate) struct CachedEntry {
    id: i64,
    revision: String,
    updated_at: String,
    observed_at: String,
}
type Cached = Option<CachedEntry>;

fn cached(conn: &Connection, repo: &str, remote_id: &str) -> Result<Cached> {
    Ok(conn
        .query_row(
            "SELECT id,revision,updated_at,observed_at FROM gh_intake
             WHERE repo=?1 AND feed='issues' AND remote_id=?2",
            params![repo, remote_id],
            |r| {
                Ok(CachedEntry {
                    id: r.get(0)?,
                    revision: r.get(1)?,
                    updated_at: r.get(2)?,
                    observed_at: r.get(3)?,
                })
            },
        )
        .optional()?)
}

/// `observed_at` is the entry's own `observed_at` from the save that last confirmed this. Every
/// later save of the entry changes that value, even if its revision stays the same. So if this row
/// cannot be updated or deleted, it no longer matches and can never be used.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Observation {
    v: u32,
    revision: String,
    merged_at: String,
    saved_at: String,
    observed_at: String,
}

impl Observation {
    /// Also true for an invalid time, or one too far in the future to be another poll's.
    fn expired(&self, now: DateTime<Utc>) -> bool {
        !instant(&self.saved_at)
            .is_some_and(|saved| (now - saved).abs() <= Duration::hours(RECHECK_HOURS))
    }
}

/// Whether one more observation fits. At the limit, expired ones are removed first.
fn has_room(tx: &Transaction<'_>, poll_time: &str) -> Result<bool> {
    let keys = observation_keys(tx)?;
    if (keys.len() as i64) < MAX_OBSERVATIONS {
        return Ok(true);
    }
    let now = instant(poll_time).context("invalid poll time")?;
    let mut left = keys.len() as i64;
    for key in keys {
        let saved = meta(tx, &key)?.and_then(|text| serde_json::from_str::<Observation>(&text).ok());
        if saved.is_none_or(|observation| observation.expired(now)) {
            drop_meta(tx, &key)?;
            left -= 1;
        }
    }
    Ok(left < MAX_OBSERVATIONS)
}

/// One intake save. `begin` runs before its rows and `finish` after them, in the same transaction.
/// A failure for one entry affects only that entry: see `Observation`. If the starting ID cannot be
/// read or saved, the sequence is left behind, so the next save starts again from the highest ID.
pub(crate) struct Save<'a> {
    config: &'a GithubConfig,
    /// When the poll started: the time that `settle` in the same poll uses.
    poll_time: &'a str,
    start: Option<i64>,
    warnings: Vec<String>,
}

impl<'a> Save<'a> {
    pub(crate) fn begin(
        tx: &Transaction<'_>,
        config: &'a GithubConfig,
        poll_time: &'a str,
    ) -> Self {
        let mut save = Self { config, poll_time, start: None, warnings: Vec::new() };
        if configured_repo(config).is_some() {
            match guarded(tx, || starting_id(tx)) {
                Ok(start) => save.start = Some(start),
                Err(error) => save.warnings.push(format!("own PR check skipped: {error}")),
            }
        }
        save
    }

    fn skipped(&mut self, error: anyhow::Error) {
        self.warnings.push(format!("own PR observation skipped: {error}"));
    }

    /// The entry before its upsert, for a PR-capable row of the configured repository.
    pub(crate) fn before(
        &mut self,
        tx: &Transaction<'_>,
        repo: &str,
        feed: &str,
        remote_id: &str,
    ) -> Option<Cached> {
        if self.start.is_none() || feed != "issues" || !is_configured_repo(self.config, repo) {
            return None;
        }
        match guarded(tx, || cached(tx, repo, remote_id)) {
            Ok(before) => Some(before),
            Err(error) => {
                self.skipped(error);
                None
            }
        }
    }

    /// After the upsert of `row`. `revision` and `updated_at` are the values computed from it.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn after(
        &mut self,
        tx: &Transaction<'_>,
        before: Option<Cached>,
        repo: &str,
        remote_id: &str,
        row: &Value,
        revision: &str,
        updated_at: &str,
    ) {
        let (Some(before), Some(start)) = (before, self.start) else {
            return;
        };
        let (config, poll_time) = (self.config, self.poll_time);
        let result = guarded(tx, || {
            let Some(entry) = cached(tx, repo, remote_id)? else {
                return Ok(());
            };
            if entry.revision != revision || entry.updated_at != updated_at {
                return Ok(()); // a stale response; the newer entry was kept
            }
            let id = entry.id;
            let key = format!("{OBS_PREFIX}{id}");
            let merged_at = observable(config, row);
            match &before {
                Some(old) if old.revision == revision => {
                    // Unchanged: never creates an observation. It confirms one only if nothing was
                    // missed since it was last confirmed, and ends it otherwise.
                    let Some(text) = meta(tx, &key)? else {
                        return Ok(());
                    };
                    return match serde_json::from_str::<Observation>(&text) {
                        Ok(mut saved)
                            if saved.observed_at == old.observed_at
                                && merged_at.as_ref() == Some(&saved.merged_at) =>
                        {
                            saved.observed_at = entry.observed_at;
                            put_meta(tx, &key, &serde_json::to_string(&saved)?)
                        }
                        _ => drop_meta(tx, &key),
                    };
                }
                _ => {}
            }
            drop_meta(tx, &key)?;
            let same_second = before.as_ref().is_some_and(|old| old.updated_at == updated_at);
            let Some(merged_at) = merged_at else {
                return Ok(());
            };
            if same_second || id <= start || !has_room(tx, poll_time)? {
                return Ok(());
            }
            let saved = Observation {
                v: 1,
                revision: revision.to_owned(),
                merged_at,
                saved_at: poll_time.to_owned(),
                observed_at: entry.observed_at,
            };
            put_meta(tx, &key, &serde_json::to_string(&saved)?)
        });
        if let Err(error) = result {
            self.skipped(error);
        }
    }

    pub(crate) fn finish(mut self, tx: &Transaction<'_>) -> Vec<String> {
        if let Some(start) = self.start {
            let result = guarded(tx, || {
                State::new(start, sequence(tx, "gh_intake_activity")?).save(tx)
            });
            if let Err(error) = result {
                self.skipped(error);
            }
        }
        self.warnings
    }
}

/// `merged_at` when GitHub's row is a closed, merged PR from a configured account ID, its full
/// text fits in Inbound, its times pass, and the fields that `land-pr` never sets are untouched.
/// The entry's revision does not cover those fields, so a missing or changed one ends the check.
fn observable(config: &GithubConfig, row: &Value) -> Option<String> {
    // Inbound stores a null body as empty text, but a missing one proves nothing.
    let short = |key: &str, limit: usize| match row.get(key) {
        Some(Value::String(text)) => text.chars().count() <= limit,
        Some(Value::Null) => key == "body",
        _ => false,
    };
    let none = |key: &str| row[key].as_array().is_some_and(|list| list.is_empty());
    let merged_at = row["pull_request"]["merged_at"].as_str()?;
    let ok = row["state"] == "closed"
        && row["user"]["id"]
            .as_i64()
            .is_some_and(|id| config.intake_owner_ids.contains(&id))
        && row["number"].as_i64().is_some_and(|number| number > 0)
        && none("labels")
        && none("assignees")
        && row.get("milestone") == Some(&Value::Null)
        && row["locked"] == false
        && row["draft"] == false
        && short("title", MAX_TITLE_CHARS)
        && short("body", MAX_BODY_CHARS)
        && landing_times(
            row["created_at"].as_str()?,
            merged_at,
            row["closed_at"].as_str()?,
            row["updated_at"].as_str()?,
        );
    ok.then(|| merged_at.to_owned())
}

struct PrEntry {
    repo: String,
    number: Option<i64>,
    feed: String,
    kind: String,
    author_id: Option<i64>,
    title: String,
    body: String,
    state: Option<String>,
    created_at: String,
    updated_at: String,
    revision: String,
    read_revision: Option<String>,
    observed_at: String,
}

fn pr_entry(conn: &Connection, id: i64) -> Result<Option<PrEntry>> {
    Ok(conn
        .query_row(
            "SELECT repo,number,feed,kind,author_id,title,body,state,created_at,updated_at,revision,read_revision,
                    observed_at
             FROM gh_intake WHERE id=?1",
            [id],
            |r| {
                Ok(PrEntry {
                    repo: r.get(0)?,
                    number: r.get(1)?,
                    feed: r.get(2)?,
                    kind: r.get(3)?,
                    author_id: r.get(4)?,
                    title: r.get(5)?,
                    body: r.get(6)?,
                    state: r.get(7)?,
                    created_at: r.get(8)?,
                    updated_at: r.get(9)?,
                    revision: r.get(10)?,
                    read_revision: r.get(11)?,
                    observed_at: r.get(12)?,
                })
            },
        )
        .optional()?)
}

struct MergeEvent {
    id: i64,
    kind: String,
    raw: Option<String>,
    details: Value,
    at: String,
}

const MERGE_KINDS: &str = "kind IN ('merge.enqueue','merge.status')";

/// The events of the merges that match a pending PR, grouped by merge ID. `settle` reads this
/// without the write lock, then checks under the lock that no merge event is newer and that the
/// exact rows it used are the same. If not, the PR waits for the next poll.
struct History {
    /// The pending PR numbers that a merged row matched. Any other PR waits.
    numbers: HashSet<i64>,
    last_id: i64,
    /// The last `merge.status` event that cannot be tied to a merge and a status.
    last_unreadable: i64,
    by_merge: HashMap<i64, Vec<MergeEvent>>,
}

impl History {
    /// One read snapshot. In WAL mode this does not block writers. Returns `None`, without reading
    /// any events, if no pending PR has a merged row. `proven` still checks every row for its
    /// number under the lock, so this only skips work.
    fn read(conn: &mut Connection) -> Result<Option<Self>> {
        let tx = conn.transaction_with_behavior(TransactionBehavior::Deferred)?;
        let matches: Vec<(i64, i64)> = {
            let mut stmt = tx.prepare(
                "SELECT e.number,m.id FROM schema_meta s
                 JOIN gh_intake e ON e.id=CAST(substr(s.key,?2) AS INTEGER)
                 JOIN merges m ON m.gh_pr_number=e.number AND m.status='merged'
                 WHERE s.key GLOB ?1",
            )?;
            let rows = stmt.query_map(
                params![format!("{OBS_PREFIX}*"), OBS_PREFIX.len() as i64 + 1],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            rows.collect::<rusqlite::Result<_>>()?
        };
        if matches.is_empty() {
            return Ok(None);
        }
        let merges: HashSet<i64> = matches.iter().map(|(_, merge_id)| *merge_id).collect();
        let mut history = Self {
            numbers: matches.iter().map(|(number, _)| *number).collect(),
            last_id: tx.query_row("SELECT COALESCE(MAX(id),0) FROM events", [], |r| r.get(0))?,
            last_unreadable: i64::MIN,
            by_merge: HashMap::new(),
        };
        {
            let mut stmt = tx.prepare(&format!(
                "SELECT id,kind,details_json,created_at FROM events WHERE {MERGE_KINDS} ORDER BY id"
            ))?;
            let mut rows = stmt.query([])?;
            while let Some(row) = rows.next()? {
                #[cfg(test)]
                tests::during_scan();
                let raw: Option<String> = row.get(2)?;
                let details = raw
                    .as_deref()
                    .and_then(|text| serde_json::from_str::<Value>(text).ok())
                    .unwrap_or(Value::Null);
                let event =
                    MergeEvent { id: row.get(0)?, kind: row.get(1)?, raw, details, at: row.get(3)? };
                let merge_id = event.details["merge_id"].as_i64();
                if event.kind == "merge.status"
                    && (merge_id.is_none() || !event.details["status"].is_string())
                {
                    history.last_unreadable = event.id;
                }
                if let Some(merge_id) = merge_id.filter(|id| merges.contains(id)) {
                    history.by_merge.entry(merge_id).or_default().push(event);
                }
            }
        }
        tx.commit()?;
        Ok(Some(history))
    }

    /// Under the write lock: no merge event was added after the read. This only looks at newer IDs.
    fn is_latest(&self, conn: &Connection) -> Result<bool> {
        Ok(!conn.query_row(
            &format!("SELECT EXISTS(SELECT 1 FROM events WHERE id>?1 AND {MERGE_KINDS})"),
            [self.last_id],
            |r| r.get::<_, bool>(0),
        )?)
    }

    /// Under the write lock: this merge's event rows still have exactly the values that were read.
    fn same_rows(&self, conn: &Connection, merge_id: i64) -> Result<bool> {
        let mut stmt =
            conn.prepare("SELECT kind,details_json,created_at FROM events WHERE id=?1")?;
        for event in self.by_merge.get(&merge_id).into_iter().flatten() {
            let now: Option<(String, Option<String>, String)> = stmt
                .query_row([event.id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
                .optional()?;
            if !now.is_some_and(|(kind, raw, at)| {
                kind == event.kind && raw == event.raw && at == event.at
            }) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// This merge's only `merged` event, when its history is clear.
    fn merged_event(&self, merge_id: i64, head_sha: &str) -> Option<&MergeEvent> {
        let events = self.by_merge.get(&merge_id)?;
        let queued: Vec<i64> =
            events.iter().filter(|e| e.kind == "merge.enqueue").map(|e| e.id).collect();
        let [queued] = queued[..] else {
            return None;
        };
        if self.last_unreadable > queued {
            return None;
        }
        let ours: Vec<_> = events.iter().filter(|e| e.kind == "merge.status").collect();
        let merged = ours.iter().filter(|e| e.details["status"] == "merged").count();
        let latest = *ours.last()?;
        if merged != 1 || latest.details["status"] != "merged" || latest.id < queued {
            return None;
        }
        if latest.details["head_sha"].as_str() != Some(head_sha) {
            return None;
        }
        Some(latest)
    }
}

/// Runs under the write lock. Only `history` was read before it, and it is checked again here.
fn proven(
    conn: &Connection,
    config: &GithubConfig,
    entry: &PrEntry,
    history: Option<&History>,
) -> Result<bool> {
    let (Some(number), Some(history)) = (entry.number, history) else {
        return Ok(false);
    };
    if !history.numbers.contains(&number) {
        return Ok(false);
    }
    let mut stmt =
        conn.prepare("SELECT id,status,head_sha,updated_at FROM merges WHERE gh_pr_number=?1 LIMIT 2")?;
    let rows = stmt
        .query_map([number], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, Option<String>>(2)?,
                r.get::<_, String>(3)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let [(merge_id, status, Some(head_sha), row_saved_at)] = &rows[..] else {
        return Ok(false);
    };
    if status != "merged" {
        return Ok(false);
    }
    let Some(event) = history.merged_event(*merge_id, head_sha) else {
        return Ok(false);
    };
    if !history.same_rows(conn, *merge_id)? {
        return Ok(false);
    }
    // The event is saved after the row, so a newer write to the row can already be there. This
    // event proves only its own write, and the row must still have that exact time.
    if event.details["row_updated_at"].as_str() != Some(row_saved_at.as_str()) {
        return Ok(false);
    }
    let (Some(record), Some(saved_at), Some(event_at), Some(closed_at)) = (
        LandingRecord::from_event(&event.details),
        instant(row_saved_at),
        instant(&event.at),
        instant(&entry.updated_at),
    ) else {
        return Ok(false);
    };
    // GitHub's last change must not be later than the saved merge itself, not just its event.
    Ok(closed_at <= saved_at
        && saved_at <= event_at
        && record.pr == number
        && is_configured_repo(config, &record.repo)
        && record.head_sha == *head_sha
        && instant(&record.created_at) == instant(&entry.created_at)
        && record.title_sha256 == sha256_hex(&entry.title)
        && record.body_sha256 == sha256_hex(&entry.body))
}

enum Verdict {
    Mark,
    Wait,
    Drop,
}

fn judge(
    conn: &Connection,
    config: &GithubConfig,
    start: i64,
    id: i64,
    observation: &Observation,
    now: DateTime<Utc>,
    history: Option<&History>,
) -> Result<Verdict> {
    if observation.v != 1 || observation.expired(now) {
        return Ok(Verdict::Drop);
    }
    if id <= start {
        return Ok(Verdict::Drop);
    }
    let Some(entry) = pr_entry(conn, id)? else {
        return Ok(Verdict::Drop);
    };
    if entry.revision != observation.revision {
        return Ok(Verdict::Drop);
    }
    if entry.observed_at != observation.observed_at {
        return Ok(Verdict::Drop); // a later save of this entry could not update the observation
    }
    if entry.read_revision.as_deref() == Some(entry.revision.as_str()) {
        return Ok(Verdict::Drop); // already read; nothing to mark
    }
    if !is_configured_repo(config, &entry.repo) {
        return Ok(Verdict::Drop);
    }
    if !entry.author_id.is_some_and(|author| config.intake_owner_ids.contains(&author)) {
        return Ok(Verdict::Drop);
    }
    if entry.feed != "issues" || entry.kind != "pr" || entry.state.as_deref() != Some("closed") {
        return Ok(Verdict::Drop);
    }
    // Exact receipts take precedence, including retired/consumed receipts.
    // Legacy landing evidence cannot re-acknowledge an exact operation.
    if conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM gh_pr_receipts WHERE repo=?1 COLLATE NOCASE AND number=?2)",
        params![entry.repo, entry.number], |r| r.get::<_, bool>(0))? {
        return Ok(Verdict::Drop);
    }
    // `closed_at` equalled `updated_at` when the observation of this revision was saved.
    let closed_at = &entry.updated_at;
    if !landing_times(&entry.created_at, &observation.merged_at, closed_at, &entry.updated_at) {
        return Ok(Verdict::Drop);
    }
    // Another poll that started later can have saved this; leave it for a later check.
    if instant(&observation.saved_at) > Some(now) || !proven(conn, config, &entry, history)? {
        return Ok(Verdict::Wait);
    }
    Ok(Verdict::Mark)
}

/// Rechecks every saved observation, whether or not GitHub returned its PR again. The event history
/// is read before the write lock and checked again under it. Everything else is read under the
/// lock. Each PR has its own savepoint, so a failure for one cannot stop the others. Returns a
/// warning for each failure.
pub(crate) fn settle(
    conn: &mut Connection,
    config: &GithubConfig,
    now: DateTime<Utc>,
) -> Result<Vec<String>> {
    let mut warnings = Vec::new();
    if configured_repo(config).is_none() || observation_keys(conn)?.is_empty() {
        return Ok(warnings);
    }
    let history = History::read(conn)?;
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let start = starting_id(&tx)?;
    let latest = match &history {
        Some(history) => history.is_latest(&tx)?,
        None => false,
    };
    for key in observation_keys(&tx)? {
        let one = || settle_one(&tx, config, start, &key, now, history.as_ref(), latest);
        if let Err(error) = guarded(&tx, one) {
            warnings.push(format!("own PR check failed for one entry: {error}"));
            if tx.is_autocommit() {
                bail!("own PR check was rolled back: {error}");
            }
        }
    }
    tx.commit()?;
    Ok(warnings)
}

/// The proof, the read mark and the end of the observation, all or nothing.
fn settle_one(
    tx: &Connection,
    config: &GithubConfig,
    start: i64,
    key: &str,
    now: DateTime<Utc>,
    history: Option<&History>,
    latest: bool,
) -> Result<()> {
    let text = meta(tx, key)?.context("observation disappeared")?;
    let observation = serde_json::from_str::<Observation>(&text).ok();
    if let (Some(id), Some(observation)) = (entry_id(key), &observation) {
        match judge(tx, config, start, id, observation, now, history)? {
            Verdict::Wait => return Ok(()),
            Verdict::Mark if !latest => return Ok(()),
            Verdict::Mark => {
                let changed = tx.execute(
                    "UPDATE gh_intake SET read_revision=revision WHERE id=?1 AND revision=?2
                     AND (read_revision IS NULL OR read_revision<>revision)",
                    params![id, observation.revision],
                )?;
                if changed != 1 {
                    bail!("own PR entry changed during its check");
                }
            }
            Verdict::Drop => {}
        }
    }
    drop_meta(tx, key)
}

#[cfg(test)]
#[path = "own_pr_tests.rs"]
mod tests;
