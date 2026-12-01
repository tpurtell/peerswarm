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

/// Runs `work` in a savepoint, so a failure here can never lose the normal intake save.
fn guarded<T>(tx: &Transaction<'_>, work: impl FnOnce() -> Result<T>) -> Result<T> {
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

/// The cached identity of one entry: (id, revision, updated_at).
type Cached = Option<(i64, String, String)>;

fn cached(conn: &Connection, repo: &str, remote_id: &str) -> Result<Cached> {
    Ok(conn
        .query_row(
            "SELECT id,revision,updated_at FROM gh_intake WHERE repo=?1 AND feed='issues' AND remote_id=?2",
            params![repo, remote_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?)
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Observation {
    v: u32,
    revision: String,
    merged_at: String,
    saved_at: String,
}

impl Observation {
    /// Also true for an invalid time, or one too far in the future to be another poll's.
    fn expired(&self, now: DateTime<Utc>) -> bool {
        !instant(&self.saved_at)
            .is_some_and(|saved| (now - saved).abs() <= Duration::hours(RECHECK_HOURS))
    }
}

/// Whether one more observation fits. At the limit, expired ones are removed first.
fn has_room(tx: &Transaction<'_>, observed: &str) -> Result<bool> {
    let keys = observation_keys(tx)?;
    if (keys.len() as i64) < MAX_OBSERVATIONS {
        return Ok(true);
    }
    let now = instant(observed).context("invalid poll time")?;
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
/// If any step fails, `finish` leaves the sequence behind, so the next save starts again from the
/// highest ID.
pub(crate) struct Save<'a> {
    config: &'a GithubConfig,
    start: Option<i64>,
    warnings: Vec<String>,
}

impl<'a> Save<'a> {
    pub(crate) fn begin(tx: &Transaction<'_>, config: &'a GithubConfig) -> Self {
        let mut save = Self { config, start: None, warnings: Vec::new() };
        if configured_repo(config).is_some() {
            match guarded(tx, || starting_id(tx)) {
                Ok(start) => save.start = Some(start),
                Err(error) => save.warnings.push(format!("own PR check skipped: {error}")),
            }
        }
        save
    }

    fn failed(&mut self, error: anyhow::Error) {
        self.start = None;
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
                self.failed(error);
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
        observed: &str,
    ) {
        let (Some(before), Some(start)) = (before, self.start) else {
            return;
        };
        let config = self.config;
        let result = guarded(tx, || {
            let Some((id, now_revision, now_updated)) = cached(tx, repo, remote_id)? else {
                return Ok(());
            };
            if now_revision != revision || now_updated != updated_at {
                return Ok(()); // a stale response; the newer entry was kept
            }
            let key = format!("{OBS_PREFIX}{id}");
            let merged_at = observable(config, row);
            match &before {
                Some((_, old_revision, _)) if old_revision == revision => {
                    // Unchanged: never creates an observation, but can end one.
                    if let Some(text) = meta(tx, &key)? {
                        let saved = serde_json::from_str::<Observation>(&text).ok();
                        if merged_at.is_none() || saved.map(|o| o.merged_at) != merged_at {
                            drop_meta(tx, &key)?;
                        }
                    }
                    return Ok(());
                }
                _ => {}
            }
            drop_meta(tx, &key)?;
            let same_second = before.as_ref().is_some_and(|(_, _, old)| old == updated_at);
            let Some(merged_at) = merged_at else {
                return Ok(());
            };
            if same_second || id <= start || !has_room(tx, observed)? {
                return Ok(());
            }
            let saved = Observation {
                v: 1,
                revision: revision.to_owned(),
                merged_at,
                saved_at: observed.to_owned(),
            };
            put_meta(tx, &key, &serde_json::to_string(&saved)?)
        });
        if let Err(error) = result {
            self.failed(error);
        }
    }

    pub(crate) fn finish(mut self, tx: &Transaction<'_>) -> Vec<String> {
        if let Some(start) = self.start {
            let result = guarded(tx, || {
                State::new(start, sequence(tx, "gh_intake_activity")?).save(tx)
            });
            if let Err(error) = result {
                self.failed(error);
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
}

fn pr_entry(conn: &Connection, id: i64) -> Result<Option<PrEntry>> {
    Ok(conn
        .query_row(
            "SELECT repo,number,feed,kind,author_id,title,body,state,created_at,updated_at,revision,read_revision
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
                })
            },
        )
        .optional()?)
}

/// One merge event: its ID, kind, details, merge ID and time.
type MergeEvent = (i64, String, Value, Option<i64>, String);

fn merge_history(conn: &Connection) -> Result<Vec<MergeEvent>> {
    let mut stmt = conn.prepare(
        "SELECT id,kind,details_json,created_at FROM events
         WHERE kind IN ('merge.enqueue','merge.status') ORDER BY id",
    )?;
    let events = stmt
        .query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, Option<String>>(2)?,
                r.get::<_, String>(3)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(events
        .into_iter()
        .map(|(id, kind, details, at)| {
            let details = details.and_then(|text| serde_json::from_str::<Value>(&text).ok());
            let merge = details.as_ref().and_then(|d| d["merge_id"].as_i64());
            (id, kind, details.unwrap_or(Value::Null), merge, at)
        })
        .collect())
}

/// The record and time of this merge's only `merged` event, when the event history is clear.
fn merged_event(
    parsed: &[MergeEvent],
    merge_id: i64,
    head_sha: &str,
) -> Option<(LandingRecord, DateTime<Utc>)> {
    let queued: Vec<i64> = parsed
        .iter()
        .filter(|(_, kind, _, merge, _)| kind == "merge.enqueue" && *merge == Some(merge_id))
        .map(|(id, ..)| *id)
        .collect();
    let [queued] = queued[..] else {
        return None;
    };
    let unreadable = parsed.iter().any(|(id, kind, details, merge, _)| {
        kind == "merge.status" && *id > queued && (merge.is_none() || !details["status"].is_string())
    });
    if unreadable {
        return None;
    }
    let ours: Vec<_> = parsed
        .iter()
        .filter(|(_, kind, _, merge, _)| kind == "merge.status" && *merge == Some(merge_id))
        .collect();
    let merged = ours.iter().filter(|(_, _, details, ..)| details["status"] == "merged").count();
    let Some((id, _, details, _, at)) = ours.last() else {
        return None;
    };
    if merged != 1 || details["status"] != "merged" || *id < queued {
        return None;
    }
    if details["head_sha"].as_str() != Some(head_sha) {
        return None;
    }
    LandingRecord::from_event(details).zip(instant(at))
}

/// `history` is read at most once for each `settle`, inside its transaction.
fn proven(
    conn: &Connection,
    config: &GithubConfig,
    entry: &PrEntry,
    history: &mut Option<Vec<MergeEvent>>,
) -> Result<bool> {
    let Some(number) = entry.number else {
        return Ok(false);
    };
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
    if history.is_none() {
        *history = Some(merge_history(conn)?);
    }
    let events = history.as_deref().unwrap_or_default();
    let Some((record, event_at)) = merged_event(events, *merge_id, head_sha) else {
        return Ok(false);
    };
    // The event is saved after the row. A row saved later than the event can be a new landing
    // whose own event is still missing, so the older event proves nothing.
    if !instant(row_saved_at).is_some_and(|saved| saved <= event_at) {
        return Ok(false);
    }
    Ok(record.pr == number
        && is_configured_repo(config, &record.repo)
        && record.head_sha == *head_sha
        && instant(&record.created_at) == instant(&entry.created_at)
        && record.title_sha256 == sha256_hex(&entry.title)
        && record.body_sha256 == sha256_hex(&entry.body)
        && instant(&entry.updated_at).is_some_and(|closed| closed <= event_at))
}

#[derive(Debug, PartialEq, Eq)]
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
    history: &mut Option<Vec<MergeEvent>>,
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

/// Rechecks every saved observation, whether or not GitHub returned its PR again. The proof, the
/// exact revision and the read mark are handled in one transaction. Returns how many were marked.
pub(crate) fn settle(
    conn: &mut Connection,
    config: &GithubConfig,
    now: DateTime<Utc>,
) -> Result<usize> {
    if configured_repo(config).is_none() {
        return Ok(0);
    }
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let start = starting_id(&tx)?;
    let mut marked = 0;
    let mut history = None;
    for key in observation_keys(&tx)? {
        let text = meta(&tx, &key)?.context("observation disappeared")?;
        let observation = serde_json::from_str::<Observation>(&text).ok();
        let verdict = match (entry_id(&key), &observation) {
            (Some(id), Some(observation)) => {
                judge(&tx, config, start, id, observation, now, &mut history)?
            }
            _ => Verdict::Drop,
        };
        if verdict == Verdict::Wait {
            continue;
        }
        if let (Verdict::Mark, Some(id), Some(observation)) = (verdict, entry_id(&key), &observation)
        {
            let changed = tx.execute(
                "UPDATE gh_intake SET read_revision=revision WHERE id=?1 AND revision=?2
                 AND (read_revision IS NULL OR read_revision<>revision)",
                params![id, observation.revision],
            )?;
            if changed != 1 {
                bail!("own PR entry changed during its check");
            }
            marked += 1;
        }
        drop_meta(&tx, &key)?;
    }
    tx.commit()?;
    Ok(marked)
}

#[cfg(test)]
#[path = "own_pr_tests.rs"]
mod tests;
