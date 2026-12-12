//! GPU telemetry cadence (#676): notice when one host's samples slow down or stop.
//!
//! The external telemetry DB (`telemetry.external_gpu_db`, written by gpu-powerd-webui) is read only. For each host
//! in its `samples` table this counts sample times (one per collector round, whatever the number of GPUs). Samples
//! dated after the time of the check are not read, so a wrong clock cannot add to a rate or hide a host that stopped.
//!
//! - **rate**: sample times in the last 30 minutes, as samples per hour.
//! - **baseline**: the median of the host's own hourly counts over the 24 hours before that window (hours with no
//!   sample are left out; at least 3 hours are needed). The collector's own pace moves through the day, so the
//!   baseline is capped at what the other hosts manage right now (the median of their rates, when at least two
//!   others report). A slow collector is then not blamed on every host.
//! - **missing**: no sample for more than 5 minutes.
//! - **degraded**: the rate has been under 50% of the baseline on every pass for 30 minutes. One pass at or over 50%
//!   starts that count again, and so does a break of more than 10 minutes between passes (a stopped server).
//!
//! An episode starts when a host leaves `ok`. From then on the host is judged against the baseline it had at that
//! moment, whatever its own later hours or the other hosts do, so neither a long episode nor a slower fleet can make
//! it look recovered. The episode ends when the host has reported at 70% of that baseline or more (or, with no
//! baseline, has simply reported) on every pass for 10 minutes. Until then a host that reports is `degraded`.
//!
//! One alert goes out when an episode starts (and one more if a degraded host then goes missing); one note goes out
//! when it ends, to the coordinator that got the alert. Changes found in the same pass share one message. Each
//! message is saved with the state before it is sent, each recipient's copy is sent under its own fixed id, and a
//! copy that fails is tried again on every pass for a day. So a failed send is not lost and a retry cannot repeat a
//! copy that arrived. The state is one JSON value in `schema_meta`.
//!
//! Known limits: a host that degrades slowly for most of a day lowers its own baseline before it is flagged, unless
//! the other hosts stay faster. If every host slows together, nothing is flagged. During an episode, if the whole
//! fleet slows to under 70% of the baseline the episode started with, the host stays degraded until the fleet speeds
//! up. A host whose clock is more than 5 minutes behind looks missing. A host that leaves the DB's history
//! (24 hours) while missing drops out with no note.

use crate::config::Workspace;
use crate::db::{append_swarm_log, get_meta, set_meta};
use crate::mail::{self, SendMailInput};
use crate::usage::ExternalHostTelemetry;
use anyhow::Result;
use chrono::{TimeZone, Utc};
use rusqlite::{params, Connection, OpenFlags};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

pub const WINDOW_MINS: i64 = 30;
pub const BASELINE_HOURS: i64 = 24;
pub const MIN_BASELINE_HOURS: usize = 3;
pub const MISSING_AFTER_MINS: i64 = 5;
pub const DEGRADED_BELOW: f64 = 0.5;
pub const RECOVERED_AT: f64 = 0.7;
/// A host is degraded once it has been under `DEGRADED_BELOW` for this long, and ok again once it has been at
/// `RECOVERED_AT` or over for `RECOVER_HOLD_MINS`.
pub const DEGRADE_HOLD_MINS: i64 = 30;
pub const RECOVER_HOLD_MINS: i64 = 10;
/// Two passes further apart than this are not one continuous run.
pub const MAX_PASS_GAP_MINS: i64 = 10;
/// A message that could not be sent is tried again for this long.
pub const RETRY_HOURS: i64 = 24;
/// The checks run at most this often; the dashboard is served the saved result in between.
pub const CHECK_EVERY: Duration = Duration::from_secs(60);
const SERVE_SAVED_FOR: Duration = Duration::from_secs(150);
const STATE_KEY: &str = "telemetry_cadence_state";
const HOUR_MS: i64 = 3_600_000;
const MIN_MS: i64 = 60_000;

/// The subject of the operator's copy starts with this. `push::build_chat_push_payload` titles the alert from it.
pub const OPERATOR_SUBJECT_TAG: &str = "[GPU telemetry — automated]";

/// A check that sends automated host messages through the outbox below: this one, and the host health probe (#677).
#[derive(Debug, PartialEq, Eq)]
pub struct AlertSource {
    /// The operator's copy's subject starts with this.
    pub tag: &'static str,
    /// The push title for the operator's copy.
    pub push_title: &'static str,
    /// Named in the operator's copy: "[Automated alert from PeerSwarm's {check}, ...]".
    pub check: &'static str,
    /// Each copy's fixed mail id starts with this.
    pub id_prefix: &'static str,
    /// The swarm log area.
    pub log_area: &'static str,
}

pub const CADENCE: AlertSource = AlertSource {
    tag: OPERATOR_SUBJECT_TAG,
    push_title: "GPU telemetry (automated)",
    check: "GPU telemetry check",
    id_prefix: "telemetry-cadence",
    log_area: "telemetry",
};

/// Every source, for the mail preview and the push title.
pub const SOURCES: [&AlertSource; 2] = [&CADENCE, &crate::host_health::SOURCE];

/// The source whose operator subject tag starts `subject`, if any.
pub fn source_of(subject: &str) -> Option<&'static AlertSource> {
    SOURCES.into_iter().find(|s| subject.starts_with(s.tag))
}

/// What the telemetry DB holds for one host, by the name the DB uses.
#[derive(Debug, Clone, PartialEq)]
pub struct HostSamples {
    pub host: String,
    pub last_ts_ms: i64,
    /// Sample times in the last `WINDOW_MINS`.
    pub recent: u32,
    /// Sample times in each earlier hour that had any, newest first.
    pub hourly: Vec<u32>,
}

/// One host's saved state. Like every part of the saved value it is written whole and read whole: a missing or
/// unknown field makes the whole value unreadable (see `Saved`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostState {
    /// `ok`, `degraded` or `missing`.
    pub status: String,
    /// When this episode started (unix ms). 0 while ok.
    pub since_ms: i64,
    /// The baseline the host was judged against when the episode started. It is used until the episode ends.
    #[serde(deserialize_with = "present")]
    pub baseline: Option<f64>,
    /// Since when every pass has found the host on the other side of its limit: under `DEGRADED_BELOW` while ok, at
    /// `RECOVERED_AT` or over during an episode (unix ms). 0 when the last pass did not.
    pub turning_since_ms: i64,
    /// The last pass that found it so. 0 when the last pass did not.
    pub turning_seen_ms: i64,
    /// A "missing" alert was sent in this episode.
    pub missing_alerted: bool,
    /// The coordinator this episode's alert went to. The note that it cleared goes to the same one.
    #[serde(deserialize_with = "present")]
    pub alerted_peer: Option<String>,
}

/// An optional value whose key must still be there (`null` for none). Without this, serde reads a missing key as none.
fn present<'de, T: Deserialize<'de>, D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Option<T>, D::Error> {
    Option::<T>::deserialize(d)
}

pub type State = BTreeMap<String, HostState>;

/// One message that is owed: the coordinator's mail and the operator's copy, each sent once.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Owed {
    /// Fixed for this message. Each copy's mail id is made from it, so sending a copy again adds nothing.
    pub key: String,
    pub peer: String,
    pub alert: bool,
    pub subject: String,
    pub body: String,
    pub created_ms: i64,
    pub peer_sent: bool,
    pub operator_sent: bool,
}

/// Everything kept between passes, as one `schema_meta` value: `{"version": 1, "hosts": {..}, "outbox": [..]}`.
/// Only this exact form is read: every field of it, of each host and of each owed message must be there, and no
/// other. A value that is not this form (damaged, incomplete, or from another version) is not converted or read in
/// part: the check logs it once and starts from nothing, which costs at most one new 30 minute wait and one repeated
/// alert. This state has never been deployed in any other form, so there is nothing to convert.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Saved {
    pub version: u32,
    pub hosts: State,
    pub outbox: Vec<Owed>,
}

pub const SAVED_VERSION: u32 = 1;

impl Default for Saved {
    fn default() -> Self {
        Saved { version: SAVED_VERSION, hosts: State::new(), outbox: Vec::new() }
    }
}

/// One copy of a message, as it is handed to the mail system.
#[derive(Debug, Clone, PartialEq)]
pub struct Outgoing {
    pub from: String,
    pub to: String,
    pub kind: &'static str,
    pub priority: &'static str,
    pub subject: String,
    pub body: String,
    pub push: bool,
    pub client_id: String,
}

/// One host's result, by the name the DB uses.
#[derive(Debug, Clone, PartialEq)]
pub struct HostHealth {
    pub host: String,
    pub status: String,
    pub rate_per_hour: f64,
    pub baseline_per_hour: Option<f64>,
    pub last_sample_ts_ms: i64,
    pub since_ms: Option<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Change {
    Degraded,
    Missing,
    Recovered,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Transition {
    pub change: Change,
    pub health: HostHealth,
    /// For `Recovered`: when the episode started, and the worst state it reached.
    pub episode_since_ms: i64,
    pub was: String,
    /// For `Recovered`: the coordinator the episode's alert went to.
    pub alerted_peer: Option<String>,
}

/// The `telemetry_cadence` object on a `host_telemetry` entry.
#[derive(Debug, Clone, Serialize)]
pub struct CadenceView {
    pub rate_per_hour: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub baseline_per_hour: Option<f64>,
    pub window_mins: i64,
    pub last_sample_ts_ms: i64,
    /// When the host left `ok` (RFC 3339). Absent while ok.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub since: Option<String>,
}

fn median(v: &[f64]) -> Option<f64> {
    if v.is_empty() {
        return None;
    }
    let mut s = v.to_vec();
    s.sort_by(|a, b| a.total_cmp(b));
    let n = s.len();
    Some(if n % 2 == 1 { s[n / 2] } else { (s[n / 2 - 1] + s[n / 2]) / 2.0 })
}

/// Read every host's counts for the 24 hours and 30 minutes up to `now_ms`. One indexed range scan. The window is the
/// 30 minutes from `now_ms - 30 min` up to but not including `now_ms`, so two passes 30 minutes apart count no sample
/// twice. A sample dated at or after `now_ms` is not read: it would add to the rate and, as the newest sample, hide a
/// host that has stopped.
pub fn read_samples(ext: &Connection, now_ms: i64) -> Result<Vec<HostSamples>> {
    let window_start = now_ms - WINDOW_MINS * MIN_MS;
    let start = window_start - BASELINE_HOURS * HOUR_MS;
    let mut stmt = ext.prepare(
        "SELECT host,
                CASE WHEN ts >= ?1 THEN -1 ELSE (?1 - 1 - ts) / 3600000 END AS bucket,
                COUNT(DISTINCT ts), MAX(ts)
         FROM samples
         WHERE ts >= ?2 AND ts < ?3
         GROUP BY host, bucket
         ORDER BY host, bucket",
    )?;
    let rows = stmt.query_map(params![window_start, start, now_ms], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?, r.get::<_, i64>(2)?, r.get::<_, i64>(3)?))
    })?;
    let mut out: Vec<HostSamples> = Vec::new();
    for row in rows {
        let (host, bucket, count, max_ts) = row?;
        if out.last().map(|h| h.host != host).unwrap_or(true) {
            out.push(HostSamples { host, last_ts_ms: max_ts, recent: 0, hourly: Vec::new() });
        }
        let h = out.last_mut().expect("just pushed");
        h.last_ts_ms = h.last_ts_ms.max(max_ts);
        if bucket < 0 {
            h.recent = count as u32;
        } else {
            h.hourly.push(count as u32);
        }
    }
    Ok(out)
}

/// One pass of the check. Pure: `prev` and the counts in, the new state, each host's result and what changed out.
pub fn step(samples: &[HostSamples], prev: &State, now_ms: i64) -> (State, Vec<HostHealth>, Vec<Transition>) {
    let rate = |h: &HostSamples| h.recent as f64 * 60.0 / WINDOW_MINS as f64;
    let is_missing = |h: &HostSamples| now_ms - h.last_ts_ms > MISSING_AFTER_MINS * MIN_MS;
    let mut state = State::new();
    let mut healths = Vec::new();
    let mut changes = Vec::new();
    for h in samples {
        let old = prev.get(&h.host);
        let old_status = old.map(|o| o.status.as_str()).unwrap_or("ok");
        let in_episode = old_status != "ok";
        // During an episode: the baseline it started with. Otherwise: the host's own, capped by the other hosts' rate.
        let baseline = if in_episode {
            old.and_then(|o| o.baseline)
        } else {
            let own = (h.hourly.len() >= MIN_BASELINE_HOURS).then(|| median(&h.hourly.iter().map(|&c| c as f64).collect::<Vec<_>>())).flatten();
            let others: Vec<f64> = samples.iter().filter(|o| o.host != h.host && !is_missing(o)).map(rate).collect();
            let fleet = if others.len() >= 2 { median(&others) } else { None };
            match (own, fleet) {
                (Some(o), Some(f)) => Some(o.min(f)),
                (own, _) => own,
            }
        };
        let ratio = baseline.filter(|b| *b > 0.0).map(|b| rate(h) / b);
        let missing = is_missing(h);
        // Is the host on the other side of its limit on this pass, and for how long has every pass found it so?
        let turning = !missing && if in_episode { ratio.map(|r| r >= RECOVERED_AT).unwrap_or(true) } else { ratio.map(|r| r < DEGRADED_BELOW).unwrap_or(false) };
        let turning_since_ms = if !turning {
            0
        } else {
            old.filter(|o| o.turning_since_ms > 0 && o.turning_since_ms <= o.turning_seen_ms && now_ms >= o.turning_seen_ms && now_ms - o.turning_seen_ms <= MAX_PASS_GAP_MINS * MIN_MS)
                .map(|o| o.turning_since_ms)
                .unwrap_or(now_ms)
        };
        let hold = if in_episode { RECOVER_HOLD_MINS } else { DEGRADE_HOLD_MINS } * MIN_MS;
        let turned = turning && now_ms - turning_since_ms >= hold;
        let status = match (missing, in_episode, turned) {
            (true, _, _) => "missing",
            (false, true, true) | (false, false, false) => "ok",
            (false, true, false) | (false, false, true) => "degraded",
        };
        let since_ms = match (in_episode, status) {
            (_, "ok") => 0,
            (true, _) => old.map(|o| o.since_ms).unwrap_or(now_ms),
            (false, _) => now_ms,
        };
        let health = HostHealth {
            host: h.host.clone(),
            status: status.to_string(),
            rate_per_hour: rate(h),
            baseline_per_hour: baseline,
            last_sample_ts_ms: h.last_ts_ms,
            since_ms: (status != "ok").then_some(since_ms),
        };
        let already_missing = in_episode && old.map(|o| o.missing_alerted).unwrap_or(false);
        let change = match (old_status, status) {
            ("ok", "degraded") => Some(Change::Degraded),
            ("ok", "missing") => Some(Change::Missing),
            ("degraded", "missing") if !already_missing => Some(Change::Missing),
            (o, "ok") if o != "ok" => Some(Change::Recovered),
            _ => None,
        };
        if let Some(change) = change {
            let was = if already_missing || old_status == "missing" { "missing" } else { old_status };
            changes.push(Transition {
                change,
                health: health.clone(),
                episode_since_ms: old.map(|o| o.since_ms).filter(|_| in_episode).unwrap_or(now_ms),
                was: was.to_string(),
                alerted_peer: old.and_then(|o| o.alerted_peer.clone()).filter(|_| in_episode),
            });
        }
        // The count starts again whenever the host changes sides (ok to an episode, or back).
        let same_side = in_episode == (status != "ok");
        state.insert(
            h.host.clone(),
            HostState {
                status: status.to_string(),
                since_ms,
                baseline: if status == "ok" { None } else { baseline },
                turning_since_ms: if same_side { turning_since_ms } else { 0 },
                turning_seen_ms: if same_side && turning { now_ms } else { 0 },
                missing_alerted: status != "ok" && (already_missing || status == "missing"),
                alerted_peer: old.and_then(|o| o.alerted_peer.clone()).filter(|_| in_episode && status != "ok"),
            },
        );
        healths.push(health);
    }
    (state, healths, changes)
}

fn external_db(ws: &Workspace) -> Option<PathBuf> {
    if !ws.config.telemetry.cadence_alert {
        return None;
    }
    let raw = ws.config.telemetry.external_gpu_db.as_deref()?;
    let path = crate::usage::expand_tilde(raw);
    path.is_file().then_some(path)
}

fn open_read_only(path: &Path) -> Result<Connection> {
    let ext = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX)?;
    ext.busy_timeout(Duration::from_secs(2))?;
    Ok(ext)
}

/// The saved value, or nothing kept if there is none. `Err` with the reason when a value is there but is not this
/// version's form.
pub fn parse_saved(raw: &str) -> std::result::Result<Saved, String> {
    let saved: Saved = serde_json::from_str(raw).map_err(|e| e.to_string())?;
    if saved.version != SAVED_VERSION {
        return Err(format!("version {} is not {SAVED_VERSION}", saved.version));
    }
    Ok(saved)
}

fn load_saved(conn: &Connection) -> std::result::Result<Saved, String> {
    get_meta(conn, STATE_KEY).map(|s| parse_saved(&s)).unwrap_or_else(|| Ok(Saved::default()))
}

struct Cached {
    at: Instant,
    checked: Option<Instant>,
    health: Vec<HostHealth>,
}

fn cache() -> &'static Mutex<HashMap<PathBuf, Cached>> {
    static CACHE: OnceLock<Mutex<HashMap<PathBuf, Cached>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

fn save(ws: &Workspace, health: &[HostHealth], checked: bool) {
    let mut map = cache().lock().unwrap_or_else(|e| e.into_inner());
    let now = Instant::now();
    let before = map.get(&ws.db_path).and_then(|s| s.checked);
    map.insert(ws.db_path.clone(), Cached { at: now, checked: if checked { Some(now) } else { before }, health: health.to_vec() });
}

/// The collector's step: check, save the state, and send what changed. At most once a minute; in between it does
/// nothing. Returns what changed.
pub fn evaluate(ws: &Workspace, conn: &Connection) -> Result<Vec<Transition>> {
    let Some(path) = external_db(ws) else { return Ok(Vec::new()) };
    {
        let map = cache().lock().unwrap_or_else(|e| e.into_inner());
        if map.get(&ws.db_path).and_then(|s| s.checked).is_some_and(|t| t.elapsed() < CHECK_EVERY) {
            return Ok(Vec::new());
        }
    }
    evaluate_at(ws, conn, &path, Utc::now().timestamp_millis())
}

/// `evaluate` with no rate limit, for a given DB and time.
pub fn evaluate_at(ws: &Workspace, conn: &Connection, ext_path: &Path, now_ms: i64) -> Result<Vec<Transition>> {
    evaluate_with(ws, conn, ext_path, now_ms, &mut |c| send_copy(ws, conn, c))
}

/// `evaluate_at` with the mail system given by the caller.
pub fn evaluate_with(ws: &Workspace, conn: &Connection, ext_path: &Path, now_ms: i64, send: &mut dyn FnMut(&Outgoing) -> Result<()>) -> Result<Vec<Transition>> {
    let samples = read_samples(&open_read_only(ext_path)?, now_ms)?;
    // A saved value that cannot be read is said once, here, and replaced below by what this pass finds.
    let (prev, unreadable) = match load_saved(conn) {
        Ok(saved) => (saved, false),
        Err(why) => {
            append_swarm_log(ws, "WARN", "telemetry", &format!("saved cadence state could not be read ({why}); starting from nothing"));
            (Saved::default(), true)
        }
    };
    let (hosts, health, changes) = step(&samples, &prev.hosts, now_ms);
    let mut next = Saved { version: SAVED_VERSION, hosts, outbox: prev.outbox.clone() };
    if !changes.is_empty() {
        for (owed, about) in messages(ws, conn, &changes, samples.len(), now_ms) {
            // Only the hosts this alert is about are marked with the coordinator it goes to.
            if owed.alert {
                for host in &about {
                    if let Some(s) = next.hosts.get_mut(host) {
                        s.alerted_peer = Some(owed.peer.clone());
                    }
                }
            }
            append_swarm_log(ws, if owed.alert { "WARN" } else { "INFO" }, "telemetry", &format!("{}: {}", owed.subject, owed.body.replace('\n', " ")));
            next.outbox.push(owed);
        }
    }
    expire_outbox(ws, &CADENCE, &mut next.outbox, now_ms);
    // The new state and what is owed are saved before anything is sent. If this fails, nothing was sent and the next
    // pass finds the same changes again.
    if next != prev || unreadable {
        set_meta(conn, STATE_KEY, &serde_json::to_string(&next)?)?;
    }
    save(ws, &health, true);
    if deliver_outbox(ws, &CADENCE, &mut next.outbox, send) {
        if let Err(err) = serde_json::to_string(&next).map_err(anyhow::Error::from).and_then(|s| set_meta(conn, STATE_KEY, &s)) {
            append_swarm_log(ws, "WARN", "telemetry", &format!("cadence state not saved after sending: {err}"));
        }
    }
    Ok(changes)
}

/// The two copies of one owed message. Their ids are fixed, and the mail system keeps one row per id and recipient.
pub fn copies(o: &Owed) -> [Outgoing; 2] {
    copies_from(&CADENCE, o)
}

/// `copies` for any source.
pub fn copies_from(src: &AlertSource, o: &Owed) -> [Outgoing; 2] {
    let Owed { peer, alert, subject, body, key, .. } = o;
    let AlertSource { tag, check, id_prefix, .. } = src;
    [
        // The coordinator is woken by the alert; the note that it cleared is quiet status mail.
        Outgoing {
            from: "watchdog".into(),
            to: peer.clone(),
            kind: if *alert { "alert" } else { "status" },
            priority: if *alert { "high" } else { "normal" },
            subject: subject.clone(),
            body: body.clone(),
            push: *alert,
            client_id: format!("{id_prefix}-{key}-peer"),
        },
        Outgoing {
            from: peer.clone(),
            to: "operator".into(),
            kind: "chat",
            priority: if *alert { "high" } else { "normal" },
            subject: format!("{tag} {subject}"),
            body: format!("[Automated alert from PeerSwarm's {check}, sent through {peer}'s chat thread. {peer} did not write it.]\n\n{body}"),
            push: *alert,
            client_id: format!("{id_prefix}-{key}-operator"),
        },
    ]
}

pub(crate) fn send_copy(ws: &Workspace, conn: &Connection, c: &Outgoing) -> Result<()> {
    mail::send_mail_ext(
        ws,
        conn,
        SendMailInput {
            from_peer: &c.from,
            to_target: &c.to,
            kind: c.kind,
            priority: c.priority,
            subject: &c.subject,
            body: &c.body,
            item_id: None,
            tier_hint: None,
            thread_id: None,
            artifact_path: None,
            allow_nudge: c.push,
        },
        None,
        Some(&c.client_id),
    )
    .map(|_| ())
}

/// Send every copy that is still owed and mark which arrived. A copy that fails stays owed for the next pass. Returns
/// whether the outbox changed, so the caller saves it. If that save fails, the next pass sends the copy again under the
/// same id, which adds nothing.
pub(crate) fn deliver_outbox(ws: &Workspace, src: &AlertSource, outbox: &mut Vec<Owed>, send: &mut dyn FnMut(&Outgoing) -> Result<()>) -> bool {
    let before = outbox.clone();
    for o in outbox.iter_mut() {
        let [to_peer, to_operator] = copies_from(src, o);
        for (copy, sent) in [(to_peer, &mut o.peer_sent), (to_operator, &mut o.operator_sent)] {
            if *sent {
                continue;
            }
            match send(&copy) {
                Ok(()) => *sent = true,
                Err(err) => append_swarm_log(ws, "WARN", src.log_area, &format!("{} mail to {} failed, will retry: {err}", src.check, copy.to)),
            }
        }
    }
    outbox.retain(|o| !(o.peer_sent && o.operator_sent));
    *outbox != before
}

/// Drop owed messages older than `RETRY_HOURS`, with a log line for each.
pub(crate) fn expire_outbox(ws: &Workspace, src: &AlertSource, outbox: &mut Vec<Owed>, now_ms: i64) {
    outbox.retain(|o| {
        let keep = now_ms - o.created_ms <= RETRY_HOURS * HOUR_MS;
        if !keep {
            append_swarm_log(ws, "WARN", src.log_area, &format!("gave up sending '{}' after {RETRY_HOURS} h", o.subject));
        }
        keep
    });
}

/// The duty steward, or master when none can be picked. A new episode's alert goes to it.
pub(crate) fn duty_steward(ws: &Workspace, conn: &Connection) -> String {
    crate::schedule::select_duty_steward(ws, conn, &[]).map(|c| c.peer_id).unwrap_or_else(|_| ws.config.project.master.clone())
}

/// Each host's result for the dashboard: the saved one while it is fresh, otherwise a new reading that changes no
/// state and sends nothing.
pub fn health(ws: &Workspace, conn: &Connection) -> Vec<HostHealth> {
    let Some(path) = external_db(ws) else { return Vec::new() };
    {
        let map = cache().lock().unwrap_or_else(|e| e.into_inner());
        if let Some(s) = map.get(&ws.db_path).filter(|s| s.at.elapsed() < SERVE_SAVED_FOR) {
            return s.health.clone();
        }
    }
    let now_ms = Utc::now().timestamp_millis();
    let Ok(samples) = open_read_only(&path).and_then(|ext| read_samples(&ext, now_ms)) else { return Vec::new() };
    let (_, health, _) = step(&samples, &load_saved(conn).unwrap_or_default().hosts, now_ms);
    save(ws, &health, false);
    health
}

fn iso(ms: i64) -> String {
    Utc.timestamp_millis_opt(ms).single().map(|t| t.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)).unwrap_or_default()
}

/// Put `telemetry_status` and `telemetry_cadence` on each host's entry. A host with no entry (no CPU, memory or disk
/// row in the last 3 minutes: a host that has stopped, or one that only sends GPU samples) gets one with no numbers,
/// so its status is never dropped.
pub fn annotate(ws: &Workspace, mut hosts: Vec<ExternalHostTelemetry>, health: &[HostHealth]) -> Vec<ExternalHostTelemetry> {
    for h in health {
        let name = crate::usage::alias_host(ws, &h.host);
        let view = CadenceView {
            rate_per_hour: (h.rate_per_hour * 10.0).round() / 10.0,
            baseline_per_hour: h.baseline_per_hour.map(|b| (b * 10.0).round() / 10.0),
            window_mins: WINDOW_MINS,
            last_sample_ts_ms: h.last_sample_ts_ms,
            since: h.since_ms.map(iso),
        };
        if let Some(entry) = hosts.iter_mut().find(|e| e.host == name) {
            entry.telemetry_status = Some(h.status.clone());
            entry.telemetry_cadence = Some(view);
        } else {
            hosts.push(ExternalHostTelemetry {
                host: name,
                cpu_pct: None,
                ram_available_gib: None,
                ram_total_gib: None,
                disks: Vec::new(),
                updated_ts_ms: h.last_sample_ts_ms,
                telemetry_status: Some(h.status.clone()),
                telemetry_cadence: Some(view),
                host_health_status: None,
                host_health: None,
            });
        }
    }
    hosts.sort_by(|a, b| a.host.cmp(&b.host));
    hosts
}

/// `host_telemetry` as the snapshot and `GET /api/hosts` serve it, with the host health probe's fields (#677).
pub fn host_telemetry(ws: &Workspace, conn: &Connection) -> Vec<ExternalHostTelemetry> {
    crate::host_health::annotate(ws, conn, annotate(ws, crate::usage::read_external_host_telemetry(ws), &health(ws, conn)))
}

fn span(ms: i64) -> String {
    let mins = (ms / MIN_MS).max(0);
    if mins >= 60 { format!("{} h {} min", mins / 60, mins % 60) } else { format!("{mins} min") }
}

fn host_label(ws: &Workspace, raw: &str) -> String {
    let name = crate::usage::alias_host(ws, raw);
    if name == raw { name } else { format!("{name} ({raw} in the telemetry DB)") }
}

fn line(ws: &Workspace, t: &Transition, now_ms: i64) -> String {
    let h = &t.health;
    let label = host_label(ws, &h.host);
    let usual = h.baseline_per_hour.map(|b| format!(", against a usual {b:.0}/h")).unwrap_or_default();
    match t.change {
        Change::Degraded => format!(
            "- {label}: degraded. {:.0} samples/h over the last {WINDOW_MINS} min{usual}{}, and under {:.0}% of it for {DEGRADE_HOLD_MINS} min.",
            h.rate_per_hour,
            h.baseline_per_hour.filter(|b| *b > 0.0).map(|b| format!(" ({:.0}%)", h.rate_per_hour / b * 100.0)).unwrap_or_default(),
            DEGRADED_BELOW * 100.0
        ),
        Change::Missing => format!(
            "- {label}: missing. No GPU sample for {} (last at {}).{}",
            span(now_ms - h.last_sample_ts_ms),
            iso(h.last_sample_ts_ms),
            if t.was == "degraded" { " It was degraded before that." } else { "" }
        ),
        Change::Recovered => format!(
            "- {label}: recovered. {:.0} samples/h over the last {WINDOW_MINS} min{usual}, after {} {}.",
            h.rate_per_hour,
            span(now_ms - t.episode_since_ms),
            t.was
        ),
    }
}

fn subject(ws: &Workspace, changes: &[&Transition], word: &str) -> String {
    let names: Vec<String> = changes.iter().map(|t| crate::usage::alias_host(ws, &t.health.host)).collect();
    if names.len() <= 3 { format!("GPU telemetry {word}: {}", names.join(", ")) } else { format!("GPU telemetry {word}: {} hosts", names.len()) }
}

/// The messages for one pass: one alert for the hosts that left `ok`, to the duty steward, and one message per
/// coordinator for the hosts already in an episode (degraded to missing, or back to ok), to the coordinator that got
/// that episode's alert. Each message comes with the hosts (by the DB's names) it is about.
fn messages(ws: &Workspace, conn: &Connection, changes: &[Transition], hosts_seen: usize, now_ms: i64) -> Vec<(Owed, Vec<String>)> {
    let steward = duty_steward(ws, conn);
    let source = ws.config.telemetry.external_gpu_db.clone().unwrap_or_default();
    let mut groups: BTreeMap<(bool, String), Vec<&Transition>> = BTreeMap::new();
    for t in changes {
        let alert = t.change != Change::Recovered;
        // Everything about one episode goes to the coordinator that got its first alert, while that coordinator exists.
        let peer = t.alerted_peer.clone().filter(|p| ws.config.peers.contains_key(p)).unwrap_or_else(|| steward.clone());
        groups.entry((!alert, peer)).or_default().push(t);
    }
    let mut out = Vec::new();
    for ((cleared, peer), group) in groups {
        let alert = !cleared;
        let word = if !alert {
            "recovered"
        } else if group.iter().all(|t| t.change == Change::Missing) {
            "missing"
        } else if group.iter().all(|t| t.change == Change::Degraded) {
            "degraded"
        } else {
            "degraded or missing"
        };
        let mut body = group.iter().map(|t| line(ws, t, now_ms)).collect::<Vec<_>>().join("\n");
        if alert {
            if hosts_seen > 1 && group.len() == hosts_seen && word == "missing" {
                body.push_str("\n\nNo host has a new sample, so the collector (gpu-powerd-webui) may have stopped.");
            }
            body.push_str(&format!(
                "\n\nSource: {source} (read only). Degraded is under {:.0}% of the usual rate for {DEGRADE_HOLD_MINS} min; missing is no sample for over {MISSING_AFTER_MINS} min. One alert per episode; a note follows when it clears.",
                DEGRADED_BELOW * 100.0
            ));
        }
        let owed = Owed {
            key: format!("{now_ms}-{}-{peer}", if alert { "alert" } else { "clear" }),
            subject: subject(ws, &group, word),
            peer,
            alert,
            body,
            created_ms: now_ms,
            peer_sent: false,
            operator_sent: false,
        };
        out.push((owed, group.iter().map(|t| t.health.host.clone()).collect()));
    }
    out
}

#[cfg(test)]
#[path = "telemetry_cadence_tests.rs"]
mod tests;
