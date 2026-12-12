//! GPU telemetry cadence (#676): notice when one host's samples slow down or stop.
//!
//! The external telemetry DB (`telemetry.external_gpu_db`, written by gpu-powerd-webui) is read only. For each host
//! in its `samples` table this counts sample times (one per collector round, whatever the number of GPUs):
//!
//! - **rate**: sample times in the last 30 minutes, as samples per hour.
//! - **baseline**: the median of the host's own hourly counts over the 24 hours before that window (hours with no
//!   sample are left out; at least 3 hours are needed). The collector's own pace moves through the day, so the
//!   baseline is capped at what the other hosts manage right now (the median of their rates, when at least two
//!   others report). A slow collector is then not blamed on every host.
//! - **missing**: no sample for more than 5 minutes.
//! - **degraded**: the rate is under 50% of the baseline. It clears at 70% or more.
//!
//! An episode starts when a host leaves `ok` and ends when it is back. One alert goes out when it starts (and one
//! more if a degraded host then goes missing); one note goes out when it ends. Changes found in the same pass share
//! one message. While an episode is open the host's baseline is the one from when it started, so a long episode
//! cannot become the new normal. The state is one JSON value in `schema_meta`, so a restart sends nothing twice.
//!
//! Known limits: a host that degrades slowly for most of a day lowers its own baseline before it is flagged, unless
//! the other hosts stay faster. If every host slows together, nothing is flagged. A host that leaves the DB's
//! history (24 hours) while missing drops out with no note.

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
/// The checks run at most this often; the dashboard is served the saved result in between.
pub const CHECK_EVERY: Duration = Duration::from_secs(60);
const SERVE_SAVED_FOR: Duration = Duration::from_secs(150);
const STATE_KEY: &str = "telemetry_cadence_state";
const HOUR_MS: i64 = 3_600_000;
const MIN_MS: i64 = 60_000;

/// The subject of the operator's copy starts with this. `push::build_chat_push_payload` titles the alert from it.
pub const OPERATOR_SUBJECT_TAG: &str = "[GPU telemetry — automated]";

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

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct HostState {
    /// `ok`, `degraded` or `missing`.
    pub status: String,
    /// When this episode started (unix ms). 0 while ok.
    #[serde(default)]
    pub since_ms: i64,
    /// The host's own baseline when the episode started.
    #[serde(default)]
    pub baseline: Option<f64>,
    /// A "missing" alert was sent in this episode.
    #[serde(default)]
    pub missing_alerted: bool,
    /// The coordinator this episode's alert went to. The note that it cleared goes to the same one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alerted_peer: Option<String>,
}

pub type State = BTreeMap<String, HostState>;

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

/// Read every host's counts for the 24 hours and 30 minutes before `now_ms`. One indexed range scan.
pub fn read_samples(ext: &Connection, now_ms: i64) -> Result<Vec<HostSamples>> {
    let window_start = now_ms - WINDOW_MINS * MIN_MS;
    let start = window_start - BASELINE_HOURS * HOUR_MS;
    let mut stmt = ext.prepare(
        "SELECT host,
                CASE WHEN ts >= ?1 THEN -1 ELSE (?1 - 1 - ts) / 3600000 END AS bucket,
                COUNT(DISTINCT ts), MAX(ts)
         FROM samples
         WHERE ts >= ?2
         GROUP BY host, bucket
         ORDER BY host, bucket",
    )?;
    let rows = stmt.query_map(params![window_start, start], |r| {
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
        let own = if in_episode && old.and_then(|o| o.baseline).is_some() {
            old.and_then(|o| o.baseline)
        } else if h.hourly.len() >= MIN_BASELINE_HOURS {
            median(&h.hourly.iter().map(|&c| c as f64).collect::<Vec<_>>())
        } else {
            None
        };
        let others: Vec<f64> = samples.iter().filter(|o| o.host != h.host && !is_missing(o)).map(rate).collect();
        let fleet = if others.len() >= 2 { median(&others) } else { None };
        let baseline = match (own, fleet) {
            (Some(o), Some(f)) => Some(o.min(f)),
            (Some(o), None) => Some(o),
            (None, _) => None,
        };
        let ratio = baseline.filter(|b| *b > 0.0).map(|b| rate(h) / b);
        let status = if is_missing(h) {
            "missing"
        } else if in_episode {
            if ratio.map(|r| r >= RECOVERED_AT).unwrap_or(true) { "ok" } else { "degraded" }
        } else if ratio.map(|r| r < DEGRADED_BELOW).unwrap_or(false) {
            "degraded"
        } else {
            "ok"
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
        state.insert(
            h.host.clone(),
            HostState {
                status: status.to_string(),
                since_ms,
                baseline: if status == "ok" { None } else if in_episode { old.and_then(|o| o.baseline) } else { own },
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

fn load_state(conn: &Connection) -> State {
    get_meta(conn, STATE_KEY).and_then(|s| serde_json::from_str(&s).ok()).unwrap_or_default()
}

struct Saved {
    at: Instant,
    checked: Option<Instant>,
    health: Vec<HostHealth>,
}

fn saved() -> &'static Mutex<HashMap<PathBuf, Saved>> {
    static SAVED: OnceLock<Mutex<HashMap<PathBuf, Saved>>> = OnceLock::new();
    SAVED.get_or_init(|| Mutex::new(HashMap::new()))
}

fn save(ws: &Workspace, health: &[HostHealth], checked: bool) {
    let mut map = saved().lock().unwrap_or_else(|e| e.into_inner());
    let now = Instant::now();
    let before = map.get(&ws.db_path).and_then(|s| s.checked);
    map.insert(ws.db_path.clone(), Saved { at: now, checked: if checked { Some(now) } else { before }, health: health.to_vec() });
}

/// The collector's step: check, save the state, and send what changed. At most once a minute; in between it does
/// nothing. Returns what changed.
pub fn evaluate(ws: &Workspace, conn: &Connection) -> Result<Vec<Transition>> {
    let Some(path) = external_db(ws) else { return Ok(Vec::new()) };
    {
        let map = saved().lock().unwrap_or_else(|e| e.into_inner());
        if map.get(&ws.db_path).and_then(|s| s.checked).is_some_and(|t| t.elapsed() < CHECK_EVERY) {
            return Ok(Vec::new());
        }
    }
    evaluate_at(ws, conn, &path, Utc::now().timestamp_millis())
}

/// `evaluate` with no rate limit, for a given DB and time.
pub fn evaluate_at(ws: &Workspace, conn: &Connection, ext_path: &Path, now_ms: i64) -> Result<Vec<Transition>> {
    let samples = read_samples(&open_read_only(ext_path)?, now_ms)?;
    let prev = load_state(conn);
    let (mut state, health, changes) = step(&samples, &prev, now_ms);
    if !changes.is_empty() {
        let steward = notify(ws, conn, &changes, samples.len(), now_ms);
        for t in changes.iter().filter(|t| t.change != Change::Recovered) {
            if let Some(s) = state.get_mut(&t.health.host) {
                s.alerted_peer.get_or_insert_with(|| steward.clone());
            }
        }
    }
    if state != prev {
        set_meta(conn, STATE_KEY, &serde_json::to_string(&state)?)?;
    }
    save(ws, &health, true);
    Ok(changes)
}

/// Each host's result for the dashboard: the saved one while it is fresh, otherwise a new reading that changes no
/// state and sends nothing.
pub fn health(ws: &Workspace, conn: &Connection) -> Vec<HostHealth> {
    let Some(path) = external_db(ws) else { return Vec::new() };
    {
        let map = saved().lock().unwrap_or_else(|e| e.into_inner());
        if let Some(s) = map.get(&ws.db_path).filter(|s| s.at.elapsed() < SERVE_SAVED_FOR) {
            return s.health.clone();
        }
    }
    let now_ms = Utc::now().timestamp_millis();
    let Ok(samples) = open_read_only(&path).and_then(|ext| read_samples(&ext, now_ms)) else { return Vec::new() };
    let (_, health, _) = step(&samples, &load_state(conn), now_ms);
    save(ws, &health, false);
    health
}

fn iso(ms: i64) -> String {
    Utc.timestamp_millis_opt(ms).single().map(|t| t.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)).unwrap_or_default()
}

/// Put `telemetry_status` and `telemetry_cadence` on each host's entry. A host with no entry (nothing from it in the
/// last 3 minutes) gets one when it is missing, so it stays on the page.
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
        } else if h.status == "missing" {
            hosts.push(ExternalHostTelemetry {
                host: name,
                cpu_pct: None,
                ram_available_gib: None,
                ram_total_gib: None,
                disks: Vec::new(),
                updated_ts_ms: h.last_sample_ts_ms,
                telemetry_status: Some(h.status.clone()),
                telemetry_cadence: Some(view),
            });
        }
    }
    hosts.sort_by(|a, b| a.host.cmp(&b.host));
    hosts
}

/// `host_telemetry` as the snapshot and `GET /api/hosts` serve it.
pub fn host_telemetry(ws: &Workspace, conn: &Connection) -> Vec<ExternalHostTelemetry> {
    annotate(ws, crate::usage::read_external_host_telemetry(ws), &health(ws, conn))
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
            "- {label}: degraded. {:.0} samples/h over the last {WINDOW_MINS} min{usual}{}.",
            h.rate_per_hour,
            h.baseline_per_hour.filter(|b| *b > 0.0).map(|b| format!(" ({:.0}%)", h.rate_per_hour / b * 100.0)).unwrap_or_default()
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

/// Send one alert for the hosts that left `ok` (or went from degraded to missing) and one note for the hosts that came
/// back: mail to the duty steward, and a labelled chat message to the operator in that coordinator's thread. Only the
/// alert sends a push. A note goes to the coordinator that got the episode's alert. Returns the duty steward.
fn notify(ws: &Workspace, conn: &Connection, changes: &[Transition], hosts_seen: usize, now_ms: i64) -> String {
    let steward = crate::schedule::select_duty_steward(ws, conn, &[])
        .map(|c| c.peer_id)
        .unwrap_or_else(|_| ws.config.project.master.clone());
    let source = ws.config.telemetry.external_gpu_db.clone().unwrap_or_default();
    let mut groups: BTreeMap<(bool, String), Vec<&Transition>> = BTreeMap::new();
    for t in changes {
        let alert = t.change != Change::Recovered;
        let peer = t.alerted_peer.clone().filter(|p| !alert && ws.config.peers.contains_key(p)).unwrap_or_else(|| steward.clone());
        groups.entry((!alert, peer)).or_default().push(t);
    }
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
        let subj = subject(ws, &group, word);
        let mut body = group.iter().map(|t| line(ws, t, now_ms)).collect::<Vec<_>>().join("\n");
        if alert {
            if hosts_seen > 1 && group.len() == hosts_seen && word == "missing" {
                body.push_str("\n\nNo host has a new sample, so the collector (gpu-powerd-webui) may have stopped.");
            }
            body.push_str(&format!(
                "\n\nSource: {source} (read only). Degraded is under {:.0}% of the usual rate over {WINDOW_MINS} min; missing is no sample for over {MISSING_AFTER_MINS} min. One alert per episode; a note follows when it clears.",
                DEGRADED_BELOW * 100.0
            ));
        }
        append_swarm_log(ws, if alert { "WARN" } else { "INFO" }, "telemetry", &format!("{subj}: {}", body.replace('\n', " ")));
        let send = |from: &str, to: &str, kind: &str, priority: &str, subject: &str, body: &str, push: bool| {
            let sent = mail::send_mail(
                ws,
                conn,
                SendMailInput {
                    from_peer: from,
                    to_target: to,
                    kind,
                    priority,
                    subject,
                    body,
                    item_id: None,
                    tier_hint: None,
                    thread_id: None,
                    artifact_path: None,
                    allow_nudge: push,
                },
            );
            if let Err(err) = sent {
                append_swarm_log(ws, "WARN", "telemetry", &format!("cadence mail to {to} failed: {err}"));
            }
        };
        // The coordinator is woken by the alert; the note that it cleared is quiet status mail.
        if alert {
            send("watchdog", &peer, "alert", "high", &subj, &body, true);
        } else {
            send("watchdog", &peer, "status", "normal", &subj, &body, false);
        }
        let op_subj = format!("{OPERATOR_SUBJECT_TAG} {subj}");
        let op_body = format!(
            "[Automated alert from PeerSwarm's GPU telemetry check, sent through {peer}'s chat thread. {peer} did not write it.]\n\n{body}"
        );
        send(&peer, "operator", "chat", if alert { "high" } else { "normal" }, &op_subj, &op_body, alert);
    }
    steward
}

#[cfg(test)]
#[path = "telemetry_cadence_tests.rs"]
mod tests;
