//! Rotate a coordinator's session from its `session_rotation_due` notice (#734).
//!
//! The rotation itself is `peerswarm restart --peer X --fresh`, by the same function
//! (`tmux::restart_peers`). This only decides when it may start, runs it on its own thread, and writes
//! down how it went. The state is `details.rotation` on the notice, so every device reads one copy and
//! a wait for an idle coordinator outlives the server. Each step is a compare-and-set on that row: a
//! cancel, a second press and the collector can't both win.

use crate::config::Workspace;
use crate::db;
use crate::models::now_iso;
use crate::proc_util::{is_process_alive, process_tree, read_proc_stat};
use crate::tmux;
use crate::usage::{self, OperatorNoticeRecord};
use anyhow::Result;
use chrono::{DateTime, Duration as ChronoDuration, SecondsFormat, Utc};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

pub const CAPABILITY: &str = "session.rotation";
pub const TRANSITION: &str = "session_rotation_due";
/// How long a wait for an idle coordinator lasts.
const IDLE_WAIT_HOURS: i64 = 12;
/// It must look idle for this long, so a rotation doesn't land between two turns.
const IDLE_FOR_SECS: i64 = 30;
/// Two looks further apart than this say nothing about the time between them.
const IDLE_GAP: Duration = Duration::from_secs(20);
/// `restart_peers` has a limit on every step it waits for, far below this. A rotation still unfinished
/// after it lost its result.
const NO_RESULT_MINS: i64 = 45;
const REASON: &str = "session rotation";

pub type Reply = (u16, Value);

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub struct Rotation {
    pub rotation_id: String,
    pub mode: String,
    pub state: String,
    pub message: String,
    pub requested_at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub step: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub idle_since: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub warning: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<Failure>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub handoff_path: Option<String>,
    /// The server process that runs it. If that one is gone, the result is too.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub owner: Option<(i64, i64)>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct Failure {
    pub code: String,
    pub message: String,
    pub peer_running: bool,
}

/// A rotation that was just claimed: the caller must run it.
#[derive(Debug, Clone)]
pub struct Job {
    pub notice_id: i64,
    pub peer: String,
    pub rotation: Rotation,
    cli: Cli,
}

/// The peer's CLI when the rotation was checked. Only that process may be stopped. If there was none, as
/// after a crash, nothing may be stopped. Not being able to tell is neither, and nothing starts then.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Cli {
    Running { pid: i64, start_ticks: i64 },
    NotRunning,
}

fn err(status: u16, code: &str, message: &str) -> Reply {
    (status, json!({ "error": message, "code": code }))
}

fn unknown_state(e: impl std::fmt::Display) -> Reply {
    err(503, "state_unknown", &format!("The rotation records could not be read or saved, so nothing was started: {e}"))
}

fn at(t: DateTime<Utc>) -> String {
    t.to_rfc3339_opts(SecondsFormat::Secs, true)
}

fn time(s: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(s).ok().map(|t| t.with_timezone(&Utc))
}

fn me() -> (i64, i64) {
    let pid = std::process::id() as i64;
    (pid, read_proc_stat(pid).map_or(0, |s| s.start_ticks))
}

#[cfg(test)]
static TEST_HOMES: std::sync::Mutex<Vec<(PathBuf, PathBuf)>> = std::sync::Mutex::new(Vec::new());

fn home(_ws: &Workspace) -> PathBuf {
    #[cfg(test)]
    if let Some((_, home)) = TEST_HOMES.lock().unwrap().iter().find(|(root, _)| *root == _ws.repo_root) {
        return home.clone();
    }
    std::env::var("HOME").map(PathBuf::from).unwrap_or_else(|_| PathBuf::from("/root"))
}

// ---------- the record on the notice ----------

fn notice(conn: &Connection, id: i64) -> Result<Option<OperatorNoticeRecord>> {
    Ok(usage::operator_notice(conn, id)?.filter(|n| n.transition == TRANSITION))
}

fn rotation_of(n: &OperatorNoticeRecord) -> Option<Rotation> {
    n.details.get("rotation").and_then(|r| serde_json::from_value(r.clone()).ok())
}

/// The rotations that are waiting or running, for one peer or for all.
fn active(conn: &Connection, peer: Option<&str>) -> Result<Vec<(OperatorNoticeRecord, Rotation)>> {
    let ids: Vec<i64> = conn
        .prepare(
            "SELECT id FROM operator_notices WHERE transition = ?1 AND (?2 IS NULL OR peer_id = ?2)
               AND json_extract(details_json, '$.rotation.state') IN ('waiting', 'rotating') ORDER BY id",
        )?
        .query_map(params![TRANSITION, peer], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    let mut out = Vec::new();
    for id in ids {
        if let Some(n) = notice(conn, id)? {
            if let Some(r) = rotation_of(&n) {
                out.push((n, r));
            }
        }
    }
    Ok(out)
}

/// Saves `next` only if this rotation is still in state `from`. A finished one marks its notice read.
fn save(conn: &Connection, notice_id: i64, from: &str, next: &Rotation) -> Result<bool> {
    Ok(conn.execute(
        "UPDATE operator_notices SET details_json = json_set(details_json, '$.rotation', json(?1)),
                read_at = CASE WHEN ?2 = 'done' THEN COALESCE(read_at, ?3) ELSE read_at END
         WHERE id = ?4 AND json_extract(details_json, '$.rotation.rotation_id') = ?5
           AND json_extract(details_json, '$.rotation.state') = ?6",
        params![serde_json::to_string(next)?, next.state, now_iso(), notice_id, next.rotation_id, from],
    )? == 1)
}

fn record(ws: &Workspace, conn: &Connection, who: &str, what: &str, notice_id: i64, peer: &str, r: &Rotation) {
    let summary = format!("{peer} session rotation {what} (notice #{notice_id}): {}", r.message);
    let details = json!({ "notice_id": notice_id, "peer_id": peer, "rotation": r });
    let _ = db::log_event(conn, &format!("session.rotation.{what}"), who, &summary, Some(&details));
    db::append_swarm_log(ws, if r.state == "failed" { "ERROR" } else { "INFO" }, "session-rotation", &summary);
}

// ---------- may it start ----------

#[derive(Debug, PartialEq)]
enum Session {
    Same,
    Rotated,
    Unknown,
}

/// Is the peer's session still the one this notice is about? A new session's file appears only with
/// its first message. Until then the old file is still the newest one. So a file that isn't the
/// recorded session, and was last written before the running CLI started, is the old session too.
fn session(ws: &Workspace, conn: &Connection, n: &OperatorNoticeRecord) -> Session {
    let key = n.details["session_key"].as_str().unwrap_or("");
    let Some(now) = usage::inspect_active_coordinator_session_in(&home(ws), ws, conn, &n.peer_id, Utc::now()) else {
        return Session::Unknown;
    };
    if now.session_key != key {
        return Session::Rotated;
    }
    let recorded: Option<String> = conn
        .query_row("SELECT session_id FROM peers WHERE id = ?1", [&n.peer_id], |r| r.get(0))
        .optional()
        .ok()
        .flatten()
        .flatten();
    if recorded.is_some_and(|id| !id.trim().is_empty() && key.contains(id.trim())) {
        return Session::Same;
    }
    let written = std::fs::metadata(&now.path).and_then(|m| m.modified()).ok();
    let quiet = written.and_then(|t| SystemTime::now().duration_since(t).ok()).unwrap_or_default();
    match pane_pid(ws, &n.peer_id).and_then(process_age) {
        Some(age) if age < quiet => Session::Rotated,
        _ => Session::Same,
    }
}

fn pane_pid(ws: &Workspace, peer: &str) -> Option<i64> {
    tmux::live_pane_for_workspace(ws, &ws.tmux_target_for(peer)).map(|(pane, _)| pane.pid)
}

fn cli(ws: &Workspace, peer: &str) -> Result<Cli> {
    match tmux::resolve_exact_pane_for_workspace(ws, &ws.tmux_target_for(peer))? {
        tmux::ExactPaneLookup::Found(pane) => cli_of((!pane.dead).then_some(pane.pid)),
        tmux::ExactPaneLookup::NotFound => Ok(Cli::NotRunning),
        tmux::ExactPaneLookup::Ambiguous(why) => anyhow::bail!(why),
    }
}

fn cli_of(pid: Option<i64>) -> Result<Cli> {
    let Some(pid) = pid else { return Ok(Cli::NotRunning) };
    let stat = read_proc_stat(pid).ok_or_else(|| anyhow::anyhow!("its process {pid} could not be read"))?;
    Ok(Cli::Running { pid, start_ticks: stat.start_ticks })
}

fn process_age(pid: i64) -> Option<Duration> {
    let uptime: f64 = std::fs::read_to_string("/proc/uptime").ok()?.split_whitespace().next()?.parse().ok()?;
    // SAFETY: no arguments that could be invalid, and no memory is touched.
    let hz = unsafe { libc::sysconf(libc::_SC_CLK_TCK) }.max(1) as f64;
    Duration::try_from_secs_f64(uptime - read_proc_stat(pid)?.start_ticks as f64 / hz).ok()
}

/// What the CLI is, or why a rotation can't start. `now` adds what the idle mode would wait for.
fn check(ws: &Workspace, conn: &Connection, n: &OperatorNoticeRecord, now: bool) -> std::result::Result<Cli, Reply> {
    if !ws.config.peers.contains_key(&n.peer_id) {
        return Err(err(404, "not_found", &format!("{} is not configured any more.", n.peer_id)));
    }
    // Read before the rest, so a CLI that is replaced meanwhile is not the one that passed.
    let cli = cli(ws, &n.peer_id).map_err(|e| err(503, "state_unknown", &format!("Whether {} is running could not be read, so nothing was started: {e:#}", n.peer_id)))?;
    blocked(ws, conn, n, cli, now).map_or(Ok(cli), Err)
}

fn blocked(ws: &Workspace, conn: &Connection, n: &OperatorNoticeRecord, cli: Cli, now: bool) -> Option<Reply> {
    let peer = &n.peer_id;
    let cfg = ws.config.peers.get(peer)?;
    if rotation_of(n).is_some_and(|r| r.state == "done") {
        return Some(already_rotated(peer));
    }
    if cfg.session_id.is_some() {
        return Some(err(409, "session_pinned", &format!("{peer} has a fixed session_id in peerswarm.toml, so it can't start a new session.")));
    }
    match session(ws, conn, n) {
        Session::Same => {}
        Session::Rotated => return Some(already_rotated(peer)),
        Session::Unknown => return Some(err(409, "session_unknown", &format!("{peer}'s active session could not be found, so nothing was started."))),
    }
    let desired = conn.query_row("SELECT desired_state FROM peers WHERE id = ?1", [peer], |r| r.get::<_, Option<String>>(0)).optional().map(Option::flatten);
    match desired {
        Err(e) => return Some(unknown_state(e)),
        Ok(d) if d.as_deref() == Some("stopped") => {
            return Some(err(409, "peer_stopped", &format!("{peer} was stopped on purpose. Start it first.")));
        }
        Ok(_) => {}
    }
    // The restart stops everything under the CLI's process.
    let server = std::process::id() as i64;
    if matches!(cli, Cli::Running { pid, .. } if process_tree(pid).iter().any(|p| p.pid == server)) {
        return Some(err(409, "server_in_peer", &format!("The PeerSwarm server runs inside {peer}'s terminal, so rotating {peer} would stop it. Start the server on its own first.")));
    }
    if now {
        match crate::terminal::operator_has_control(conn, peer) {
            Ok(false) => {}
            Ok(true) => return Some(err(409, "terminal_in_use", &format!("Someone has control of {peer}'s terminal. End that control first."))),
            Err(e) => return Some(unknown_state(e)),
        }
    }
    None
}

fn already_rotated(peer: &str) -> Reply {
    err(409, "already_rotated", &format!("Already rotated: {peer} has a newer session than the one this notice is about."))
}

struct Look {
    status: String,
    busy: bool,
    /// A rotation would interrupt nothing: no turn and no subagents, or no CLI at all.
    idle: bool,
    subagents: i64,
}

fn look(ws: &Workspace, conn: &Connection, peer: &str) -> Result<Look> {
    let stopped = cli(ws, peer)? == Cli::NotRunning;
    let health = tmux::probe_peer_health(ws, conn, peer)?;
    // Only what it shows now, as an account switch reads it. Older output can look like work.
    let screen = match tmux::pane_ready_for_keys_for_workspace(ws, &health.tmux_target) {
        Some(pane) => tmux::screen_if_ready_for_keys(&pane)?,
        None => None,
    };
    let subagents: i64 = conn.query_row("SELECT COUNT(*) FROM subagents WHERE peer_id = ?1 AND status = 'running'", [peer], |r| r.get(0))?;
    let screen = screen.unwrap_or_default();
    // Its own `peerswarm wait` is a background command too, and then the rest of the screen has to be idle.
    let idle = stopped || subagents == 0
        && health.pane_alive
        && (tmux::no_work_to_interrupt_proven(conn, peer, &health.cli, &screen)?
            || health.waiter_alive && tmux::usage_read_screen(&health.cli, &screen).is_some());
    Ok(Look { busy: !idle && matches!(health.status.as_str(), "busy" | "asking"), status: health.status, idle, subagents })
}

// ---------- the endpoints ----------

/// `GET /api/operator/session-rotation?notice=<id>`: what a rotation would interrupt. It changes nothing.
pub fn preview(ws: &Workspace, conn: &Connection, id: Option<&str>) -> Reply {
    let Some(id) = id.and_then(|s| s.parse::<i64>().ok()) else {
        return err(400, "bad_request", "notice must be a notice's number");
    };
    let n = match notice(conn, id) {
        Ok(Some(n)) => n,
        Ok(None) => return no_notice(),
        Err(e) => return unknown_state(e),
    };
    let stop = match check(ws, conn, &n, true) {
        Err(reply @ (404 | 503, _)) => return reply,
        other => other.err(),
    };
    let read = || -> Result<Value> {
        let l = look(ws, conn, &n.peer_id)?;
        let jobs = |status: &str| conn.query_row("SELECT COUNT(*) FROM jobs WHERE peer_id = ?1 AND status = ?2", [n.peer_id.as_str(), status], |r| r.get::<_, i64>(0));
        Ok(json!({
            "notice_id": n.id,
            "peer": n.peer_id,
            "can_rotate": stop.is_none(),
            "blocked": stop.as_ref().map(|(_, b)| json!({ "code": b["code"], "message": b["error"] })),
            "status": l.status,
            "busy": l.busy,
            "idle": l.idle,
            "operator_control": crate::terminal::operator_has_control(conn, &n.peer_id)?,
            "subagents": l.subagents,
            "jobs": { "running": jobs("running")?, "queued": jobs("queued")? },
            "session": { "size_mb": n.details["size_mb"], "age_days": n.details["age_days"] },
            "command": n.details["command"],
            "idle_wait_hours": IDLE_WAIT_HOURS,
            "rotation": shown(rotation_of(&n).as_ref()),
            "checked_at": now_iso(),
        }))
    };
    read().map_or_else(unknown_state, |v| (200, v))
}

fn no_notice() -> Reply {
    err(404, "not_found", "There is no such session rotation notice.")
}

/// The rotation as a reply shows it.
fn shown(r: Option<&Rotation>) -> Value {
    r.map_or(Value::Null, |r| {
        let mut v = json!(r);
        v.as_object_mut().unwrap().remove("owner");
        v
    })
}

fn started(n: &OperatorNoticeRecord, r: &Rotation, received: bool, running: bool) -> Reply {
    (200, json!({ "notice_id": n.id, "peer": n.peer_id, "rotation": shown(Some(r)), "already_received": received, "already_running": running }))
}

/// `POST /api/operator/session-rotation/start`. `run` gets the rotation this call claimed, if any.
pub fn start(ws: &Workspace, conn: &Connection, body: &Value, who: &str, run: &mut dyn FnMut(Job)) -> Reply {
    let Some(id) = body["notice_id"].as_i64() else {
        return err(400, "bad_request", "notice_id must be a notice's number");
    };
    let mode = match body["mode"].as_str() {
        Some(m @ ("now" | "idle")) => m,
        _ => return err(400, "bad_request", "mode must be now or idle"),
    };
    let rid = body["request_id"].as_str().unwrap_or("");
    if !(8..=40).contains(&rid.len()) || !rid.chars().all(|c| c.is_ascii_alphanumeric()) {
        return err(400, "bad_request", "request_id must be 8 to 40 letters and digits");
    }
    // The answer that needs no look at the peer: this press again, or one that is already under way.
    let known = |conn: &Connection, n: &OperatorNoticeRecord| -> Result<Option<Reply>> {
        if let Some(r) = rotation_of(n).filter(|r| r.rotation_id == rid) {
            return Ok(Some(started(n, &r, true, matches!(r.state.as_str(), "waiting" | "rotating"))));
        }
        Ok(active(conn, Some(&n.peer_id))?.first().map(|(n, r)| started(n, r, false, true)))
    };
    let n = match notice(conn, id) {
        Ok(Some(n)) => n,
        Ok(None) => return no_notice(),
        Err(e) => return unknown_state(e),
    };
    match known(conn, &n) {
        Ok(Some(reply)) => return reply,
        Ok(None) => {}
        Err(e) => return unknown_state(e),
    }
    let cli = match check(ws, conn, &n, mode == "now") {
        Ok(cli) => cli,
        Err(reply) => return reply,
    };
    let now = Utc::now();
    let mut r = Rotation { rotation_id: rid.into(), mode: mode.into(), requested_at: at(now), ..Default::default() };
    if mode == "now" {
        begin(&mut r, &n.peer_id, cli, now);
    } else {
        r.state = "waiting".into();
        r.expires_at = Some(at(now + ChronoDuration::hours(IDLE_WAIT_HOURS)));
        r.message = format!("Waiting until {} is idle.", name(&n.peer_id));
    }
    // Looked at again under the write lock, so of two presses at once only one is saved.
    let claim = || -> Result<Option<Reply>> {
        let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
        let Some(fresh) = notice(&tx, id)? else { return Ok(Some(no_notice())) };
        if let Some(reply) = known(&tx, &fresh)? {
            return Ok(Some(reply));
        }
        tx.execute(
            "UPDATE operator_notices SET details_json = json_set(details_json, '$.rotation', json(?1)) WHERE id = ?2",
            params![serde_json::to_string(&r)?, id],
        )?;
        tx.commit()?;
        Ok(None)
    };
    match claim() {
        Ok(Some(reply)) => return reply,
        Ok(None) => {}
        Err(e) => return unknown_state(e),
    }
    record(ws, conn, who, if mode == "now" { "started" } else { "waiting" }, id, &n.peer_id, &r);
    if mode == "now" {
        run(Job { notice_id: id, peer: n.peer_id.clone(), rotation: r.clone(), cli });
    }
    started(&n, &r, false, false)
}

/// `POST /api/operator/session-rotation/cancel`: only while it waits.
pub fn cancel(ws: &Workspace, conn: &Connection, body: &Value, who: &str) -> Reply {
    let (Some(id), Some(rid)) = (body["notice_id"].as_i64(), body["rotation_id"].as_str()) else {
        return err(400, "bad_request", "notice_id and rotation_id are required");
    };
    let n = match notice(conn, id) {
        Ok(Some(n)) => n,
        Ok(None) => return no_notice(),
        Err(e) => return unknown_state(e),
    };
    let reply = |r: &Rotation| (200, json!({ "notice_id": id, "peer": n.peer_id, "rotation": shown(Some(r)) }));
    let Some(old) = rotation_of(&n).filter(|r| r.rotation_id == rid) else {
        return err(409, "not_waiting", "That rotation is not waiting any more.");
    };
    if old.state == "waiting" {
        let next = ended(&old, "cancelled", format!("Cancelled. {} was not rotated.", name(&n.peer_id)));
        match save(conn, id, "waiting", &next) {
            Ok(true) => {
                record(ws, conn, who, "cancelled", id, &n.peer_id, &next);
                return reply(&next);
            }
            Ok(false) => {}
            Err(e) => return unknown_state(e),
        }
    }
    // It wasn't waiting, or something else was first.
    let now = match notice(conn, id) {
        Ok(n) => n.as_ref().and_then(rotation_of).unwrap_or(old),
        Err(e) => return unknown_state(e),
    };
    let (code, text) = match now.state.as_str() {
        "cancelled" if now.rotation_id == rid => return reply(&now),
        "rotating" => ("already_started", "Too late to cancel: the rotation has started."),
        _ => ("not_waiting", "That rotation is not waiting any more."),
    };
    let (status, mut body) = err(409, code, text);
    body["rotation"] = shown(Some(&now));
    (status, body)
}

// ---------- running it ----------

fn name(peer: &str) -> String {
    usage::title_case_peer(peer)
}

fn begin(r: &mut Rotation, peer: &str, cli: Cli, now: DateTime<Utc>) {
    let running = cli != Cli::NotRunning;
    r.state = "rotating".into();
    r.step = Some(if running { "stopping" } else { "starting" }.into());
    r.started_at = Some(at(now));
    r.expires_at = None;
    r.idle_since = None;
    r.owner = Some(me());
    r.message = if running {
        format!("Saving a handoff and stopping {}.", name(peer))
    } else {
        format!("{} is not running. Saving a handoff and starting a new session.", name(peer))
    };
}

fn ended(r: &Rotation, state: &str, message: String) -> Rotation {
    Rotation { state: state.into(), message, finished_at: Some(now_iso()), step: None, expires_at: None, idle_since: None, owner: None, ..r.clone() }
}

fn failed(ws: &Workspace, peer: &str, r: &Rotation, code: &str, why: &str) -> Rotation {
    let running = pane_pid(ws, peer).is_some();
    let text: String = crate::sessions::redact_secrets_for_workspace(ws, why).chars().take(400).collect();
    let mut next = ended(r, "failed", format!("The rotation failed: {text} {} is {}.", name(peer), if running { "running" } else { "not running" }));
    next.error = Some(Failure { code: code.into(), message: text, peer_running: running });
    next
}

/// Runs a claimed rotation on its own thread, so neither the page nor the collector waits for it.
pub fn spawn(ws: &Workspace, version: &Arc<AtomicU64>, job: Job) {
    let (ws, version) = (ws.clone(), Arc::clone(version));
    tmux::spawn_tmux_worker(move || {
        run(&ws, &job, &|conn| restart(&ws, conn, &job));
        version.fetch_add(1, Ordering::Relaxed);
    });
}

/// The same as the notice's command, but it stops only the CLI and session that were checked. Another
/// restart can come in between, and its new session must not be the one that is stopped. With no CLI
/// then, there must be none now either.
fn restart(ws: &Workspace, conn: &Connection, job: &Job) -> Result<Vec<tmux::RestartOutcome>> {
    tmux::restart_peers_if(ws, conn, Some(&job.peer), false, true, true, REASON, &|peer, pid| {
        // A restart saves its new session's id only after it lets go of the lock, so the process counts too.
        let same = cli_of(pid)? == job.cli
            && notice(conn, job.notice_id)?.is_some_and(|n| session(ws, conn, &n) == Session::Same);
        anyhow::ensure!(same, "something else restarted {peer} just before, so it was left alone");
        Ok(())
    })
}

type Restart<'a> = &'a dyn Fn(&Connection) -> Result<Vec<tmux::RestartOutcome>>;

fn run(ws: &Workspace, job: &Job, restart: Restart) {
    let began = std::time::Instant::now();
    let conn = loop {
        match db::open_workspace_db(ws) {
            Ok(c) => break c,
            // Nothing was stopped. With no database there is nowhere to say so: `tick` ends it later.
            Err(_) if began.elapsed() > Duration::from_secs(60) => return,
            Err(_) => std::thread::sleep(Duration::from_secs(1)),
        }
    };
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| restart(&conn)));
    let r = &job.rotation;
    let next = match result {
        Err(_) => failed(ws, &job.peer, r, "restart_failed", "the restart stopped with an internal error."),
        Ok(Err(e)) => failed(ws, &job.peer, r, "restart_failed", &format!("{e:#}.")),
        Ok(Ok(out)) => {
            let sent = out.first().is_some_and(|o| o.recovery_prompt_sent);
            let mut next = came_up(ws, &conn, &job.peer, r, sent);
            next.handoff_path = out.into_iter().next().and_then(|o| o.handoff_path);
            next
        }
    };
    finish(ws, &conn, job.notice_id, &job.peer, &next);
}

/// The restart said it worked. Is the new CLI there and at a prompt?
fn came_up(ws: &Workspace, conn: &Connection, peer: &str, r: &Rotation, sent: bool) -> Rotation {
    // One that dies at once does so in this time.
    std::thread::sleep(Duration::from_secs(2));
    let status = match tmux::probe_peer_health(ws, conn, peer) {
        Ok(h) if h.pane_alive => h.status,
        Ok(_) => return failed(ws, peer, r, "peer_down", "the new session did not stay up."),
        Err(e) => return failed(ws, peer, r, "peer_not_ready", &format!("the new session could not be checked: {e:#}.")),
    };
    if sent {
        return ended(r, "done", format!("{} is on a new session and has its handoff.", name(peer)));
    }
    if !matches!(status.as_str(), "idle" | "busy" | "waiting" | "asking") {
        return failed(ws, peer, r, "peer_not_ready", &format!("the new session did not reach its prompt (status {status})."));
    }
    let mut next = ended(r, "done", format!("{} is on a new session, but its startup message was not sent. Open its terminal and send \"activate peerswarm\".", name(peer)));
    next.warning = Some("handoff_not_sent".into());
    next
}

/// Writes the result, and tells the operator's phone if it failed.
fn finish(ws: &Workspace, conn: &Connection, notice_id: i64, peer: &str, next: &Rotation) {
    let mut tries = 0;
    loop {
        match save(conn, notice_id, "rotating", next) {
            Ok(true) => break,
            Ok(false) => return, // somebody else ended it
            Err(_) if tries < 5 => std::thread::sleep(Duration::from_secs(1)),
            Err(_) => return, // `tick` ends it later
        }
        tries += 1;
    }
    record(ws, conn, "system", &next.state, notice_id, peer, next);
    if next.state == "failed" {
        if let Ok(Some(mut n)) = notice(conn, notice_id) {
            n.title = format!("{} session rotation failed", name(peer));
            n.body = next.message.clone();
            usage::notify_budget_notice_async(ws, conn, &n);
        }
    }
}

// ---------- the collector's part ----------

/// Each collector pass: starts or ends the waits, and ends a rotation whose server stopped. Returns
/// whether a notice changed.
pub fn tick(ws: &Workspace, conn: &Connection, run: &mut dyn FnMut(Job)) -> bool {
    let mut changed = false;
    for (n, r) in active(conn, None).unwrap_or_default() {
        changed |= if r.state == "waiting" { tick_waiting(ws, conn, &n, &r, run) } else { tick_rotating(ws, conn, &n, &r) }.unwrap_or(false);
    }
    changed
}

/// When each waiting rotation's coordinator was last seen idle, by this process only. So a server that
/// was down, or looks that failed, start the 30 seconds again.
static SEEN_IDLE: std::sync::Mutex<Vec<(String, std::time::Instant)>> = std::sync::Mutex::new(Vec::new());

/// Notes this look. Returns whether the one before it was idle too, and recent.
fn idle_again(rotation_id: &str, idle: bool) -> bool {
    let mut seen = SEEN_IDLE.lock().unwrap_or_else(|e| e.into_inner());
    let before = seen.iter().position(|(id, _)| id == rotation_id).map(|i| seen.swap_remove(i).1);
    if idle {
        seen.push((rotation_id.into(), std::time::Instant::now()));
    }
    idle && before.is_some_and(|t| t.elapsed() <= IDLE_GAP)
}

fn tick_waiting(ws: &Workspace, conn: &Connection, n: &OperatorNoticeRecord, r: &Rotation, run: &mut dyn FnMut(Job)) -> Result<bool> {
    let (now, peer) = (Utc::now(), &n.peer_id);
    let end = |state: &str, message: String| -> Result<bool> {
        let next = ended(r, state, message);
        let saved = save(conn, n.id, "waiting", &next)?;
        if saved {
            record(ws, conn, "system", state, n.id, peer, &next);
        }
        Ok(saved)
    };
    if !ws.config.peers.contains_key(peer) {
        return end("cancelled", format!("{peer} is not configured any more."));
    }
    if r.expires_at.as_deref().and_then(time).is_none_or(|t| now >= t) {
        return end("expired", format!("{} was not idle within {IDLE_WAIT_HOURS} hours, so it was not rotated.", name(peer)));
    }
    // Reading the session's files is the slow part, so only when it can matter.
    let restarted: Option<String> = conn.query_row("SELECT last_restart_at FROM peers WHERE id = ?1", [peer], |x| x.get(0)).optional()?.flatten();
    let restarted = restarted.as_deref().and_then(time).is_some_and(|t| time(&r.requested_at).is_some_and(|q| t >= q));
    let idle = look(ws, conn, peer).is_ok_and(|l| l.idle);
    if idle || restarted {
        if session(ws, conn, n) == Session::Rotated {
            return end("superseded", format!("{} already has a newer session, so there was nothing to rotate.", name(peer)));
        }
    }
    let cli = if idle { check(ws, conn, n, true).ok() } else { None };
    let again = idle_again(&r.rotation_id, cli.is_some());
    let Some(cli) = cli else {
        return Ok(r.idle_since.is_some() && save(conn, n.id, "waiting", &Rotation { idle_since: None, ..r.clone() })?);
    };
    match r.idle_since.as_deref().and_then(time).filter(|_| again) {
        None => save(conn, n.id, "waiting", &Rotation { idle_since: Some(at(now)), ..r.clone() }),
        Some(since) if (now - since).num_seconds() < IDLE_FOR_SECS => Ok(false),
        Some(_) => {
            let mut next = r.clone();
            begin(&mut next, peer, cli, now);
            let claimed = save(conn, n.id, "waiting", &next)?;
            if claimed {
                record(ws, conn, "system", "started", n.id, peer, &next);
                idle_again(&r.rotation_id, false);
                run(Job { notice_id: n.id, peer: peer.clone(), rotation: next, cli });
            }
            Ok(claimed)
        }
    }
}

fn tick_rotating(ws: &Workspace, conn: &Connection, n: &OperatorNoticeRecord, r: &Rotation) -> Result<bool> {
    let peer = &n.peer_id;
    let began = r.started_at.as_deref().and_then(time);
    let alive = r.owner.is_some_and(|(pid, ticks)| is_process_alive(pid, ticks));
    if !alive {
        // The restart writes its event last. With it, only this record was lost.
        let sent: Option<Option<bool>> = conn
            .query_row(
                "SELECT json_extract(details_json, '$.prompt_sent') FROM events
                 WHERE kind = 'peer.restart' AND actor = ?1 AND created_at >= ?2
                   AND json_extract(details_json, '$.reason') = ?3 ORDER BY id DESC LIMIT 1",
                params![peer, r.started_at, REASON],
                |x| x.get(0),
            )
            .optional()?;
        let next = match sent {
            Some(sent) => came_up(ws, conn, peer, r, sent == Some(true)),
            None => failed(ws, peer, r, "server_restarted", "the PeerSwarm server stopped in the middle of it, so check its terminal."),
        };
        finish(ws, conn, n.id, peer, &next);
        return Ok(true);
    }
    if began.is_none_or(|t| Utc::now() - t > ChronoDuration::minutes(NO_RESULT_MINS)) {
        let next = failed(ws, peer, r, "no_result", "it never reported a result, so check its terminal.");
        finish(ws, conn, n.id, peer, &next);
        return Ok(true);
    }
    if r.step.as_deref() == Some("stopping") {
        let restarted: Option<String> = conn.query_row("SELECT last_restart_at FROM peers WHERE id = ?1", [peer], |x| x.get(0)).optional()?.flatten();
        if restarted.as_deref().and_then(time).is_some_and(|t| began.is_some_and(|b| t >= b)) {
            let message = format!("{}'s new session is starting.", name(peer));
            return save(conn, n.id, "rotating", &Rotation { step: Some("starting".into()), message, ..r.clone() });
        }
    }
    Ok(false)
}

#[cfg(test)]
#[path = "session_rotation_tests.rs"]
mod tests;
