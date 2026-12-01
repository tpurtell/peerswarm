//! Alerts the operator if `peerswarm serve`'s collector stops (item #153). `peerswarm server-watch` runs on its own, so
//! it still works when the server is stopped or stuck. It only reads files and sends alerts. It never restarts, stops or
//! types into anything. It only writes its own state file and, when push saves device results, the database.

use crate::config::Workspace;
use crate::db::{append_swarm_log, open_existing_workspace_db};
use crate::proc_util;
use crate::prompt_alerts::{Schedule, SendResult};
use crate::push;
use anyhow::{bail, Result};
use serde::{Deserialize, Serialize};
use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

const CHECK_EVERY: Duration = Duration::from_secs(5);
/// Alert if there's no new heartbeat for longer than this.
const LIMIT: Duration = Duration::from_secs(60);
/// The longest a planned restart can hold back the alert.
const PLANNED: Duration = Duration::from_secs(300);
const TITLE: &str = "PeerSwarm may be stuck or stopped";
const BODY: &str = "You may not get alerts from your coordinators until it's working again.";

/// Written after each full collector pass whose core steps worked. It has no dates, so clock changes don't matter. A
/// new one is different from the last, and its process is still running.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Heartbeat {
    pid: i64,
    ticks: i64,
    pass: u64,
}

impl Heartbeat {
    fn same_process(&self, other: &Self) -> bool {
        (self.pid, self.ticks) == (other.pid, other.ticks)
    }
}

/// Saved by `server-watch --planned-restart`. `server` is the server that's about to stop.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Planned {
    server: Heartbeat,
    at: i64,
}

/// An alert that's still open, saved so that restarting the watcher doesn't send it again.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Outage {
    last: Option<Heartbeat>,
    schedule: Schedule,
}

fn heartbeat_path(ws: &Workspace) -> PathBuf { ws.work_dir.join("server-heartbeat.json") }
fn planned_path(ws: &Workspace) -> PathBuf { ws.work_dir.join("server-planned-restart.json") }
fn outage_path(ws: &Workspace) -> PathBuf { ws.work_dir.join("server-watch.json") }

/// None if it's missing, can't be read or is damaged.
fn read<T: serde::de::DeserializeOwned>(path: &Path) -> Option<T> {
    serde_json::from_str(&std::fs::read_to_string(path).ok()?).ok()
}

/// Replace the whole file at once, as 0600, so a reader never sees half of it.
fn write<T: Serialize>(path: &Path, value: &T) -> Result<()> {
    let tmp = path.with_extension(format!("tmp-{}", uuid::Uuid::new_v4().simple()));
    let written = (|| -> Result<()> {
        let mut file = std::fs::OpenOptions::new().write(true).create_new(true).mode(0o600).open(&tmp)?;
        file.write_all(&serde_json::to_vec(value)?)?;
        Ok(std::fs::rename(&tmp, path)?)
    })();
    if written.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    written
}

/// Only the collector loop calls this, after a full pass whose core steps worked. Never call it from another thread.
pub(crate) fn beat(ws: &Workspace) -> Result<()> {
    static PASS: AtomicU64 = AtomicU64::new(0);
    let (pid, ticks) = proc_util::current_pid_and_ticks();
    write(&heartbeat_path(ws), &Heartbeat { pid, ticks, pass: PASS.fetch_add(1, Ordering::Relaxed) })
}

#[derive(Debug, PartialEq, Eq)]
enum Event {
    Nothing,
    /// Save the outage, then send.
    Alert,
    Healthy,
}

/// All times come from the caller. `now` is wall-clock time, and the `Duration`s count up from when the watcher started.
struct Watch {
    last: Option<Heartbeat>,
    changed: Duration,
    outage: Option<Outage>,
    planned_since: Option<(Planned, Duration)>,
}

impl Watch {
    fn new(last: Option<Heartbeat>, saved: Option<Outage>, up: Duration) -> Self {
        // A saved outage only continues if there's been no new heartbeat since.
        Self { outage: saved.filter(|o| o.last == last), last, changed: up, planned_since: None }
    }

    fn check(&mut self, read: Option<Heartbeat>, alive: impl Fn(&Heartbeat) -> bool, planned: Option<Planned>, up: Duration, now: i64) -> Event {
        // An old server's file, or a missing or damaged one, isn't a new heartbeat.
        if let Some(new) = read.filter(|r| Some(r) != self.last.as_ref() && alive(r)) {
            (self.last, self.changed) = (Some(new), up);
            return if self.outage.take().is_some() { Event::Healthy } else { Event::Nothing };
        }
        if let Some(outage) = &mut self.outage {
            return if outage.schedule.step(now) { Event::Alert } else { Event::Nothing };
        }
        if self.restarting(planned, up, now) || up.saturating_sub(self.changed) <= LIMIT {
            return Event::Nothing;
        }
        self.outage = Some(Outage { last: self.last.clone(), schedule: Schedule::start(now) });
        Event::Alert
    }

    /// Ends when a new server is healthy, or after 5 minutes by either clock, whichever is first.
    fn restarting(&mut self, planned: Option<Planned>, up: Duration, now: i64) -> bool {
        let Some(planned) = planned.filter(|p| self.last.as_ref().is_some_and(|l| l.same_process(&p.server))) else { return false };
        if self.planned_since.as_ref().map(|(p, _)| p) != Some(&planned) {
            self.planned_since = Some((planned.clone(), up));
        }
        let since = self.planned_since.as_ref().map_or(up, |(_, since)| *since);
        (0..PLANNED.as_secs() as i64).contains(&now.saturating_sub(planned.at)) && up.saturating_sub(since) < PLANNED
    }
}

/// `peerswarm server-watch --planned-restart`. Once for each server process, so running it again can't extend it.
pub fn plan_restart(ws: &Workspace) -> Result<i32> {
    let Some(server) = read::<Heartbeat>(&heartbeat_path(ws)).filter(|h| proc_util::is_process_alive(h.pid, h.ticks)) else {
        bail!("there's no heartbeat from a running server, so there's nothing to pause");
    };
    if read::<Planned>(&planned_path(ws)).is_some_and(|p| p.server.same_process(&server)) {
        bail!("this server's planned restart was already recorded, and it can't be extended");
    }
    write(&planned_path(ws), &Planned { server, at: chrono::Utc::now().timestamp() })?;
    say(ws, "INFO", "planned restart: no alert for up to 5 minutes, or until the new server is healthy");
    Ok(0)
}

/// `peerswarm server-watch`. Runs until it's stopped.
pub fn run(ws: &Workspace) -> Result<i32> {
    if !ws.config.alerts.server_watch {
        println!("server-watch is off ([alerts] server_watch = false)");
        return Ok(0);
    }
    let lock = std::fs::OpenOptions::new().write(true).create(true).truncate(false).mode(0o600).open(ws.work_dir.join("server-watch.lock"))?;
    if lock.try_lock().is_err() {
        bail!("another server-watch is already running");
    }
    let start = Instant::now();
    let mut watch = Watch::new(read(&heartbeat_path(ws)), read(&outage_path(ws)), start.elapsed());
    say(ws, "INFO", "watching the server's heartbeat");
    loop {
        let alive = |h: &Heartbeat| proc_util::is_process_alive(h.pid, h.ticks);
        match watch.check(read(&heartbeat_path(ws)), alive, read(&planned_path(ws)), start.elapsed(), chrono::Utc::now().timestamp()) {
            Event::Nothing => {}
            Event::Alert => {
                // Save first, so a restart never sends it twice. If it can't be saved, still send it.
                if write(&outage_path(ws), &watch.outage).is_err() {
                    say(ws, "WARN", "couldn't save the alert, so restarting the watcher could send it again");
                }
                say(ws, "WARN", &format!("the server's heartbeat stopped: {}", send(ws)));
            }
            Event::Healthy => {
                let _ = write(&outage_path(ws), &None::<Outage>);
                say(ws, "INFO", "the server's heartbeat is back");
            }
        }
        std::thread::sleep(CHECK_EVERY);
    }
}

/// Uses the existing push code and its time limits. The devices are in the database. If it's missing, or locked for
/// too long to read, nothing can be sent. Nothing is retried early: the next reminder tries again.
fn send(ws: &Workspace) -> &'static str {
    let sent = open_existing_workspace_db(ws).and_then(|conn| push::send_push_to_all(ws, &conn, TITLE, BODY, "/", "peerswarm-server", None));
    match sent {
        Err(_) => "alert not sent, because the database or push keys couldn't be read",
        Ok(summary) => match SendResult::of(Some(&summary)) {
            SendResult::NoDevices => "alert not sent, because no devices are set up for alerts",
            SendResult::Accepted => "the push service accepted the alert",
            SendResult::Unknown => "alert sent, but the result isn't known",
            SendResult::Failed => "the alert couldn't be delivered",
        },
    }
}

/// The terminal (or the service's journal) first, in case the log's disk is stuck.
fn say(ws: &Workspace, level: &str, text: &str) {
    let _ = writeln!(std::io::stdout(), "server-watch: {text}");
    append_swarm_log(ws, level, "server-watch", text);
}

#[cfg(test)]
mod tests {
    use super::*;

    const T0: i64 = 1_800_000_000;
    fn beat_of(pid: i64, pass: u64) -> Option<Heartbeat> { Some(Heartbeat { pid, ticks: pid * 10, pass }) }
    fn at(secs: u64) -> Duration { Duration::from_secs(secs) }
    /// Every 5 seconds, what the watcher sent, with a heartbeat at each time in `beats`, and `now` from `clock`.
    fn run(w: &mut Watch, secs: std::ops::Range<u64>, beats: &dyn Fn(u64) -> Option<Heartbeat>, planned: Option<&Planned>, clock: &dyn Fn(u64) -> i64) -> Vec<(u64, Event)> {
        secs.step_by(5).map(|t| (t, w.check(beats(t), |_| true, planned.cloned(), at(t), clock(t)))).filter(|(_, e)| *e != Event::Nothing).collect()
    }
    fn clock(t: u64) -> i64 { T0 + t as i64 }

    #[test]
    fn one_alert_then_reminders_until_a_new_heartbeat() {
        let mut w = Watch::new(beat_of(1, 1), None, at(0));
        let stuck = |_| beat_of(1, 1);
        let sent: Vec<u64> = run(&mut w, 0..6000, &stuck, None, &clock).into_iter().map(|(t, _)| t).collect();
        assert_eq!(sent, [65, 185, 665, 1865, 5465]);
        // Restarted during the outage: the same schedule, and no second first alert.
        let mut again = Watch::new(beat_of(1, 1), w.outage.clone(), at(6000));
        assert_eq!(run(&mut again, 6000..9000, &stuck, None, &clock), []);
        // Healthy again, then a new outage: one new alert, 60 seconds after the last new heartbeat.
        assert_eq!(run(&mut again, 9000..9005, &|_| beat_of(1, 2), None, &clock), [(9000, Event::Healthy)]);
        assert_eq!(run(&mut again, 9005..9100, &|_| beat_of(1, 2), None, &clock), [(9065, Event::Alert)]);
        // A heartbeat that came while the watcher was stopped ends the saved outage.
        assert!(Watch::new(beat_of(1, 3), again.outage.clone(), at(0)).outage.is_none());
        // A new server's heartbeat is healthy too.
        assert_eq!(run(&mut again, 9100..9105, &|_| beat_of(2, 0), None, &clock), [(9100, Event::Healthy)]);
    }

    #[test]
    fn missing_damaged_old_or_dead_heartbeats_and_clock_changes() {
        // Missing or damaged, with or without an earlier heartbeat.
        for first in [None, beat_of(1, 1)] {
            let mut w = Watch::new(first, None, at(0));
            assert_eq!(run(&mut w, 0..70, &|_| None, None, &clock), [(65, Event::Alert)]);
            assert_eq!(run(&mut w, 70..180, &|_| None, None, &clock), []);
        }
        // An old server's file that comes back doesn't make it healthy, because its process is gone.
        let mut w = Watch::new(beat_of(1, 1), None, at(0));
        assert!((0..70).step_by(5).any(|t| w.check(beat_of(9, t), |h| h.pid != 9, None, at(t), clock(t)) == Event::Alert));
        // While the server works, changing the clock by a day either way sends nothing. During an outage it can't send
        // a batch, or delay a reminder past its normal wait.
        let mut w = Watch::new(beat_of(1, 0), None, at(0));
        let jumps = |t: u64| clock(t) + if t % 300 < 100 { 86_400 } else if t % 300 < 200 { -86_400 } else { 0 };
        assert_eq!(run(&mut w, 0..1000, &|t| beat_of(1, t), None, &jumps), []);
        assert_eq!(run(&mut w, 1000..1090, &|_| beat_of(1, 995), None, &clock), [(1060, Event::Alert)]);
        let back = |t: u64| clock(t) - 86_400;
        assert_eq!(run(&mut w, 1090..1300, &|_| beat_of(1, 995), None, &back), [(1210, Event::Alert)]);
    }

    #[test]
    fn a_planned_restart_covers_one_restart_for_five_minutes() {
        let plan = |pid, at: u64| Planned { server: beat_of(pid, 1).unwrap(), at: clock(at) };
        let stuck = |_| beat_of(1, 1);
        // The server never comes back: one alert when the pause ends.
        let mut w = Watch::new(beat_of(1, 1), None, at(0));
        assert_eq!(run(&mut w, 10..320, &stuck, Some(&plan(1, 10)), &clock), [(310, Event::Alert)]);
        // A new server is healthy in time, then stops: the pause is over, so the normal limit applies.
        let mut w = Watch::new(beat_of(1, 1), None, at(0));
        let new = |t| if t < 100 { beat_of(1, 1) } else { beat_of(2, 0) };
        assert_eq!(run(&mut w, 10..170, &new, Some(&plan(1, 10)), &clock), [(165, Event::Alert)]);
        // For another server, expired, future-dated, or for an outage that's already open: no effect.
        for (why, p) in [("another server", plan(3, 10)), ("future", plan(1, 5000))] {
            let mut w = Watch::new(beat_of(1, 1), None, at(0));
            assert_eq!(run(&mut w, 0..70, &stuck, Some(&p), &clock), [(65, Event::Alert)], "{why}");
        }
        let mut w = Watch::new(beat_of(1, 1), None, at(0));
        assert_eq!(run(&mut w, 400..460, &stuck, Some(&plan(1, 10)), &clock), [(400, Event::Alert)], "expired");
        assert_eq!(run(&mut w, 460..600, &stuck, Some(&plan(1, 460)), &clock), [(520, Event::Alert)], "reminders aren't paused");
        // Setting the clock back can't make it longer than 5 minutes.
        let mut w = Watch::new(beat_of(1, 1), None, at(0));
        assert_eq!(run(&mut w, 10..400, &stuck, Some(&plan(1, 10)), &|t| clock(t.min(200))), [(310, Event::Alert)]);
    }
}
