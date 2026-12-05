//! Alerts for coordinators that need a person, with reminders and Seen (item #153).
//!
//! There are two sources: the server's own approval check (item #159), called CHECK here, and DeepSeek's saved screen
//! state, called DS. Together they make one alert for each situation. `step` has all the rules. The alerts are saved in
//! one `schema_meta` row per peer, in the same transaction as CHECK's own row. Only bounded, redacted evidence is stored with a paging alert. Nothing
//! here types into a terminal, and Seen isn't an answer.

use crate::config::Workspace;
use crate::alert_key::alert_hmac;
use crate::db::{append_swarm_log, open_existing_workspace_db, set_meta};
use crate::push::{self, PushDeliverySummary};
use crate::situations::{self, PaneId, ScreenState};
use crate::{auth, proc_util, tmux};
use anyhow::Result;
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};

// ---------- When to remind ----------

/// Seconds after the first alert: 2, 10 and 30 minutes, then every hour. Slot 0 is the first alert.
fn offset(slot: i64) -> i64 {
    match slot {
        ..=0 => 0,
        1 => 120,
        2 => 600,
        n => 1800 + 3600 * (n - 3),
    }
}

/// The next reminder. `due` is saved wall-clock time, so it survives a restart.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Schedule {
    slot: i64,
    pub due: i64,
}

impl Schedule {
    pub fn start(now: i64) -> Self {
        Self { slot: 0, due: now + offset(1) }
    }

    /// True if one reminder is due now. However late it is, it counts for every reminder that was missed. If the clock
    /// went back, the next one is never further away than its normal wait.
    pub fn step(&mut self, now: i64) -> bool {
        let slot = self.slot.clamp(0, 1 << 32);
        let wait = offset(slot + 1) - offset(slot);
        if self.due.saturating_sub(now) > wait {
            self.due = now + wait;
            return false;
        }
        if now < self.due {
            return false;
        }
        let elapsed = offset(slot + 1).saturating_add(now.saturating_sub(self.due)).min(1 << 40);
        self.slot = match elapsed {
            ..=599 => 1,
            600..=1799 => 2,
            _ => 3 + (elapsed - 1800) / 3600,
        };
        self.due = now + offset(self.slot + 1) - elapsed;
        true
    }
}

// ---------- What's saved ----------

/// `Accepted` means the push service took it for at least one device, not that a phone showed it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SendResult {
    Unknown,
    Accepted,
    Failed,
    NoDevices,
}

impl SendResult {
    /// `None` means that it couldn't be sent at all.
    pub fn of(summary: Option<&PushDeliverySummary>) -> Self {
        match summary {
            None => Self::Failed,
            Some(s) if s.attempted == 0 => Self::NoDevices,
            Some(s) if s.delivered > 0 => Self::Accepted,
            Some(s) if s.unclear > 0 => Self::Unknown,
            Some(_) => Self::Failed,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Sent {
    at: i64,
    result: SendResult,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Paused {
    // If more than one applies, the first one here is shown.
    CannotRead,
    Dismissed,
    /// Only DS said this is there, and nothing confirmed it on this pass. It may be fixed.
    Unconfirmed,
    /// This coordinator's prompt alert is open and sending its own reminders.
    Waiting,
}

/// The process in a pane. A PID can be used again, so its start time must match too. 0 means that couldn't be read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Process {
    pid: i64,
    ticks: i64,
}

impl Process {
    pub(crate) fn of(pid: i64) -> Self {
        Self { pid, ticks: proc_util::read_proc_stat(pid).map_or(0, |s| s.start_ticks) }
    }

    fn same(&self, other: &Self) -> bool {
        self.pid == other.pid && (self.ticks == other.ticks || self.ticks == 0 || other.ticks == 0)
    }
}

/// The whole prompt, as an HMAC, and the pane and screen size it was read at. Only compare two from the same `place`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Text {
    mac: String,
    place: String,
}

/// Keyed hashes (`alert_key`). `row` is CHECK's own row. `text` is None if the whole prompt can't be read for certain.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Macs {
    key_id: String,
    row: String,
    text: Option<Text>,
}

impl Macs {
    /// None if the key can't be used. Then no HMAC is used to tell prompts apart. `screen` is what CHECK used, and
    /// `look` is a second read that has the pane, process and size. Both must show the same prompt, in process `pid`.
    pub(crate) fn of(ws: &Workspace, row: &str, screen: &str, pid: i64, look: Option<&(PaneId, tmux::PaneLook)>) -> Option<Self> {
        let mac = |label: &str, text: &str| alert_hmac(ws, label, text.as_bytes()).map(|m| hex(&m));
        let text = look.filter(|(pane, _)| pane.pid == pid).and_then(|(pane, look)| {
            let text = tmux::whole_prompt(screen).filter(|t| tmux::whole_prompt(&look.joined).as_ref() == Some(t))?;
            Some(Text { mac: mac("prompt alert text", &text)?, place: format!("{} {}x{}", pane.pane_id, look.screen.cols, look.screen.height) })
        });
        let key_id = mac("prompt alert key id", "")?[..8].to_string();
        Some(Self { key_id, row: mac("prompt alert row", row)?, text })
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// What DS said about this situation. `confirmed` is the last time DS evidence for it was current.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct ByDs {
    label: String,
    pane: String,
    confirmed: i64,
}

/// How many reminders keep their own time and result. `reminder_count` counts them all.
const KEPT: usize = 10;
/// Recent ended alerts remain inspectable, including after a restart.
const RECENT: usize = 8;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Evidence {
    captured_at: i64,
    screen: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Trigger {
    source: String,
    label: String,
    evidence: Option<Evidence>,
}
/// A DS-only alert ends if nothing current confirms it for this long.
const UNCONFIRMED: i64 = 1800;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Alert {
    /// Random. Seen has to name it, so an old Seen can't apply to a new situation.
    id: String,
    process: Process,
    /// None: CHECK's alert. Some: only DS says it's there now.
    ds: Option<ByDs>,
    macs: Option<Macs>,
    /// A different prompt text that only the last check saw.
    next_text: Option<Text>,
    #[serde(default)]
    trigger: Option<Trigger>,
    first: Sent,
    reminder_count: u32,
    reminders: Vec<Sent>,
    schedule: Schedule,
    paused: Option<Paused>,
    seen_at: Option<i64>,
}

impl Alert {
    /// Saved before its first alert is sent. Its result isn't known until `save_result` saves it.
    fn new(process: Process, ds: Option<ByDs>, macs: Option<Macs>, input: &Input) -> Self {
        let now = input.now;
        let trigger = Some(Trigger {
            source: if ds.is_some() { "ds" } else { "check" }.into(),
            label: ds.as_ref().map_or("approval", |d| d.label.as_str()).into(),
            evidence: input.evidence.clone(),
        });
        Self {
            id: uuid::Uuid::new_v4().simple().to_string(),
            process,
            ds,
            macs,
            next_text: None,
            trigger,
            first: Sent { at: now, result: SendResult::Unknown },
            reminder_count: 0,
            reminders: Vec::new(),
            schedule: Schedule::start(now),
            paused: None,
            seen_at: None,
        }
    }

    fn source(&self) -> &str {
        self.trigger.as_ref().map_or(if self.ds.is_some() { "ds" } else { "check" }, |t| &t.source)
    }

    fn label(&self) -> &str {
        self.trigger.as_ref().map_or_else(|| self.ds.as_ref().map_or("approval", |d| d.label.as_str()), |t| &t.label)
    }

    /// Send reminder N if it's due. Saved before it's sent.
    fn remind(&mut self, paused: Option<Paused>, input: &Input, out: &mut Vec<Next>) {
        if self.seen_at.is_some() {
            return;
        }
        self.paused = paused;
        if paused.is_some() || !input.reminders_on || !self.schedule.step(input.now) {
            return;
        }
        self.reminder_count += 1;
        self.reminders.push(Sent { at: input.now, result: SendResult::Unknown });
        if self.reminders.len() > KEPT {
            self.reminders.remove(0);
        }
        out.push(Next::Remind(self.id.clone(), self.reminder_count));
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Ended {
    alert: Alert,
    ended_at: i64,
}

/// One row per peer. `prompt` is an approval, trust or question, and CHECK or DS can start it. `other` is any other
/// situation, and only DS can start or end it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Saved {
    prompt: Option<Alert>,
    other: Option<Alert>,
    #[serde(default)]
    recent: Vec<Ended>,
    /// When CHECK's own row last changed. An older DS result can be about a prompt that was answered since.
    after: i64,
    /// The newest DS result that counted (its time, label and `needs_person`), so one that arrives late doesn't.
    newest: Option<(i64, String, bool)>,
}

impl Saved {
    fn alerts(&mut self) -> impl Iterator<Item = &mut Alert> {
        self.prompt.iter_mut().chain(self.other.iter_mut())
    }

    fn all(&self) -> impl Iterator<Item = (&Alert, Option<i64>)> {
        self.prompt.iter().chain(self.other.iter()).map(|a| (a, None))
            .chain(self.recent.iter().rev().map(|e| (&e.alert, Some(e.ended_at))))
    }

    fn archive(&mut self, before: Vec<Alert>, now: i64) {
        for alert in before {
            if !self.alerts().any(|a| a.id == alert.id) {
                self.recent.push(Ended { alert, ended_at: now });
            }
        }
        self.recent.drain(..self.recent.len().saturating_sub(RECENT));
    }
}

// ---------- The rules ----------

/// What CHECK saw. `changed` means #159's rule says this isn't what it saw last time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Check {
    CannotRead,
    NoPrompt { changed: bool },
    Prompt { changed: bool },
}

/// A readable DS result for this exact pane and process, before its time is checked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Ds {
    label: String,
    needs_person: bool,
    pane: String,
    at: i64,
    /// Its saved screen hash is the same as the current screen's.
    matches: bool,
}

#[derive(Debug, Clone)]
pub(crate) struct Input {
    pub check: Check,
    /// None if the process isn't known for certain.
    pub process: Option<Process>,
    pub macs: Option<Macs>,
    /// Today's dismissal of this exact status. It only counts while CHECK sees a prompt.
    pub dismissed: bool,
    pub ds: Option<Ds>,
    pub evidence: Option<Evidence>,
    pub reminders_on: bool,
    pub now: i64,
}

impl Input {
    pub(crate) fn cannot_read(now: i64) -> Self {
        Self { check: Check::CannotRead, process: None, macs: None, dismissed: false, ds: None, evidence: None, reminders_on: false, now }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Next {
    /// The first alert of this ID. It's already saved, so send it.
    Alert(String),
    /// Reminder number N of this ID. It's already saved, so send it.
    Remind(String, u32),
    /// Only for the log.
    Note(&'static str),
}

fn is_prompt(label: &str) -> bool {
    matches!(label, "approval" | "trust" | "question")
}

/// How old a DS result can be and still count without matching the current screen. DS checked the screen just before
/// saving it.
const FRESH: i64 = 30;

/// DS evidence that's current. "unclear" never is. It has to match the current screen, or be fresh: newer than CHECK's
/// last change, not older than the newest result, and at most `FRESH` seconds old. Saved times are whole seconds, so if
/// two are the same, nothing shows which came first. Then a different result has to match the screen.
fn current<'a>(s: &Saved, input: &'a Input) -> Option<&'a Ds> {
    input.ds.as_ref().filter(|d| {
        let in_order = match &s.newest {
            Some((at, label, needs)) => d.at > *at || (d.at == *at && d.label == *label && d.needs_person == *needs),
            None => true,
        };
        let fresh = in_order && d.at > s.after && (-2..=FRESH).contains(&input.now.saturating_sub(d.at));
        d.label != "unclear" && input.process.is_some() && (d.matches || fresh)
    })
}

/// Returns the alert's ID, for this pass only.
fn confirm(a: &mut Alert, d: &Ds, now: i64) -> Option<String> {
    let by = a.ds.as_mut()?;
    (by.label, by.confirmed) = (d.label.clone(), now);
    Some(a.id.clone())
}

/// All the rules: what to save, and what to send once it's saved. It only uses what's passed in.
fn step(mut s: Saved, input: &Input) -> (Saved, Vec<Next>) {
    let (now, mut out) = (input.now, Vec::new());
    let before = s.prompt.iter().chain(s.other.iter()).cloned().collect::<Vec<_>>();
    // If the clock went back, times saved before that can't hold back new results.
    s.after = s.after.min(now);
    s.newest.take_if(|(at, ..)| *at > now + 2);
    let ds = current(&s, input).cloned();
    if let Some(d) = ds.as_ref().filter(|d| s.newest.as_ref().is_none_or(|(at, ..)| d.at >= *at)) {
        s.newest = Some((d.at, d.label.clone(), d.needs_person));
    }
    // The alert that this pass's evidence confirmed. It's never saved, and it isn't worked out from times: they're whole
    // seconds, and the clock can go back, so an old confirmation could look like one from this pass.
    let mut confirmed: Option<String> = None;
    let by_ds = |d: &Ds| Some(ByDs { label: d.label.clone(), pane: d.pane.clone(), confirmed: now });
    // A DS-only alert is only for the process it was about.
    if let Some(live) = &input.process {
        let gone = |a: &mut Alert| a.ds.is_some() && !a.process.same(live);
        s.prompt.take_if(gone);
        s.other.take_if(gone);
    }
    match (input.check, input.process) {
        (Check::Prompt { changed: true }, Some(process)) => {
            s.after = now;
            let same = ds.as_ref().is_some_and(|d| d.needs_person && is_prompt(&d.label));
            match &mut s.prompt {
                _ if input.dismissed => s.prompt = None,
                // DS saw it first, and it's still on the screen. If it's been seen, send a new alert, so Seen can't
                // hide a different prompt.
                Some(a) if a.ds.is_some() && a.seen_at.is_none() && same => (a.ds, a.macs) = (None, input.macs.clone()),
                _ => {
                    let a = Alert::new(process, None, input.macs.clone(), input);
                    out.push(Next::Alert(a.id.clone()));
                    s.prompt = Some(a);
                }
            }
        }
        (Check::Prompt { changed: false }, Some(process)) => {
            if let Some(a) = s.prompt.take() {
                s.prompt = same_prompt(a, process, input, &mut out);
            }
        }
        (Check::NoPrompt { changed }, _) => {
            if changed {
                s.after = now;
            }
            // CHECK's prompt is gone, unless DS still sees one on this exact screen. Seen can't hide the next one.
            let kept = ds.as_ref().filter(|d| changed && d.matches && d.needs_person && is_prompt(&d.label));
            match (&mut s.prompt, kept) {
                (Some(a), Some(d)) if a.ds.is_none() && a.seen_at.is_none() => (a.ds, a.macs, a.next_text) = (by_ds(d), None, None),
                (Some(a), _) if a.ds.is_none() => s.prompt = None,
                _ => {}
            }
            // After a change, a result from before it doesn't count unless it matches this exact screen.
            if let (Some(d), Some(process)) = (current(&s, input), input.process) {
                if !d.needs_person {
                    (s.prompt, s.other) = (None, None);
                } else {
                    let (slot, rest) = if is_prompt(&d.label) { (&mut s.prompt, &mut s.other) } else { (&mut s.other, &mut s.prompt) };
                    *rest = None;
                    match slot {
                        Some(a) if a.ds.as_ref().is_some_and(|by| by.pane == d.pane && (is_prompt(&d.label) || by.label == d.label)) => confirmed = confirm(a, d, now),
                        _ => {
                            let a = Alert::new(process, by_ds(d), None, input);
                            confirmed = Some(a.id.clone());
                            out.push(Next::Alert(a.id.clone()));
                            *slot = Some(a);
                        }
                    }
                }
            }
        }
        // The process isn't known for certain, so this is the same as an unreadable screen.
        (Check::CannotRead | Check::Prompt { .. }, _) => {
            let mut paused = false;
            for a in s.alerts() {
                a.next_text = None;
                if a.seen_at.is_none() && a.paused != Some(Paused::CannotRead) {
                    (a.paused, paused) = (Some(Paused::CannotRead), true);
                }
            }
            if paused {
                out.push(Next::Note("its screen can't be read, so its reminders are paused"));
            }
            expire(&mut s, now, &mut out);
            s.archive(before, now);
            return (s, out);
        }
    }
    let asking = matches!(input.check, Check::Prompt { .. });
    if let (true, Some(d)) = (asking, &ds) {
        // CHECK sees a prompt. DS can't change that, but it can still end or confirm its own other situation.
        match &mut s.other {
            Some(_) if d.needs_person && is_prompt(&d.label) => s.other = None,
            Some(a) if d.needs_person && a.ds.as_ref().is_some_and(|by| by.label == d.label) => confirmed = confirm(a, d, now),
            _ => {}
        }
    }
    expire(&mut s, now, &mut out);
    let dismissed = asking && input.dismissed;
    // A DS-only alert may be fixed, so it only reminds on a pass that confirmed it. CHECK's alerts don't need that.
    let unconfirmed = |a: &Alert| a.ds.is_some() && confirmed.as_ref() != Some(&a.id);
    if let Some(a) = &mut s.prompt {
        let paused = if dismissed { Some(Paused::Dismissed) } else { unconfirmed(a).then_some(Paused::Unconfirmed) };
        a.remind(paused, input, &mut out);
    }
    let waiting = s.prompt.as_ref().is_some_and(|a| a.seen_at.is_none() && !dismissed);
    if let Some(a) = &mut s.other {
        let paused = if unconfirmed(a) { Some(Paused::Unconfirmed) } else { waiting.then_some(Paused::Waiting) };
        a.remind(paused, input, &mut out);
    }
    s.archive(before, now);
    (s, out)
}

/// End DS-only alerts that nothing confirms, so they can't stay open just because DS stopped.
fn expire(s: &mut Saved, now: i64, out: &mut Vec<Next>) {
    let mut expired = |a: &mut Alert| {
        let Some(by) = &mut a.ds else { return false };
        by.confirmed = by.confirmed.min(now); // The clock went back
        now.saturating_sub(by.confirmed) >= UNCONFIRMED
    };
    let ended = [s.prompt.take_if(&mut expired), s.other.take_if(&mut expired)];
    if ended.iter().any(Option::is_some) {
        out.push(Next::Note("DeepSeek couldn't confirm an alert for 30 minutes, so it ended"));
    }
}

/// CHECK says it's the same prompt, because its pane process and reason haven't changed.
fn same_prompt(mut a: Alert, process: Process, input: &Input, out: &mut Vec<Next>) -> Option<Alert> {
    let last_check = a.next_text.take();
    if !a.process.same(&process) {
        return None;
    }
    let Some(new) = &input.macs else { return Some(a) };
    let old = a.macs.as_ref().filter(|m| m.key_id == new.key_id);
    if old.is_some_and(|m| m.row != new.row) {
        return None; // For example, saved before another version ran for a while
    }
    match (old.and_then(|m| m.text.as_ref()), &new.text) {
        (Some(was), Some(is)) if was.place == is.place => {
            if was.mac != is.mac {
                if last_check.as_ref() == Some(is) {
                    if input.dismissed {
                        return None;
                    }
                    let fresh = Alert::new(process, None, Some(new.clone()), input);
                    out.push(Next::Alert(fresh.id.clone()));
                    return Some(fresh);
                }
                a.next_text = Some(is.clone());
            }
        }
        // The same key, but the whole prompt can't be read this time.
        (_, None) if old.is_some() => {}
        // Nothing to compare with: the first HMAC, or a new key, pane or screen size. Compare with this one from now
        // on. It's still the same alert, with the same ID, Seen and schedule.
        _ => a.macs = Some(new.clone()),
    }
    Some(a)
}

// ---------- Reading and saving ----------

fn key_for(peer_id: &str) -> String {
    format!("prompt_alert.{peer_id}")
}

/// Unlike `db::get_meta`, a failed read is an error, not "no row".
fn read_row(conn: &Connection, key: &str) -> Result<Option<String>> {
    Ok(conn.query_row("SELECT value FROM schema_meta WHERE key = ?1", params![key], |r| r.get(0)).optional()?)
}

/// CHECK's row for an open prompt: its pane PID and the hash of its reason (item #159).
pub(crate) fn prompt_row(pid: Option<i64>, reason_hash: Option<&str>) -> String {
    format!("{}:{}", pid.unwrap_or(0), reason_hash.unwrap_or(""))
}

/// Never retain a raw or different screen. Use the diagnostics redactor, which also checks history and wrapped rows.
pub(crate) fn capture_evidence(ws: &Workspace, screen: &str, look: Option<&(PaneId, tmux::PaneLook)>, input: &Input) -> Option<Evidence> {
    let (_, look) = look?;
    let check = matches!(input.check, Check::Prompt { .. });
    if check {
        let text = screen.lines().map(|l| l.trim_end_matches(' ')).collect::<Vec<_>>().join("\n");
        let text = text.trim_end();
        let joined = look.joined.trim_end();
        if text.is_empty() || !(joined == text || joined.strip_suffix(text).is_some_and(|p| p.ends_with('\n'))) {
            return None;
        }
    } else if !input.ds.as_ref().is_some_and(|d| d.needs_person && d.matches) {
        return None;
    }
    let literals = crate::sessions::collect_known_secret_literals(ws);
    let scrub = |s: &str| crate::sessions::redact_secrets_with_literals(s, &literals);
    let screen = situations::redacted_screen(&look.screen.rows.join("\n"), &look.with_history, &look.joined, &scrub)?;
    Some(Evidence { captured_at: input.now, screen })
}

/// Anything missing, damaged, failed, outdated, off, or for another pane or process is no evidence at all. `failed` and
/// `outdated` rows have no state. They never start, confirm or end anything.
pub(crate) fn read_ds(ws: &Workspace, conn: &Connection, peer_id: &str, look: Option<&(PaneId, tmux::PaneLook)>) -> Option<Ds> {
    let (pane, look) = look.filter(|_| ws.config.alerts.screen_check)?;
    let row = situations::load_screen_state(conn, peer_id).ok()??;
    let hash = situations::screen_hash(ws, &ws.config.peers.get(peer_id)?.cli, &look.screen);
    evidence(row, pane, hash.as_deref())
}

/// `hash` is the current screen's, from the same function as the saved one. A missing hash never matches.
fn evidence(row: ScreenState, live: &PaneId, hash: Option<&str>) -> Option<Ds> {
    let (label, needs_person, saved_hash) = (row.state?, row.needs_person?, row.screen_hash?);
    let hash_ok = saved_hash.len() == 64 && saved_hash.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'));
    let at = chrono::DateTime::parse_from_rfc3339(&row.checked_at).ok()?.timestamp();
    let pane = PaneId { pane_id: row.pane_id, pid: row.pid, start_ticks: row.start_ticks };
    if row.v != 1 || row.result != "ok" || !situations::STATES.contains(&label.as_str()) || !hash_ok
        || pane.pid <= 0 || pane.start_ticks <= 0 || pane != *live {
        return None;
    }
    // The plan never allows an alert for these, even if the row says so.
    let needs_person = needs_person && !matches!(label.as_str(), "working" | "idle" | "unclear");
    let matches = hash == Some(saved_hash.as_str());
    Some(Ds { label, needs_person, pane: pane.pane_id, at, matches })
}

/// True if this peer has an open alert or a DS row. Then the collector needs the pane, process and screen together.
pub(crate) fn needs_read(conn: &Connection, peer_id: &str) -> bool {
    [key_for(peer_id), format!("screen_state.{peer_id}")].iter().any(|key| !matches!(read_row(conn, key), Ok(None)))
}

fn parse(raw: Option<&str>, out: &mut Vec<Next>) -> Saved {
    raw.map_or_else(Saved::default, |raw| {
        serde_json::from_str(raw).unwrap_or_else(|_| {
            out.push(Next::Note("its saved alerts were damaged, so their reminders stopped"));
            Saved::default()
        })
    })
}

/// Use this in the transaction that saves a change to CHECK's row. Send what it returns after the commit.
pub(crate) fn save_change(tx: &Connection, peer_id: &str, input: &Input) -> Result<Vec<Next>> {
    let mut out = Vec::new();
    let (saved, next) = step(parse(read_row(tx, &key_for(peer_id))?.as_deref(), &mut out), input);
    set_meta(tx, &key_for(peer_id), &serde_json::to_string(&saved)?)?;
    out.extend(next);
    Ok(out)
}

/// CHECK's row didn't change. Whatever this returns is saved first, and only if nothing else changed the alerts, or
/// CHECK's row if `row` has its key and value. So two servers, or a restart, can't send the same one twice. A crash
/// between saving and sending loses that one, but not the schedule.
pub(crate) fn save_same(conn: &Connection, peer_id: &str, row: Option<(&str, &str)>, input: &Input) -> Result<Vec<Next>> {
    let raw = read_row(conn, &key_for(peer_id))?;
    let mut out = Vec::new();
    let before = parse(raw.as_deref(), &mut out);
    let damaged = !out.is_empty();
    let (after, next) = step(before.clone(), input);
    if after == before && !damaged {
        return Ok(Vec::new());
    }
    let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
    let same_row = match row {
        Some((key, value)) => read_row(&tx, key)?.as_deref() == Some(value),
        None => true,
    };
    if !same_row || read_row(&tx, &key_for(peer_id))? != raw {
        return Ok(Vec::new());
    }
    set_meta(&tx, &key_for(peer_id), &serde_json::to_string(&after)?)?;
    tx.commit()?;
    out.extend(next);
    Ok(out)
}

/// Save how alert `id`'s first alert (`n` is 0) or reminder `n` went. Results can arrive in any order.
fn save_result(conn: &Connection, peer_id: &str, id: &str, n: u32, result: SendResult) -> Result<()> {
    let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
    let Some(raw) = read_row(&tx, &key_for(peer_id))? else { return Ok(()) };
    let mut saved: Saved = serde_json::from_str(&raw)?;
    let Some(a) = saved.prompt.iter_mut().chain(saved.other.iter_mut())
        .chain(saved.recent.iter_mut().map(|e| &mut e.alert)).find(|a| a.id == id) else { return Ok(()) };
    let sent = if n == 0 {
        Some(&mut a.first)
    } else {
        let back = a.reminder_count.checked_sub(n).map(|b| b as usize + 1);
        back.and_then(|b| a.reminders.len().checked_sub(b)).and_then(|i| a.reminders.get_mut(i))
    };
    let Some(sent) = sent else { return Ok(()) };
    sent.result = result;
    set_meta(&tx, &key_for(peer_id), &serde_json::to_string(&saved)?)?;
    Ok(tx.commit()?)
}

// ---------- Sending ----------

/// The name shown for a coordinator, such as "Claude".
pub fn shown_name(peer_id: &str) -> String {
    let mut chars = peer_id.chars();
    chars.next().map(|c| c.to_uppercase().chain(chars).collect()).unwrap_or_default()
}

/// The push's link (ask #111): this coordinator's alert page. The page opens its newest active alert, or its terminal if
/// it has none. Like every alert link (item #153), it never has an ID, a reason or an option, only the coordinator's name.
pub fn push_link(peer_id: &str) -> String {
    format!("/?inbox=1#alert/{peer_id}")
}

/// Opens this coordinator's terminal, and nothing more. It never has an ID, a reason or an option.
pub fn terminal_link(peer_id: &str) -> String {
    format!("/?inbox=1#terminal/{peer_id}")
}

/// Send what `step` returned, once it's saved. All of the text is fixed, apart from the coordinator's name.
pub(crate) fn act(ws: &Workspace, conn: &Connection, peer_id: &str, next: Vec<Next>) {
    for one in next {
        let (id, n) = match one {
            Next::Note(text) => {
                append_swarm_log(ws, "INFO", "prompt-alert", &format!("'{peer_id}': {text}"));
                continue;
            }
            Next::Remind(id, n) => (id, n),
            Next::Alert(id) => {
                let text = format!("{peer_id} is waiting for you");
                append_swarm_log(ws, "WARN", "peer-asking", &text);
                let _ = crate::db::log_event(conn, "peer.asking", peer_id, &text, None);
                (id, 0)
            }
        };
        let (ws_c, peer) = (ws.clone(), peer_id.to_string());
        push::notify_async_then(
            ws,
            format!("PeerSwarm: {} needs you", shown_name(peer_id)),
            "Open PeerSwarm to see what's waiting.".to_string(),
            push_link(peer_id),
            format!("peerswarm-asking-{peer_id}"),
            None,
            move |summary| {
                let result = SendResult::of(summary);
                // If this can't be saved, the result stays unknown. Nothing is sent again.
                let _ = open_existing_workspace_db(&ws_c).and_then(|conn| save_result(&conn, &peer, &id, n, result));
            },
        );
    }
}

// ---------- Seen ----------

#[derive(Debug, PartialEq, Eq)]
pub enum Seen {
    Saved(i64),
    Already(i64),
    /// Not a retained alert, or the active alert is for a different coordinator or process.
    Changed,
    /// The session ended first, for example because of a Lock.
    SignedOut,
}

/// Stop reminders for this exact alert. It's not an answer, and it doesn't dismiss or change the status. Opening the
/// terminal or using it isn't Seen. The session check and the save are one write transaction, so a Lock that finishes
/// first wins.
///
/// Only a signed-in browser can reach this. But anything running as the same Unix user can still change the database.
pub fn mark_seen(ws: &Workspace, conn: &Connection, peer_id: &str, id: &str, now: i64, signed_in: impl FnOnce(&Connection) -> bool) -> Result<Seen> {
    // Never call tmux while holding the write lock.
    let live = situations::pane_now(ws, conn, peer_id).map(|pane| (pane.pane_id, Process { pid: pane.pid, ticks: pane.start_ticks }));
    let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
    if !signed_in(&tx) {
        return Ok(Seen::SignedOut);
    }
    let Some(Ok(mut saved)) = read_row(&tx, &key_for(peer_id))?.map(|raw| serde_json::from_str::<Saved>(&raw)) else {
        return Ok(Seen::Changed);
    };
    let active = saved.prompt.iter_mut().chain(saved.other.iter_mut()).find(|a| a.id == id);
    let alert = if let Some(alert) = active {
        let Some((pane, process)) = live else { return Ok(Seen::Changed) };
        if !alert.process.same(&process) || alert.ds.as_ref().is_some_and(|by| by.pane != pane) {
            return Ok(Seen::Changed);
        }
        alert
    } else {
        let Some(ended) = saved.recent.iter_mut().find(|e| e.alert.id == id) else { return Ok(Seen::Changed) };
        &mut ended.alert
    };
    if let Some(at) = alert.seen_at {
        return Ok(Seen::Already(at));
    }
    (alert.seen_at, alert.paused, alert.next_text) = (Some(now), None, None);
    set_meta(&tx, &key_for(peer_id), &serde_json::to_string(&saved)?)?;
    tx.commit()?;
    Ok(Seen::Saved(now))
}

pub(crate) fn iso(at: i64) -> Option<String> {
    chrono::DateTime::from_timestamp(at, 0).map(|t| t.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
}

/// A coordinator's current and recent ended paging alerts, available only via the authenticated operator endpoint.
pub(crate) fn alerts_json(ws: &Workspace, conn: &Connection, peer_id: &str) -> Result<serde_json::Value> {
    let saved = parse(read_row(conn, &key_for(peer_id))?.as_deref(), &mut Vec::new());
    let shown = |s: &Sent| serde_json::json!({ "at": iso(s.at), "result": s.result });
    let on = ws.config.alerts.reminders;
    let alerts: Vec<_> = saved.all().map(|(a, ended)| serde_json::json!({
        "id": a.id,
        "source": a.source(),
        "label": a.label(),
        "evidence": a.trigger.as_ref().and_then(|t| t.evidence.as_ref()).map(|e| serde_json::json!({"captured_at": iso(e.captured_at), "screen": e.screen})),
        "active": ended.is_none(),
        "ended_at": ended.and_then(iso),
        "terminal_link": terminal_link(peer_id),
        "first": shown(&a.first),
        "reminder_count": a.reminder_count,
        "reminders": a.reminders.iter().map(shown).collect::<Vec<_>>(),
        "paused": a.paused,
        "next_reminder_at": if on && ended.is_none() && a.seen_at.is_none() && a.paused.is_none() { iso(a.schedule.due) } else { None },
        "seen_at": a.seen_at.and_then(iso),
    })).collect();
    let devices = push::list_subscriptions(conn)?.len();
    Ok(serde_json::json!({ "ok": true, "peer": peer_id, "devices": devices, "alerts": alerts }))
}

/// Summary only; never serialize evidence to the general snapshot, which can be proxied.
pub(crate) fn summary_json(ws: &Workspace, conn: &Connection) -> Vec<serde_json::Value> {
    let mut out = Vec::new();
    for peer in ws.config.peers.keys() {
        let Ok(raw) = read_row(conn, &key_for(peer)) else { continue };
        let saved = parse(raw.as_deref(), &mut Vec::new());
        out.extend(saved.all().map(|(a, ended)| serde_json::json!({
            "peer": peer, "id": a.id, "source": a.source(), "label": a.label(),
            "first_at": iso(a.first.at), "reminder_count": a.reminder_count,
            "paused": a.paused, "seen_at": a.seen_at.and_then(iso),
            "active": ended.is_none(), "ended_at": ended.and_then(iso), "terminal_link": terminal_link(peer),
        })));
    }
    out
}

/// Is this session still active? Used again before an answer is sent, and in the transaction that saves Seen.
pub fn session_is_active(ws: &Workspace, conn: &Connection, token_hash: &str) -> bool {
    push::ensure_operator_keys(ws).is_ok_and(|keys| auth::is_session_hash_active(conn, &keys, token_hash))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db;

    const T: i64 = 1_800_000_000;
    const P: Process = Process { pid: 7, ticks: 70 };
    const NONE: Check = Check::NoPrompt { changed: false };
    const GONE: Check = Check::NoPrompt { changed: true };
    const NEW: Check = Check::Prompt { changed: true };
    const SAME: Check = Check::Prompt { changed: false };

    fn at(check: Check, t: i64) -> Input {
        Input { check, process: Some(P), macs: None, dismissed: false, ds: None, evidence: None, reminders_on: true, now: T + t }
    }
    /// DS said `label` at time `when`. With `matches`, its saved hash is the current screen's.
    fn says(i: Input, label: &str, when: i64, matches: bool) -> Input {
        let needs_person = !matches!(label, "working" | "idle" | "unclear" | "ordinary draft");
        let label = label.trim_start_matches("ordinary ").to_string();
        Input { ds: Some(Ds { label, needs_person, pane: "%1".into(), at: T + when, matches }), ..i }
    }
    fn live() -> PaneId { PaneId { pane_id: "%1".into(), pid: P.pid, start_ticks: P.ticks } }

    /// The same checks, with every DS result saved by the real screen check code and read back. Only the saved time is
    /// set to the one each check needs. Checks with no DS result get a real `absent` row ("failed" or "outdated"), as
    /// new as it can be, so only its result can make it no evidence.
    fn with_real_rows(inputs: &[Input], rows: &std::collections::HashMap<&'static str, String>, absent: &str) -> Vec<Input> {
        inputs.iter().map(|i| {
            let kind = match &i.ds { None => absent, Some(d) if d.label == "draft" && d.needs_person => "nudge", Some(d) => d.label.as_str() };
            let mut row: ScreenState = serde_json::from_str(&rows[kind]).unwrap();
            row.checked_at = iso(i.ds.as_ref().map_or(i.now, |d| d.at)).unwrap();
            let hash = if i.ds.as_ref().is_some_and(|d| !d.matches) { "0".repeat(64) } else { row.screen_hash.clone().unwrap() };
            let ds = evidence(serde_json::from_str(&serde_json::to_string(&row).unwrap()).unwrap(), &live(), Some(&hash));
            assert_eq!(ds, i.ds, "a real {kind} row must read the same as the made-up one");
            Input { ds, ..i.clone() }
        }).collect()
    }

    fn run_from(mut s: Saved, inputs: &[Input]) -> (Saved, Vec<Next>) {
        let mut all = Vec::new();
        for i in inputs {
            // Saved and read again each time, as a restart would.
            let (next, out) = step(s, i);
            s = serde_json::from_str(&serde_json::to_string(&next).unwrap()).unwrap();
            all.extend(out);
        }
        (s, all)
    }
    fn run(inputs: &[Input]) -> (Saved, Vec<Next>) { run_from(Saved::default(), inputs) }
    fn alerts(out: &[Next]) -> usize { out.iter().filter(|n| matches!(n, Next::Alert(_))).count() }
    fn reminders(out: &[Next]) -> usize { out.iter().filter(|n| matches!(n, Next::Remind(..))).count() }
    fn open(s: &Saved) -> String {
        let one = |a: &Option<Alert>| match a { None => "-".into(), Some(a) => a.ds.as_ref().map_or("CHECK".into(), |by| by.label.clone()) };
        format!("{} {}", one(&s.prompt), one(&s.other))
    }

    /// The approved state table. Each row: its number and why, the checks, all first alerts sent, and what's open
    /// after ("prompt other": CHECK, a DS label, or - for none). It runs with made-up results, and again with real
    /// rows.
    #[test]
    fn check_and_deepseek_make_one_alert_for_each_situation() {
        let q = |i, label, when| says(i, label, when, false);
        let m = |i, label, when| says(i, label, when, true);
        let dismissed = |i: Input| Input { dismissed: true, ..i };
        let other_process = |i: Input| Input { process: Some(Process { pid: 8, ticks: 80 }), ..i };
        let rows: Vec<(&str, Vec<Input>, usize, &str)> = vec![
            ("1 CHECK only", vec![at(NEW, 0), at(SAME, 3)], 1, "CHECK -"),
            ("2 DS first, then CHECK", vec![q(at(NONE, 0), "approval", 0), q(at(NEW, 3), "approval", 0), at(SAME, 6)], 1, "CHECK -"),
            ("2 DS's question is CHECK's approval", vec![q(at(NONE, 0), "question", 0), q(at(NEW, 3), "question", 0)], 1, "CHECK -"),
            ("3 DS first, but its result is old", vec![q(at(NONE, 0), "approval", 0), q(at(NEW, 40), "approval", 0)], 2, "CHECK -"),
            ("4 CHECK first, then DS", vec![at(NEW, 0), q(at(SAME, 12), "approval", 10), q(at(SAME, 15), "trust", 14)], 1, "CHECK -"),
            ("5 DS failing, off or missing", vec![at(NEW, 0), at(SAME, 5), at(SAME, 5000)], 1, "CHECK -"),
            ("6 DS says working, but CHECK sees a prompt", vec![at(NEW, 0), m(at(SAME, 12), "working", 10), q(at(SAME, 15), "idle", 14)], 1, "CHECK -"),
            ("6 they disagree: DS says quota", vec![at(NEW, 0), m(at(SAME, 12), "quota", 10)], 1, "CHECK -"),
            ("7 a different prompt", vec![at(NEW, 0), at(NEW, 3)], 2, "CHECK -"),
            ("8 CHECK loses it, but DS matches the screen now", vec![at(NEW, 0), m(at(SAME, 12), "approval", 10), m(at(GONE, 15), "approval", 10), m(at(NONE, 900), "approval", 10)], 1, "approval -"),
            ("9 CHECK clears, then an old DS result arrives", vec![at(NEW, 0), at(GONE, 15), q(at(NONE, 16), "approval", 14), q(at(NONE, 19), "approval", 14)], 1, "- -"),
            ("9 a result from an earlier second, but it matches now", vec![at(NEW, 0), at(GONE, 15), m(at(NONE, 16), "approval", 14)], 2, "approval -"),
            ("9 a result from a later second", vec![at(NEW, 0), at(GONE, 15), q(at(NONE, 17), "approval", 16)], 2, "approval -"),
            ("9 DS's result isn't newer than the clear: the same second", vec![at(NEW, 0), at(GONE, 15), q(at(NONE, 16), "approval", 15)], 1, "- -"),
            ("9 DS's result was fresh, but doesn't match now", vec![at(NEW, 0), q(at(SAME, 12), "approval", 10), q(at(GONE, 15), "approval", 10)], 1, "- -"),
            ("9 the same second, but it matches now", vec![at(NEW, 0), at(GONE, 15), m(at(NONE, 16), "approval", 15)], 2, "approval -"),
            ("10 DS only, many checks", vec![q(at(NONE, 1), "trust", 0), q(at(NONE, 4), "trust", 0), q(at(NONE, 40), "question", 39)], 1, "question -"),
            ("11 another situation", vec![q(at(NONE, 1), "login", 0), q(at(NONE, 40), "login", 39)], 1, "- login"),
            ("11 a different label is a new alert (known limit)", vec![q(at(NONE, 1), "quota", 0), q(at(NONE, 40), "usage", 39), q(at(NONE, 80), "quota", 79)], 3, "- quota"),
            ("12 quota, then approval", vec![q(at(NONE, 1), "quota", 0), q(at(NONE, 40), "approval", 39)], 2, "approval -"),
            ("12 approval, then quota", vec![q(at(NONE, 1), "approval", 0), q(at(NONE, 40), "quota", 39)], 2, "- quota"),
            ("13 DS can't start or replace one while CHECK sees a prompt", vec![q(at(NONE, 1), "quota", 0), at(NEW, 30), q(at(SAME, 40), "login", 39), q(at(SAME, 80), "error", 79)], 2, "CHECK quota"),
            ("14 CHECK can't end quota", vec![q(at(NONE, 1), "quota", 0), at(NEW, 30), at(GONE, 60)], 2, "- quota"),
            ("15 DS's approval ends its quota", vec![q(at(NONE, 1), "quota", 0), at(NEW, 30), q(at(SAME, 40), "approval", 39)], 2, "CHECK -"),
            ("16 DS says it's working", vec![q(at(NONE, 1), "error", 0), q(at(NONE, 40), "working", 39)], 1, "- -"),
            ("16 DS-only approval, then idle", vec![q(at(NONE, 1), "approval", 0), q(at(NONE, 40), "idle", 39)], 1, "- -"),
            ("16 our unsent nudge, then its text is gone", vec![m(at(NONE, 1), "draft", 0), q(at(NONE, 40), "idle", 39)], 1, "- -"),
            ("16 our unsent nudge, then an ordinary draft", vec![m(at(NONE, 1), "draft", 0), q(at(NONE, 40), "ordinary draft", 39)], 1, "- -"),
            ("16 an ordinary draft never alerts", vec![m(at(NONE, 1), "ordinary draft", 0)], 0, "- -"),
            ("16 our unsent nudge, with a later failed check", vec![m(at(NONE, 1), "draft", 0), at(NONE, 40)], 1, "- draft"),
            ("16 our unsent nudge, found by code while model calls fail or wait", vec![q(at(NONE, 1), "draft", 0), at(NONE, 40), at(NONE, 600), at(NONE, 1700)], 1, "- draft"),
            ("16 our unsent nudge still on the screen after an hour", vec![m(at(NONE, 1), "draft", 0), at(NONE, 1000), m(at(NONE, 1700), "draft", 0), at(NONE, 3400)], 1, "- draft"),
            ("16 our unsent nudge, not confirmed for 30 minutes", vec![q(at(NONE, 1), "draft", 0), at(NONE, 1801)], 1, "- -"),
            ("16 our unsent nudge, then a prompt", vec![m(at(NONE, 1), "draft", 0), at(NEW, 10), q(at(SAME, 40), "approval", 39)], 2, "CHECK -"),
            ("17 unclear changes nothing", vec![q(at(NONE, 1), "error", 0), m(at(NONE, 40), "unclear", 39), m(at(NONE, 1790), "unclear", 1789)], 1, "- error"),
            ("17 unclear doesn't confirm it", vec![q(at(NONE, 1), "error", 0), m(at(NONE, 1801), "unclear", 1800)], 1, "- -"),
            ("18 an outdated result can't end an alert", vec![q(at(NONE, 1), "crash", 0), q(at(NONE, 100), "idle", 60)], 1, "- crash"),
            ("18 a future-dated result isn't evidence", vec![q(at(NONE, 1), "crash", 0), q(at(NONE, 10), "idle", 500)], 1, "- crash"),
            ("18 a late, older result doesn't count", vec![q(at(NONE, 1), "quota", 0), q(at(NONE, 21), "approval", 20), q(at(NONE, 24), "quota", 10)], 2, "approval -"),
            ("18 a late, older result that matches the screen does", vec![q(at(NONE, 1), "quota", 0), q(at(NONE, 21), "approval", 20), m(at(NONE, 24), "quota", 10)], 3, "- quota"),
            ("18 two different results in the same second", vec![q(at(NONE, 1), "quota", 0), q(at(NONE, 2), "idle", 0)], 1, "- quota"),
            ("19 not confirmed for 30 minutes", vec![q(at(NONE, 1), "login", 0), at(NONE, 1800), at(NONE, 1801)], 1, "- -"),
            ("19 found again later: a new alert", vec![q(at(NONE, 1), "login", 0), at(NONE, 1801), q(at(NONE, 1900), "login", 1899)], 2, "- login"),
            ("19 a matching screen keeps it open overnight", vec![m(at(NONE, 1), "login", 0), m(at(NONE, 1700), "login", 0), m(at(NONE, 3400), "login", 0), m(at(NONE, 5000), "login", 0)], 1, "- login"),
            ("19 the clock goes back: still at most 30 minutes", vec![q(at(NONE, 9000), "login", 9000), at(NONE, 0), at(NONE, 1799), at(NONE, 1800)], 1, "- -"),
            ("20 can't read the screen: kept, then ended after 30 minutes", vec![q(at(NONE, 1), "quota", 0), at(Check::CannotRead, 5), at(Check::CannotRead, 1801)], 1, "- -"),
            ("20 a CHECK prompt stays open when it can't be read", vec![at(NEW, 0), m(at(Check::CannotRead, 90_000), "idle", 90_000)], 1, "CHECK -"),
            ("21 a new process ends DS's alert", vec![q(at(NONE, 1), "login", 0), other_process(at(NONE, 5))], 1, "- -"),
            ("21 a new process with the same prompt", vec![at(NEW, 0), other_process(at(NEW, 5))], 2, "CHECK -"),
            ("22 the clock goes back: new results still count", vec![at(NEW, 9000), at(GONE, 9003), at(NONE, 5), q(at(NONE, 10), "login", 9)], 2, "- login"),
            ("22 a result from before the first check after that doesn't", vec![at(NEW, 9000), at(GONE, 9003), q(at(NONE, 10), "login", 9)], 1, "- -"),
            ("23 dismissed: no alert, and DS can't start one", vec![dismissed(at(NEW, 0)), m(dismissed(at(SAME, 12)), "approval", 10), m(at(SAME, 40), "approval", 10)], 0, "- -"),
            ("24 another status is dismissed: DS still alerts", vec![q(dismissed(at(NONE, 1)), "quota", 0)], 1, "- quota"),
        ];
        let real: std::collections::HashMap<&'static str, String> = situations::STATES.into_iter().chain(["nudge", "failed", "outdated"])
            .map(|kind| (kind, db::get_meta(&situations::tests::real_row(&live(), kind).2, "screen_state.claude").unwrap())).collect();
        let mut wrong = Vec::new();
        for (why, inputs, sent, left) in &rows {
            let saved = ["failed", "outdated"].map(|absent| (absent, with_real_rows(inputs, &real, absent)));
            for (source, inputs) in std::iter::once(("made up", inputs)).chain(saved.iter().map(|(absent, i)| (*absent, i))) {
                let (s, out) = run(inputs);
                if (alerts(&out), open(&s).as_str()) != (*sent, *left) {
                    wrong.push(format!("{why} ({source}): {} alerts and {:?}, not {sent} and {left:?}", alerts(&out), open(&s)));
                }
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
        for n in 1..=24 {
            assert!(rows.iter().any(|r| r.0.split(' ').next() == Some(&n.to_string())), "row {n} has no test");
        }

        // Row 25: a DS-only alert reminds only on a pass where current evidence confirms it. Each row: the checks, the
        // times of all reminders (both alerts), what's open after, and why the DS alert's reminders are paused.
        let no_reason = serde_json::Value::Null;
        let reason = |name: &str| serde_json::json!(name);
        let mut row_25: Vec<(String, Vec<Input>, Vec<i64>, &str, serde_json::Value)> = Vec::new();
        for (label, left) in [("quota", "- quota"), ("approval", "approval -")] {
            let mut add = |why: &str, inputs, times: &[i64], why_paused: &serde_json::Value| {
                row_25.push((format!("25 {label}: {why}"), inputs, times.to_vec(), left, why_paused.clone()));
            };
            let start = || m(at(NONE, 1), label, 0);
            let stuck = |t| m(at(NONE, t), label, 0);
            add("the screen changed, with no new result", vec![start(), at(NONE, 130), at(NONE, 700)], &[], &reason("unconfirmed"));
            add("the screen changed, and its old ok row is still saved", vec![start(), q(at(NONE, 130), label, 0), q(at(NONE, 700), label, 0)], &[], &reason("unconfirmed"));
            add("the same stuck screen, even if DS is slow or failing", vec![start(), stuck(130), stuck(700)], &[130, 700], &no_reason);
            add("it comes back: one late reminder, then the usual times",
                vec![start(), at(NONE, 130), at(NONE, 700), stuck(900), stuck(903), stuck(1798), stuck(1801)], &[900, 1801], &no_reason);
            add("a changed screen that's confirmed again", vec![start(), at(NONE, 124), q(at(NONE, 130), label, 127), at(NONE, 170)], &[130], &reason("unconfirmed"));
            add("unclear doesn't confirm it", vec![start(), m(at(NONE, 130), "unclear", 129)], &[], &reason("unconfirmed"));
            add("not due yet, and not confirmed", vec![start(), at(NONE, 30)], &[], &reason("unconfirmed"));
            add("can't read the screen comes first", vec![start(), at(Check::CannotRead, 130)], &[], &reason("cannot_read"));
            add("the clock goes forward, and it's confirmed: one late reminder", vec![start(), stuck(90_000), stuck(90_003)], &[90_000], &no_reason);
            add("the clock goes back, and it isn't confirmed", vec![m(at(NONE, 9000), label, 9000), at(NONE, 10), at(NONE, 135)], &[], &reason("unconfirmed"));
        }
        let mut add = |why: &str, inputs, times: &[i64], left, why_paused: &serde_json::Value| {
            row_25.push((format!("25 {why}"), inputs, times.to_vec(), left, why_paused.clone()));
        };
        let quota = |i, t| m(at(i, t), "quota", 0);
        add("CHECK's approval doesn't need DS", vec![at(NEW, 0), at(SAME, 130), at(SAME, 700)], &[130, 700], "CHECK -", &no_reason);
        add("nor does one that DS started", vec![q(at(NONE, 1), "approval", 0), q(at(NEW, 3), "approval", 0), at(SAME, 130)], &[130], "CHECK -", &no_reason);
        add("CHECK loses it, DS keeps it, then nothing confirms it",
            vec![at(NEW, 0), m(at(GONE, 15), "approval", 10), at(NONE, 130)], &[], "approval -", &reason("unconfirmed"));
        // Both reasons apply: unconfirmed comes first. A confirmed one only waits. (CHECK's own reminders are at 130.)
        add("unconfirmed comes before waiting", vec![quota(NONE, 1), at(NEW, 2), at(SAME, 130)], &[130], "CHECK quota", &reason("unconfirmed"));
        add("confirmed, but waiting", vec![quota(NONE, 1), at(NEW, 2), quota(SAME, 130)], &[130], "CHECK quota", &reason("waiting"));
        // These passes have the time of an earlier confirmation, but nothing confirms the alert now. Its reminder is
        // due, because it was waiting. Only CHECK's own reminder is sent.
        add("the same second as an earlier confirmation", vec![quota(NONE, 1), at(NEW, 2), quota(SAME, 700), at(GONE, 700)], &[700], "- quota", &reason("unconfirmed"));
        add("the clock goes back to before a confirmation", vec![quota(NONE, 1), at(NEW, 2), quota(SAME, 700), at(GONE, 650)], &[700], "- quota", &reason("unconfirmed"));
        let mut wrong = Vec::new();
        for (why, inputs, times, left, why_paused) in &row_25 {
            let saved = ["failed", "outdated"].map(|absent| (absent, with_real_rows(inputs, &real, absent)));
            for (source, inputs) in std::iter::once(("made up", inputs)).chain(saved.iter().map(|(absent, i)| (*absent, i))) {
                let (mut s, mut sent) = (Saved::default(), Vec::new());
                for i in inputs {
                    let (next, out) = run_from(s, std::slice::from_ref(i)); // saved and read again, as after a restart
                    sent.extend(out.iter().filter(|n| matches!(n, Next::Remind(..))).map(|_| i.now - T));
                    s = next;
                }
                let ds = s.other.as_ref().or(s.prompt.as_ref()).unwrap();
                let got = (&sent, open(&s), serde_json::to_value(ds.paused).unwrap());
                if got != (times, left.to_string(), why_paused.clone()) {
                    wrong.push(format!("{why} ({source}): {got:?}, not {times:?}, {left:?} and {why_paused}"));
                }
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// Row 25 with the real code at every step: it saves the rows, reads them, matches the hash, saves the alert and
    /// answers the endpoint. Only the passes' times are made up.
    #[test]
    fn a_ds_alert_reminds_only_while_its_real_row_matches_the_screen() {
        for (kind, slot) in [("quota", "other"), ("approval", "prompt")] {
            for case in ["changed", "unchanged"] {
                let (_tmp, ws, conn, look) = situations::tests::real_row(&live(), kind);
                let row = || situations::load_screen_state(&conn, "claude").unwrap().unwrap();
                let start = chrono::DateTime::parse_from_rfc3339(&row().checked_at).unwrap().timestamp();
                let mut seen = (live(), look);
                // One pass at `t` seconds. Returns what it would send.
                let pass = |seen: &(PaneId, tmux::PaneLook), t: i64| {
                    let ds = read_ds(&ws, &conn, "claude", Some(seen));
                    let input = Input { ds, now: start + t, ..at(NONE, 0) };
                    save_same(&conn, "claude", None, &input).unwrap()
                };
                let times = |seen: &(PaneId, tmux::PaneLook), list: &[i64]| list.iter().copied()
                    .filter(|t| reminders(&pass(seen, *t)) == 1).collect::<Vec<i64>>();
                // The alert, the reason and the next reminder that the endpoint shows.
                let shown = || {
                    let v = alerts_json(&ws, &conn, "claude").unwrap();
                    assert_eq!(v["alerts"].as_array().unwrap().len(), 1, "{kind} {case}");
                    (v["alerts"][0]["id"].clone(), v["alerts"][0]["paused"].clone(), v["alerts"][0]["next_reminder_at"].is_string())
                };
                assert_eq!(alerts(&pass(&seen, 1)), 1, "{kind} {case}");
                let saved: serde_json::Value = serde_json::from_str(&db::get_meta(&conn, "prompt_alert.claude").unwrap()).unwrap();
                assert_eq!(saved[slot]["ds"]["label"], kind);
                let id = shown().0;
                let working = (id.clone(), serde_json::Value::Null, true);
                let paused = (id.clone(), serde_json::json!("unconfirmed"), false);
                assert_eq!(shown(), working);
                if case == "unchanged" {
                    // DS fails on the same stuck screen. Its good row stays, and still matches.
                    situations::tests::real_check_again(&ws, &conn, &live(), &seen.1, None);
                    assert_eq!(row().result, "ok");
                    assert_eq!(times(&seen, &[60, 130, 400, 700]), [130, 700], "{kind}: a real stuck screen keeps its reminders");
                    assert_eq!(shown(), working);
                    continue;
                }
                // It's fixed, so the screen changes. At first the old good row is still saved, then the real code marks it
                // outdated. There's never a new result.
                let stuck = seen.1.screen.rows[0].clone();
                seen.1.screen.rows[0] = "  Example work".into();
                assert_eq!(row().result, "ok");
                assert_eq!(times(&seen, &[60, 130, 400]), [0i64; 0], "{kind}: the 2-minute reminder");
                assert_eq!(shown(), paused);
                situations::tests::real_look(&ws, &conn, &live(), &seen.1);
                assert_eq!(row().result, "outdated");
                assert_eq!(times(&seen, &[700]), [0i64; 0], "{kind}: the 10-minute reminder");
                assert_eq!(shown(), paused);
                // The same screen is back, but it's only outdated. A new good result confirms it: one late reminder.
                seen.1.screen.rows[0] = stuck;
                assert_eq!(times(&seen, &[800]), [0i64; 0]);
                situations::tests::real_check_again(&ws, &conn, &live(), &seen.1, Some(kind));
                assert_eq!(times(&seen, &[900, 903, 1700, 1801, 1804]), [900, 1801], "{kind}: one late, then the usual time");
                assert_eq!(shown(), working);
            }
        }
    }

    #[test]
    fn seen_never_hides_a_prompt_that_check_finds_and_two_alerts_take_turns() {
        // Seen on DS's alert, then CHECK sees a prompt: a new alert with a new ID.
        let (mut s, _) = run(&[says(at(NONE, 1), "approval", 0, true)]);
        let old = s.prompt.as_mut().map(|a| { a.seen_at = Some(T); a.id.clone() }).unwrap();
        let (s, out) = run_from(s, &[says(at(NEW, 5), "approval", 0, true)]);
        assert!(alerts(&out) == 1 && s.prompt.as_ref().is_some_and(|a| a.id != old && a.seen_at.is_none()));
        // Joining keeps the ID and the schedule.
        let (first, _) = run(&[says(at(NONE, 1), "approval", 0, false)]);
        let (joined, out) = run_from(first.clone(), &[says(at(NEW, 5), "approval", 0, false)]);
        let (a, b) = (first.prompt.unwrap(), joined.prompt.unwrap());
        assert!(out.is_empty() && (a.id, a.schedule) == (b.id, b.schedule));
        // Seen on CHECK's prompt, which goes away while DS still sees one: a new alert, not the seen one.
        let (mut s, _) = run(&[at(NEW, 0)]);
        s.prompt.as_mut().unwrap().seen_at = Some(T);
        let (s, out) = run_from(s, &[says(at(GONE, 12), "approval", 10, true)]);
        assert!(alerts(&out) == 1 && s.prompt.unwrap().seen_at.is_none());
        // While a prompt alert is open, the other one waits. Then it sends one late reminder.
        let (mut s, _) = run(&[says(at(NONE, 1), "quota", 0, false), at(NEW, 2)]);
        let quota = |i| says(i, "quota", 0, true);
        let (both, out) = run_from(s.clone(), &[quota(at(SAME, 130)), quota(at(SAME, 700))]);
        assert_eq!((reminders(&out), both.other.as_ref().unwrap().paused), (2, Some(Paused::Waiting)));
        assert_eq!(reminders(&run_from(both, &[quota(at(GONE, 701)), quota(at(NONE, 702))]).1), 1);
        // If the prompt is seen or dismissed, the other one doesn't wait.
        let quiet = Input { dismissed: true, ..quota(at(SAME, 130)) };
        let (d, out) = run_from(s.clone(), &[quiet]);
        assert_eq!((reminders(&out), d.prompt.unwrap().paused), (1, Some(Paused::Dismissed)));
        s.prompt.as_mut().unwrap().seen_at = Some(T);
        assert_eq!(reminders(&run_from(s, &[quota(at(SAME, 130))]).1), 1);
    }

    #[test]
    fn only_the_exact_shared_row_is_evidence() {
        let hash = "ab".repeat(32);
        let row = serde_json::json!({"v": 1, "result": "ok", "state": "quota", "needs_person": true, "pane_id": "%1", "pid": 7,
            "start_ticks": 70, "screen_hash": hash, "checked_at": "2026-12-01T00:00:00Z"});
        let from = |raw: &str, live: &PaneId, current: Option<&str>| serde_json::from_str(raw).ok().and_then(|row| evidence(row, live, current));
        let read = |v: &serde_json::Value, current: Option<&str>| from(&v.to_string(), &live(), current);
        let ok = read(&row, Some(&hash)).unwrap();
        assert_eq!((ok.label.as_str(), ok.needs_person, ok.matches, ok.at), ("quota", true, true, 1_796_083_200));
        assert!(!read(&row, None).unwrap().matches, "a missing hash never matches");
        assert!(!read(&row, Some(&"cd".repeat(32))).unwrap().matches);
        let changed = |key: &str, value: serde_json::Value| { let mut v = row.clone(); v[key] = value; v };
        for key in ["v", "result", "state", "needs_person", "pane_id", "pid", "start_ticks", "screen_hash", "checked_at"] {
            let mut missing = row.clone();
            missing.as_object_mut().unwrap().remove(key);
            assert!(read(&missing, Some(&hash)).is_none(), "no {key}");
            assert!(read(&changed(key, serde_json::Value::Null), Some(&hash)).is_none(), "{key} is null");
            assert!(read(&changed(key, serde_json::json!([])), Some(&hash)).is_none(), "{key} is a list");
        }
        for (key, value) in [("v", "2"), ("result", "\"failed\""), ("result", "\"outdated\""), ("state", "\"Quota\""), ("pane_id", "\"%2\""), ("pid", "8"),
            ("start_ticks", "71"), ("start_ticks", "0"), ("screen_hash", "\"AB\""), ("checked_at", "\"today\""), ("extra", "1")] {
            assert!(read(&changed(key, serde_json::from_str(value).unwrap()), Some(&hash)).is_none(), "{key}={value}");
        }
        // The same row format, whether code or the model found it. Only `needs_person` makes a draft an alert.
        let nudge = read(&changed("state", "draft".into()), Some(&hash)).unwrap();
        assert!(nudge.label == "draft" && nudge.needs_person && nudge.matches);
        let mut ordinary = changed("state", "draft".into());
        ordinary["needs_person"] = false.into();
        assert!(!read(&ordinary, Some(&hash)).unwrap().needs_person);
        for label in ["working", "idle", "unclear"] {
            assert!(!read(&changed("state", label.into()), None).unwrap().needs_person, "{label}");
        }
        for raw in ["", "{", "null", "[]"] { assert!(from(raw, &live(), Some(&hash)).is_none(), "{raw}"); }
        assert!(from(&row.to_string(), &PaneId { start_ticks: 0, ..live() }, Some(&hash)).is_none(), "the live start time can't be read");
    }

    /// Rows saved by the real code, read through the real hash, key and switch.
    #[test]
    fn real_rows_match_only_their_own_screen_and_the_switch_ignores_an_old_one() {
        for kind in ["nudge", "quota", "idle"] {
            let (_tmp, mut ws, conn, look) = situations::tests::real_row(&live(), kind);
            let label = if kind == "nudge" { "draft" } else { kind };
            let mut at = (live(), look);
            let read = |ws: &Workspace, at: &(PaneId, tmux::PaneLook)| read_ds(ws, &conn, "claude", Some(at));
            let ok = read(&ws, &at).unwrap();
            assert!(ok.label == label && ok.matches && ok.needs_person == (kind != "idle"), "{kind}");
            at.1.screen.cursor_x += 1;
            assert!(read(&ws, &at).unwrap().matches, "{kind}: the cursor isn't in the hash");
            at.1.screen.rows[0].push_str(" changed");
            assert!(!read(&ws, &at).unwrap().matches, "{kind}: another screen");
            at.1.screen.rows[0] = at.1.screen.rows[0].replace(" changed", "");
            at.1.screen.cols += 1;
            assert!(!read(&ws, &at).unwrap().matches, "{kind}: another size");
            at.1.screen.cols -= 1;
            assert!(read(&ws, &at).unwrap().matches, "{kind}");
            assert_eq!(read_ds(&ws, &conn, "claude", None), None, "{kind}: no certain read");
            for other in [PaneId { pid: 8, ..live() }, PaneId { start_ticks: 71, ..live() }, PaneId { pane_id: "%2".into(), ..live() }] {
                assert_eq!(read(&ws, &(other, situations::tests::real_row(&live(), kind).3)), None, "{kind}: another pane or process");
            }
            // Off: the same good row, still saved and still matching, is ignored.
            ws.config.alerts.screen_check = false;
            assert_eq!(read(&ws, &at), None, "{kind}: off");
            assert!(db::get_meta(&conn, "screen_state.claude").unwrap().contains(r#""result":"ok""#));
        }
        for kind in ["failed", "outdated"] {
            let (_tmp, ws, conn, look) = situations::tests::real_row(&live(), kind);
            assert!(situations::load_screen_state(&conn, "claude").unwrap().unwrap().result == kind);
            assert_eq!(read_ds(&ws, &conn, "claude", Some(&(live(), look))), None, "{kind}");
        }
    }

    #[test]
    fn trigger_evidence_is_redacted_and_immutable_even_after_end() {
        let (_tmp, ws, conn, mut look) = situations::tests::real_row(&live(), "usage");
        // A fake credential in a complete captured screen, not a host credential.
        let secret = format!("ghp_{}", "QZxj7KVw".repeat(5));
        look.screen.rows[0] = format!("  Usage screen {secret}");
        look.with_history = look.screen.rows.join("\n");
        look.joined = look.with_history.clone();
        let joined = look.joined.clone();
        let pair = (live(), look);
        let mut input = says(at(NONE, 0), "usage", 0, true);
        input.evidence = capture_evidence(&ws, &joined, Some(&pair), &input);
        let evidence = input.evidence.clone().expect("complete redacted screen");
        assert!(evidence.screen.contains("  Usage screen") && !evidence.screen.contains("QZxj7KVw"));
        assert!(evidence.screen.contains('\n'));
        // Fresh DS usage still pages as before. A mismatch can still page, but cannot claim matching evidence.
        assert_eq!(alerts(&run(&[says(at(NONE, 0), "usage", 0, false)]).1), 1);
        let mismatch = says(at(NONE, 0), "usage", 0, false);
        assert!(capture_evidence(&ws, &joined, Some(&pair), &mismatch).is_none());
        assert!(capture_evidence(&ws, "different CHECK screen", Some(&pair), &at(NEW, 0)).is_none());
        assert!(capture_evidence(&ws, &joined, Some(&pair), &at(NEW, 0)).is_some());

        assert_eq!(alerts(&save_same(&conn, "claude", None, &input).unwrap()), 1);
        let detail = alerts_json(&ws, &conn, "claude").unwrap();
        let id = detail["alerts"][0]["id"].as_str().unwrap();
        assert_eq!(detail["alerts"][0]["source"], "ds");
        assert_eq!(detail["alerts"][0]["label"], "usage");
        assert_eq!(detail["alerts"][0]["evidence"]["screen"], evidence.screen);
        let summary = summary_json(&ws, &conn);
        let summary = summary.iter().find(|a| a["id"] == id).unwrap();
        assert_eq!(summary["active"], true);
        assert!(summary.get("evidence").is_none() && !summary.to_string().contains("Usage screen"));

        save_same(&conn, "claude", None, &says(at(NONE, 1), "working", 1, true)).unwrap();
        save_result(&conn, "claude", id, 0, SendResult::Accepted).unwrap();
        let ended = alerts_json(&ws, &conn, "claude").unwrap();
        assert_eq!(ended["alerts"][0]["active"], false);
        assert_eq!(ended["alerts"][0]["ended_at"], iso(T + 1).unwrap());
        assert_eq!(ended["alerts"][0]["evidence"], detail["alerts"][0]["evidence"]);
        assert_eq!(ended["alerts"][0]["first"]["result"], "accepted");
        assert!(ended["alerts"][0]["next_reminder_at"].is_null());
        assert_eq!(mark_seen(&ws, &conn, "claude", id, T + 2, |_| false).unwrap(), Seen::SignedOut);
        assert_eq!(mark_seen(&ws, &conn, "claude", id, T + 2, |_| true).unwrap(), Seen::Saved(T + 2));
        assert_eq!(mark_seen(&ws, &conn, "claude", id, T + 3, |_| true).unwrap(), Seen::Already(T + 2));
    }

    #[test]
    fn archive_is_bounded_and_old_alert_rows_remain_readable() {
        let (mut s, _) = run(&[at(NEW, 0)]);
        let first = s.prompt.as_ref().unwrap().id.clone();
        let mut old_json = serde_json::to_value(&s).unwrap();
        old_json.as_object_mut().unwrap().remove("recent");
        old_json["prompt"].as_object_mut().unwrap().remove("trigger");
        let old: Saved = serde_json::from_value(old_json).unwrap();
        assert!(old.recent.is_empty() && old.prompt.unwrap().trigger.is_none());
        for i in 1..=RECENT + 1 {
            let (next, out) = run_from(s, &[at(GONE, i as i64 * 2), at(NEW, i as i64 * 2 + 1)]);
            assert_eq!(alerts(&out), 1);
            s = next;
        }
        assert_eq!(s.recent.len(), RECENT);
        assert!(!s.all().any(|(a, _)| a.id == first));
        assert_eq!(s.all().filter(|(_, end)| end.is_none()).count(), 1);
    }

    #[test]
    fn reminder_times_survive_lateness_and_clock_changes() {
        // Checked every 3 seconds, as the server does.
        let mut s = Schedule::start(T);
        let sent: Vec<i64> = (0..4 * 3600).step_by(3).filter(|t| s.step(T + t)).collect();
        assert_eq!(sent, [120, 600, 1800, 5400, 9000, 12600]);
        // Down for a while: one late reminder, then the normal times again.
        for (up_again, next) in [(130, 600), (700, 1800), (1799, 1800), (2000, 5400), (5400 + 3 * 3600 + 5, 5400 + 4 * 3600)] {
            let mut s = Schedule::start(T);
            assert!(s.step(T + up_again) && !s.step(T + up_again), "exactly one at {up_again}");
            assert_eq!(s.due, T + next, "after {up_again}");
        }
        // The clock goes back: never further away than the normal wait. It goes forward a long way: one reminder.
        let mut s = Schedule::start(T);
        assert!(!s.step(T - 86_400) && s.due == T - 86_400 + 120);
        let far = T + 86_400 * 400;
        assert!(s.step(far) && !s.step(far) && (1..=3600).contains(&(s.due - far)));
        for (slot, due) in [(i64::MIN, i64::MIN), (i64::MAX, i64::MAX), (i64::MAX, 0), (-5, T)] {
            Schedule { slot, due }.step(T); // Damaged numbers never panic
        }
        // Only the latest times are kept, but all of them are counted.
        let hours: Vec<Input> = std::iter::once(at(NEW, 0)).chain((1..=40).map(|h| at(SAME, h * 3600))).collect();
        let a = run(&hours).0.prompt.unwrap();
        assert_eq!((a.reminder_count, a.reminders.len(), a.reminders[0].at), (40, KEPT, T + 31 * 3600));
        let off = Input { reminders_on: false, ..at(SAME, 99_999) };
        assert_eq!(reminders(&run(&[at(NEW, 0), off]).1), 0);
    }

    fn macs(key: &str, row: &str, text: Option<(&str, &str)>) -> Option<Macs> {
        Some(Macs { key_id: key.into(), row: row.into(), text: text.map(|(m, p)| Text { mac: m.into(), place: p.into() }) })
    }

    #[test]
    fn the_same_reason_rule_and_key_changes() {
        let see = |m: Option<Macs>| Input { macs: m, ..at(SAME, 1) };
        let text = |t| macs("k1", "r", Some((t, "%0 80x50")));
        let mut seen = run(&[Input { macs: text("A"), ..at(NEW, 0) }]).0;
        let id = seen.prompt.as_mut().map(|a| { a.seen_at = Some(T); a.id.clone() }).unwrap();
        let check = |inputs: &[Option<Macs>]| {
            let inputs: Vec<Input> = inputs.iter().cloned().map(see).collect();
            let (s, out) = run_from(seen.clone(), &inputs);
            (alerts(&out), s.prompt.is_some_and(|a| a.id == id && a.seen_at == Some(T)))
        };
        let kept = (0, true);
        assert_eq!(check(&[text("A"), text("A")]), kept);
        assert_eq!(check(&[text("B"), text("B"), text("B")]), (1, false), "a new prompt, with a new ID");
        assert_eq!(check(&[text("B"), text("A"), text("B")]), kept, "a flicker");
        assert_eq!(check(&[text("B"), text("C"), text("D")]), kept, "it keeps changing");
        assert_eq!(check(&[text("B"), macs("k1", "r", None), text("B")]), kept, "can't be read in between");
        assert_eq!(check(&[text("B"), None, text("B")]), kept, "no key in between");
        let wide = |t| macs("k1", "r", Some((t, "%0 100x30")));
        assert_eq!(check(&[text("B"), wide("B"), wide("B"), wide("B")]), kept, "a new size starts the comparison again");
        assert_eq!(check(&[macs("k2", "r2", Some(("B", "%0 80x50"))), macs("k2", "r2", Some(("B", "%0 80x50")))]), kept, "a new key");
        assert_eq!(check(&[macs("k1", "other", Some(("A", "%0 80x50")))]), (0, false), "saved for another reason: ended");
        let unread = Input { macs: text("B"), ..at(SAME, 1) };
        let (s, out) = run_from(seen.clone(), &[unread.clone(), at(Check::CannotRead, 2), unread]);
        assert!(alerts(&out) == 0 && s.prompt.unwrap().id == id, "an unreadable check in between");
        // Without a key at first, the first HMAC only starts the comparison. Reminders still work.
        let (s, out) = run(&[at(NEW, 0), see(text("A")), Input { now: T + 130, ..see(text("A")) }]);
        assert!(alerts(&out) == 1 && reminders(&out) == 1 && s.prompt.unwrap().macs == text("A"));
    }

    #[test]
    fn the_push_opens_the_alert_page_by_name_only_and_the_terminal_link_stays() {
        // Ask #111: tapping the push opens the coordinator's alert page. Item #153: no link has an ID, a reason or an option.
        assert_eq!(push_link("claude"), "/?inbox=1#alert/claude");
        assert_eq!(terminal_link("claude"), "/?inbox=1#terminal/claude");
        let (mut saved, _) = run(&[at(NEW, 0)]);
        let alert = saved.prompt.as_mut().unwrap();
        alert.id = "a-1234".into();
        for link in [push_link("claude"), terminal_link("claude")] {
            assert!(!link.contains(&alert.id) && link.matches('/').count() == 2, "only the name: {link}");
            assert!(!link.contains(alert.label()) && !link.contains(alert.source()), "no reason: {link}");
        }
    }
}
