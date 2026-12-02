//! The full-screen terminal that the operator controls from the dashboard (item #161).
//!
//! - **Only the operator's own request presses a key.** Nothing here runs by itself.
//! - Reading and control both need a signed-in session. The operator token alone is not enough.
//! - Screen text and typed text are never saved or logged. Events have only the peer, why control
//!   ended, how many key actions there were and which options were picked.
//! - While someone has control, PeerSwarm does not type into that peer. One `schema_meta` row per
//!   peer (the lease) says so to every process. `tmux::try_peer_input_lock` checks it, and a lease
//!   starts only under that same lock, so none can start while something automatic is typing.

use crate::auth::{self, AuthError, CallerAuth};
use crate::config::Workspace;
use crate::db::{self, log_event};
use crate::proc_util::{is_process_alive, read_proc_stat};
use crate::situations::{known_options, KnownOption, Screen, StepAction, StepKey};
use crate::tmux::{self, PaneProcess};
use anyhow::{bail, Result};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Mutex, MutexGuard, OnceLock};
use std::time::{Duration, Instant};

/// The page renews every 5 s, so a closed page, a lost connection or a crash frees the peer in 15 s.
const LEASE_MS: i64 = 15_000;
/// Control also ends this long after the last key, so an open page that nobody uses never holds up
/// mail for long. It leaves time to stop and read in the middle of a message.
const IDLE_MS: i64 = 120_000;
/// After the operator's last text, normal nudges wait this long unless Enter has sent it. A nudge
/// types text and Enter, so it would send a draft they left.
const DRAFT_MS: i64 = 10 * 60_000;
/// The one option whose Enter sends a draft that is all PeerSwarm's own text.
const NUDGE_OPTION: &str = "send-nudge";
/// How long a request waits for something automatic to finish typing. The page can ask again.
const LOCK_WAIT: Duration = Duration::from_secs(3);
/// How long each step of an option may take to show its expected screen.
const STEP_WAIT: Duration = Duration::from_millis(1500);
const MAX_STEPS: usize = 12;

pub(crate) const MAX_BODY: usize = 16 * 1024;
const MAX_KEYS: usize = 64;
const MAX_TEXT_BYTES: usize = 2000;
/// For each control, in any 10 seconds.
const MAX_REQUESTS: u32 = 300;
const MAX_TEXT_BYTES_IN_WINDOW: usize = 8000;
const RATE_WINDOW: Duration = Duration::from_secs(10);

// ---------------------------------------------------------------------------
// The lease: one saved row per peer
// ---------------------------------------------------------------------------

#[derive(Serialize, Deserialize)]
struct Lease {
    /// Says which control this is. It can't be used to control anything.
    tag: String,
    /// The session's ID for display (not its cookie): a lease ends when its session does.
    session: String,
    /// In `boot_ms` time. After control ends, this says when.
    until: i64,
    /// Text that the operator may not have sent. It outlives their control and a server restart.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    draft: Option<Draft>,
}

/// Only a time and where it was typed, never the text. A new process doesn't have the old draft.
#[derive(Clone, Serialize, Deserialize)]
struct Draft {
    /// In `boot_ms` time.
    until: i64,
    pane: String,
    pid: i64,
    start_ticks: i64,
}

fn lease_key(peer: &str) -> String {
    format!("terminal_control.{peer}")
}

/// Milliseconds since this host started. Every process sees the same value, and it never goes back
/// when someone changes the clock.
pub(crate) fn boot_ms() -> i64 {
    let mut t = libc::timespec { tv_sec: 0, tv_nsec: 0 };
    // SAFETY: `t` is a valid timespec for the whole call, which only writes to it.
    unsafe { libc::clock_gettime(libc::CLOCK_BOOTTIME, &mut t) };
    t.tv_sec as i64 * 1000 + t.tv_nsec as i64 / 1_000_000
}

fn read_row(conn: &Connection, peer: &str) -> rusqlite::Result<Option<Lease>> {
    let row: Option<String> = conn
        .query_row("SELECT value FROM schema_meta WHERE key = ?1", params![lease_key(peer)], |r| r.get(0))
        .optional()?;
    Ok(row.and_then(|v| serde_json::from_str::<Lease>(&v).ok()))
}

/// The saved lease. A row that isn't a lease, or has a time no lease could have (such as from
/// before a restart of this host), counts as none. So nothing can hold a peer forever.
fn read_lease(conn: &Connection, peer: &str) -> rusqlite::Result<Option<Lease>> {
    Ok(read_row(conn, peer)?.filter(|l| l.until <= boot_ms() + LEASE_MS))
}

/// The saved draft, if its time hasn't passed. A time that no draft could have counts as none too.
fn read_draft(conn: &Connection, peer: &str) -> rusqlite::Result<Option<Draft>> {
    let now = boot_ms();
    Ok(read_row(conn, peer)?.and_then(|l| l.draft).filter(|d| d.until > now && d.until <= now + DRAFT_MS))
}

fn save_draft(conn: &Connection, peer: &str, draft: Option<Draft>) -> Result<()> {
    let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
    let Some(lease) = read_row(&tx, peer)? else { bail!("there is no lease to save it with") };
    save_lease(&tx, peer, &Lease { draft, ..lease })?;
    tx.commit()?;
    Ok(())
}

/// For normal nudges, under the input lock and before they look at the screen. It says what the
/// server sent, and doesn't look for a draft on the screen. An error means it cannot be known.
pub(crate) fn may_have_unsent_text(ws: &Workspace, conn: &Connection, peer: &str) -> Result<bool> {
    let Some(d) = read_draft(conn, peer)? else { return Ok(false) };
    Ok(match find_pane(ws, peer) {
        Ok(now) => now.has_draft(&d),
        Err(_) => is_process_alive(d.pid, d.start_ticks),
    })
}

fn lease_active(conn: &Connection, lease: &Lease) -> rusqlite::Result<bool> {
    if lease.until <= boot_ms() {
        return Ok(false);
    }
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM operator_sessions WHERE id = ?1 AND revoked_at IS NULL)",
        params![lease.session],
        |r| r.get(0),
    )
}

fn active_lease(conn: &Connection, peer: &str) -> rusqlite::Result<Option<Lease>> {
    Ok(match read_lease(conn, peer)? {
        Some(l) if lease_active(conn, &l)? => Some(l),
        _ => None,
    })
}

/// The one check before automatic typing. Ask it only while holding the peer's input lock, or to
/// stop early. An error means it cannot be known, so do not type now.
pub(crate) fn operator_has_control(conn: &Connection, peer: &str) -> Result<bool> {
    Ok(active_lease(conn, peer)?.is_some())
}

/// Has someone had control at any time since `since` (from `boot_ms`)? They may have left a draft
/// or an approval open, even if their control has ended.
pub(crate) fn operator_had_control_since(conn: &Connection, peer: &str, since: i64) -> Result<bool> {
    Ok(read_lease(conn, peer)?.is_some_and(|l| l.until > since))
}

fn save_lease(conn: &Connection, peer: &str, lease: &Lease) -> Result<()> {
    db::set_meta(conn, &lease_key(peer), &serde_json::to_string(lease)?)
}

/// Extend this control's lease. False if it has ended, is someone else's or has been idle too long:
/// an ended lease never starts again, so this needs no input lock.
fn renew_lease(conn: &Connection, peer: &str, tag: &str, last_key: i64) -> Result<bool> {
    let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
    let Some(lease) = active_lease(&tx, peer)?.filter(|l| l.tag == tag) else {
        return Ok(false);
    };
    let until = (boot_ms() + LEASE_MS).min(last_key + IDLE_MS);
    if until <= boot_ms() {
        return Ok(false);
    }
    save_lease(&tx, peer, &Lease { until, ..lease })?;
    tx.commit()?;
    Ok(true)
}

// ---------------------------------------------------------------------------
// Controls: server memory only, so a server restart ends them all
// ---------------------------------------------------------------------------

struct Control {
    id: String,
    tag: String,
    session_hash: String,
    /// The exact pane and process it was taken for.
    pane: String,
    /// The highest request number used. A number is used once, even if its request was refused.
    last_seq: u64,
    /// One request at a time.
    in_use: bool,
    last_key: i64,
    key_actions: usize,
    options: Vec<String>,
    window: Instant,
    requests: u32,
    text_bytes: usize,
}

type Controls = HashMap<(PathBuf, String), Control>;

fn controls() -> MutexGuard<'static, Controls> {
    static CONTROLS: OnceLock<Mutex<Controls>> = OnceLock::new();
    CONTROLS.get_or_init(Default::default).lock().unwrap_or_else(|e| e.into_inner())
}

fn slot(ws: &Workspace, peer: &str) -> (PathBuf, String) {
    (ws.db_path.clone(), peer.to_string())
}

fn random_id() -> String {
    format!("{:032x}", rand::random::<u128>())
}

fn control_tag(id: &str) -> String {
    auth::sha256_hex(id.as_bytes())[..12].to_string()
}

/// Hash with a key that lasts as long as this server. So a page can compare the result, but can't
/// learn anything from it, and nothing from before a restart still matches.
fn run_hash(parts: &[&str]) -> String {
    static KEY: OnceLock<[u8; 32]> = OnceLock::new();
    let mut data = KEY.get_or_init(rand::random).to_vec();
    for part in parts {
        data.extend_from_slice(&(part.len() as u64).to_be_bytes());
        data.extend_from_slice(part.as_bytes());
    }
    auth::sha256_hex(&data)
}

fn log_end(conn: &Connection, peer: &str, c: &Control, why: &str) {
    let _ = log_event(
        conn,
        "terminal.control_end",
        "operator",
        &format!("Control of {peer}'s terminal ended ({why}; key actions: {})", c.key_actions),
        Some(&json!({ "peer_id": peer, "result": why, "key_actions": c.key_actions, "options": c.options })),
    );
}

/// Log the end of controls that nobody closed. The collector calls this. The lease has already
/// ended by itself, so nothing waits for it.
pub(crate) fn log_expired_controls(ws: &Workspace, conn: &Connection) {
    let mut ended = Vec::new();
    {
        let mut all = controls();
        let keys: Vec<_> = all.keys().filter(|k| k.0 == ws.db_path).cloned().collect();
        for key in keys {
            let tag = &all[&key].tag;
            let gone = active_lease(conn, &key.1).is_ok_and(|l| l.is_none_or(|l| &l.tag != tag));
            if gone && !all[&key].in_use {
                ended.extend(all.remove(&key).map(|c| (key.1, c)));
            }
        }
    }
    for (peer, c) in ended {
        log_end(conn, &peer, &c, "expired, signed out or taken by another server");
    }
}

// ---------------------------------------------------------------------------
// The pane and its screen
// ---------------------------------------------------------------------------

/// One exact pane, process, and resolved target identity. The process ID can be used again later,
/// so its start time counts too; session/window/ownership tags are re-checked atomically in tmux
/// before sending any input (#145 I3).
#[derive(Clone, PartialEq, Eq)]
struct LivePane {
    id: String,
    pid: i64,
    start_ticks: i64,
    session_name: String,
    window_name: Option<String>,
    owner_tag: String,
    managed_tag: String,
}

impl LivePane {
    fn pane_identity(&self) -> tmux::PaneIdentity {
        tmux::PaneIdentity {
            id: self.id.clone(),
            session_name: self.session_name.clone(),
            window_name: self.window_name.clone(),
            owner_tag: self.owner_tag.clone(),
            managed_tag: self.managed_tag.clone(),
        }
    }
    /// What the page gets instead: the same only for this peer, pane and process, on this server.
    fn opaque(&self, peer: &str) -> String {
        run_hash(&[
            "pane",
            peer,
            &self.id,
            &self.pid.to_string(),
            &self.start_ticks.to_string(),
            &self.session_name,
            self.window_name.as_deref().unwrap_or(""),
            &self.owner_tag,
            &self.managed_tag,
        ])
    }
    fn has_draft(&self, d: &Draft) -> bool {
        self.id == d.pane && self.pid == d.pid && self.start_ticks == d.start_ticks
    }
    fn same_process(&self) -> bool {
        read_proc_stat(self.pid).is_some_and(|s| s.start_ticks == self.start_ticks)
    }
    /// Atomic tmux format conditions verifying that this `%pane_id` still belongs to the exact
    /// resolved session, window (if `windows` layout), and ownership/managed tags, using tmux
    /// format literal escaping so session names with commas/braces/hashes remain controllable (#145 I3/R4 I4).
    fn target_guard_conditions(&self) -> Option<Vec<String>> {
        self.pane_identity().format_conditions()
    }
}

fn conflict(code: &'static str, message: impl Into<String>) -> AuthError {
    AuthError::new(409, code, message)
}

fn internal(what: &'static str) -> AuthError {
    AuthError::new(500, "internal_error", what)
}

/// The peer's one pane, resolved by `#145`'s workspace-scoped exact session/window/ownership-tag finder.
/// Never relies on tmux's prefix/active-window fallback, ignores foreign-tagged panes, refuses
/// untagged user panes left behind in any marked container (#145 I4/I9), and fails closed on ambiguity.
fn find_pane(ws: &Workspace, peer: &str) -> std::result::Result<LivePane, AuthError> {
    let target = ws.tmux_target_for(peer);
    let (expected_session, expected_window) = ws.tmux_session_for(peer);
    let pane = match tmux::resolve_exact_pane_for_workspace(ws, &target) {
        Ok(tmux::ExactPaneLookup::Found(pane)) => pane,
        Ok(tmux::ExactPaneLookup::NotFound) => {
            return Err(conflict("no_pane", format!("{peer}'s terminal isn't running.")));
        }
        Ok(tmux::ExactPaneLookup::Ambiguous(_)) => {
            return Err(conflict(
                "unclear_pane",
                format!("{peer} has more than one tmux window or pane, so PeerSwarm can't tell which one to show."),
            ));
        }
        Err(_) => return Err(internal("tmux could not be started")),
    };
    let start_ticks = read_proc_stat(pane.pid).map_or(0, |s| s.start_ticks);
    Ok(LivePane {
        id: pane.pane_id,
        pid: pane.pid,
        start_ticks,
        session_name: expected_session,
        window_name: expected_window,
        owner_tag: pane.owner_tag,
        managed_tag: pane.managed_tag,
    })
}

struct Look {
    /// Rows as tmux drew them, with colours and all their spaces. One row per line.
    ansi: String,
    screen: Screen,
    cursor_on: bool,
    dead: bool,
    /// tmux's mode ("copy-mode"), or empty. Keys then go to tmux, not to the CLI. `ansi` is still
    /// the CLI's own screen, because tmux 3.6 can't give the scrolled view.
    mode: String,
    /// The window sends input to all its panes, or the pane's input is off.
    input_unsafe: bool,
    /// Changes if anything above does, the cursor too.
    hash: String,
}

/// The pane's state and its exact visible rows, from one tmux call, so they always match. None if
/// the pane, target identity, or process changed, or tmux didn't give a full answer.
fn look(pane: &LivePane, peer: &str) -> Result<Option<Look>> {
    let out = tmux::tmux_cmd(&[
        "display-message", "-p", "-t", &pane.id,
        "#{pane_id} #{pane_pid} #{pane_dead} #{pane_synchronized} #{pane_input_off} #{pane_width} #{pane_height} #{cursor_x} #{cursor_y} #{cursor_flag} #{pane_in_mode} #{pane_mode}\x1f#{session_name}\x1f#{window_name}\x1f#{@peerswarm_target}\x1f#{@peerswarm_managed_target}",
        ";", "capture-pane", "-e", "-p", "-N", "-t", &pane.id,
    ])?;
    if !out.status.success() {
        return Ok(None);
    }
    let text = String::from_utf8_lossy(&out.stdout);
    let Some((header, ansi)) = text.split_once('\n') else { return Ok(None) };
    let hdr_parts: Vec<&str> = header.splitn(5, '\x1f').collect();
    if hdr_parts.len() != 5 {
        return Ok(None);
    }
    let (state, sess_name, win_name, owner_tag, managed_tag) =
        (hdr_parts[0], hdr_parts[1], hdr_parts[2], hdr_parts[3], hdr_parts[4]);
    if sess_name != pane.session_name
        || pane.window_name.as_deref().is_some_and(|w| w != win_name)
        || owner_tag != pane.owner_tag
        || managed_tag != pane.managed_tag
    {
        return Ok(None);
    }
    let f: Vec<&str> = state.split(' ').collect();
    if f.len() < 11 || f[0] != pane.id || f[1] != pane.pid.to_string() {
        return Ok(None);
    }
    let dead = f[2] != "0";
    if !dead && !pane.same_process() {
        return Ok(None);
    }
    let n = |i: usize| f[i].parse::<u16>().ok();
    let (Some(cols), Some(height), Some(cursor_x), Some(cursor_y)) = (n(5), n(6), n(7), n(8)) else {
        return Ok(None);
    };
    let ansi = ansi.strip_suffix('\n').unwrap_or(ansi).to_string();
    // \x0e and \x0f only switch tmux's line-drawing characters on and off.
    let rows: Vec<String> = ansi
        .split('\n')
        .map(|row| tmux::strip_ansi(row).replace(['\x0e', '\x0f'], "").trim_end_matches(' ').to_string())
        .collect();
    if rows.len() != height as usize {
        return Ok(None);
    }
    let in_mode = f[10] != "0";
    let mode = if in_mode { f.get(11).filter(|m| !m.is_empty()).unwrap_or(&"mode").to_string() } else { String::new() };
    let hash = run_hash(&["screen", &pane.opaque(peer), state, &ansi]);
    Ok(Some(Look {
        ansi,
        screen: Screen { rows, cols, height, cursor_x, cursor_y, copy_mode: in_mode },
        cursor_on: f[9] != "0",
        dead,
        mode,
        input_unsafe: f[3] != "0" || f[4] != "0",
        hash,
    }))
}

// ---------------------------------------------------------------------------
// Keys
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct KeyInput {
    /// Typed exactly as it is.
    text: Option<String>,
    /// A name from `named_key`, or one character with Ctrl or Alt.
    key: Option<String>,
    #[serde(default)]
    ctrl: bool,
    #[serde(default)]
    alt: bool,
    #[serde(default)]
    shift: bool,
}

/// tmux's name for a key, and whether tmux also sends it correctly with any of Ctrl, Alt and Shift.
fn named_key(name: &str) -> Option<(&'static str, bool)> {
    Some(match name {
        "enter" => ("Enter", false),
        "tab" => ("Tab", false),
        "escape" => ("Escape", false),
        "backspace" => ("BSpace", false),
        "delete" => ("DC", true),
        "up" => ("Up", true),
        "down" => ("Down", true),
        "left" => ("Left", true),
        "right" => ("Right", true),
        "home" => ("Home", true),
        "end" => ("End", true),
        "pageup" => ("PPage", true),
        "pagedown" => ("NPage", true),
        "f1" => ("F1", true),
        "f2" => ("F2", true),
        "f3" => ("F3", true),
        "f4" => ("F4", true),
        "f5" => ("F5", true),
        "f6" => ("F6", true),
        "f7" => ("F7", true),
        "f8" => ("F8", true),
        "f9" => ("F9", true),
        "f10" => ("F10", true),
        "f11" => ("F11", true),
        "f12" => ("F12", true),
        _ => return None,
    })
}

/// What one key needs tmux to send. Only these two forms exist, so nothing in a request can become
/// part of a tmux command: the name comes from `named_key`, and everything else is bytes in hex.
#[derive(Debug, PartialEq)]
enum Send {
    Named(String),
    Bytes(Vec<u8>),
}

/// Only combinations that tmux 3.6 sends correctly with its default `extended-keys off`, as tested
/// with a program that prints what it receives. Never guess the others: tmux turns Ctrl+Enter and
/// Shift+Enter into Enter, Ctrl+! into 1 and Ctrl+3 into Escape. It types the name "C-Escape" as text.
fn key_to_send(k: &KeyInput) -> std::result::Result<Send, AuthError> {
    let bad = |m: &str| AuthError::new(400, "bad_key", m);
    let cannot = || AuthError::new(400, "unsupported_key", "tmux can't send that key combination correctly, so nothing was sent.");
    match (&k.text, &k.key) {
        (Some(text), None) if !k.ctrl && !k.alt && !k.shift => {
            if text.is_empty() || text.len() > MAX_TEXT_BYTES {
                return Err(bad("The text is empty or too long, so nothing was sent."));
            }
            if text.chars().any(|c| c.is_control() || matches!(c, '\u{2028}' | '\u{2029}')) {
                return Err(bad("Text can't have new lines or control characters. Nothing was sent."));
            }
            Ok(Send::Bytes(text.clone().into_bytes()))
        }
        (None, Some(key)) => {
            if let Some((name, any_modifier)) = named_key(key) {
                if any_modifier {
                    let m = format!("{}{}{}", if k.ctrl { "C-" } else { "" }, if k.alt { "M-" } else { "" }, if k.shift { "S-" } else { "" });
                    return Ok(Send::Named(format!("{m}{name}")));
                }
                return match (k.ctrl, k.alt, k.shift, name) {
                    (false, false, false, _) => Ok(Send::Named(name.to_string())),
                    (false, false, true, "Tab") => Ok(Send::Named("BTab".to_string())),
                    (false, true, false, _) => Ok(Send::Named(format!("M-{name}"))),
                    _ => Err(cannot()),
                };
            }
            // One character. The page sends "A" for Shift+a, so Shift never changes it here.
            let &[c] = key.as_bytes() else { return Err(bad("Unknown key. Nothing was sent.")) };
            if !(c == b' ' || c.is_ascii_graphic()) || !(k.ctrl || k.alt) {
                return Err(bad("Unknown key. Nothing was sent."));
            }
            let byte = match (k.ctrl, c) {
                (false, c) => c,
                (true, b'a'..=b'z' | b'A'..=b'Z' | b'@' | b'[' | b'\\' | b']' | b'^' | b'_') => c & 0x1f,
                (true, b' ') => 0,
                (true, b'/') => 0x1f,
                (true, b'?') => 0x7f,
                _ => return Err(cannot()),
            };
            Ok(Send::Bytes(if k.alt { vec![0x1b, byte] } else { vec![byte] }))
        }
        _ => Err(bad("Each key needs either text or a key. Nothing was sent.")),
    }
}

fn send_command(pane: &LivePane, send: &Send) -> String {
    match send {
        Send::Named(name) => format!("send-keys -t {} {name}", pane.id),
        Send::Bytes(bytes) => {
            let hex: Vec<String> = bytes.iter().map(|b| format!("{b:02x}")).collect();
            format!("send-keys -t {} -H {}", pane.id, hex.join(" "))
        }
    }
}

enum Pressed {
    Sent,
    /// Nothing was sent, and why.
    Refused(&'static str),
    /// It may have been sent. Never try again.
    Unknown,
}

/// One tmux command checks the pane, target session/window/ownership tags (#145 I3), and process,
/// then runs `commands`. Nothing can come between.
/// `commands` has only fixed words, `send_command`'s names and hex, and a pane ID that `find_pane` checked.
fn press(pane: &LivePane, commands: &str, in_copy_mode: bool) -> Pressed {
    if !tmux::is_tmux_pane_id(&pane.id) || !pane.same_process() {
        return Pressed::Refused("changed");
    }
    let Some(target_conds) = pane.target_guard_conditions() else {
        return Pressed::Refused("changed");
    };
    let identity = target_conds
        .into_iter()
        .reduce(|a, b| format!("#{{&&:{a},{b}}}"))
        .expect("non-empty target conditions");
    let mode = if in_copy_mode {
        "#{||:#{==:#{pane_mode},copy-mode},#{==:#{pane_mode},view-mode}}"
    } else {
        "#{==:#{pane_in_mode}#{pane_synchronized}#{pane_input_off},000}"
    };
    #[cfg(test)]
    TEST_BEFORE_PRESS.with(|f| f.borrow().iter().for_each(|f| f()));
    let ready = format!(
        "#{{&&:{identity},#{{&&:{mode},#{{==:#{{pane_dead}} #{{pane_pid}},0 {}}}}}}}",
        pane.pid
    );
    let out = tmux::tmux_cmd(&[
        "if-shell", "-F", "-t", &pane.id, &ready,
        &format!("{commands} ; display-message -p sent"),
        &format!(
            "display-message -p -t {} 'refused\x1f#{{pane_dead}}\x1f#{{pane_pid}}\x1f#{{pane_in_mode}}\x1f#{{pane_id}}\x1f#{{session_name}}\x1f#{{window_name}}\x1f#{{@peerswarm_target}}\x1f#{{@peerswarm_managed_target}}'",
            pane.id
        ),
    ]);
    #[cfg(test)]
    if TEST_LOSE_RESULT.with(std::cell::Cell::get) {
        return Pressed::Unknown;
    }
    let Ok(out) = out else { return Pressed::Unknown };
    if !out.status.success() {
        return Pressed::Unknown;
    }
    let said = String::from_utf8_lossy(&out.stdout);
    let trimmed = said.trim_end_matches(&['\r', '\n'][..]);
    if trimmed == "sent" {
        return Pressed::Sent;
    }
    let parts: Vec<&str> = trimmed.split('\x1f').collect();
    if parts.first().copied() != Some("refused") {
        return Pressed::Unknown;
    }
    if parts.len() == 9 {
        let same_identity = pane.pane_identity().matches_observed(parts[4], parts[5], parts[6], parts[7], parts[8]);
        let same_live_pid = parts[1] == "0" && parts[2] == pane.pid.to_string();
        if same_identity && same_live_pid {
            return if parts[3] == "1" && !in_copy_mode {
                Pressed::Refused("copy_mode")
            } else {
                Pressed::Refused("not_ready")
            };
        }
    }
    Pressed::Refused("changed")
}

fn refused(why: &str) -> AuthError {
    match why {
        "copy_mode" => conflict("copy_mode", "tmux is in copy mode, so nothing was sent. Leave copy mode first."),
        "not_ready" => conflict("not_ready", "This terminal can't take keys right now, so nothing was sent."),
        _ => conflict("pane_changed", "The terminal restarted or changed, so nothing was sent. Check the screen, then take control again."),
    }
}

// ---------------------------------------------------------------------------
// Requests
// ---------------------------------------------------------------------------

type Reply = std::result::Result<Value, AuthError>;

/// The signed-in session behind a request. A token alone, or a session without the header, is refused.
pub(crate) struct Operator {
    session_hash: String,
    session_id: String,
}

impl Operator {
    pub(crate) fn from(caller: &CallerAuth, has_session_header: bool) -> std::result::Result<Self, AuthError> {
        let (Some(session), Some(hash)) = (&caller.session, &caller.session_token_hash) else {
            return Err(AuthError::new(401, "session_required", "Sign in on this device to use the terminal."));
        };
        if !has_session_header {
            return Err(AuthError::new(403, "session_header_required", "missing required X-PeerSwarm-Session: 1 header"));
        }
        Ok(Self { session_hash: hash.clone(), session_id: session.id.clone() })
    }

    fn still_active(&self, ws: &Workspace, conn: &Connection) -> std::result::Result<(), AuthError> {
        let keys = crate::push::ensure_operator_keys(ws).map_err(|_| internal("failed loading operator keys"))?;
        if auth::is_session_hash_active(conn, &keys, &self.session_hash) {
            Ok(())
        } else {
            Err(AuthError::new(401, "auth_required", "This device was signed out, so nothing was sent."))
        }
    }
}

fn check_peer<'a>(ws: &'a Workspace, peer: &str) -> std::result::Result<&'a str, AuthError> {
    ws.config.peers.get(peer).map(|p| p.cli.as_str()).ok_or_else(|| AuthError::new(404, "not_found", "unknown peer"))
}

/// Keys are sent as soon as this lock is free. It waits a short time, but never interrupts anything.
fn wait_for_lock(ws: &Workspace, peer: &str) -> std::result::Result<tmux::PeerInputGuard, AuthError> {
    let started = Instant::now();
    loop {
        match tmux::try_raw_peer_input_lock(ws, peer) {
            Ok(Some(lock)) => return Ok(lock),
            Ok(None) if started.elapsed() < LOCK_WAIT => std::thread::sleep(Duration::from_millis(50)),
            Ok(None) => return Err(conflict("peerswarm_typing", "PeerSwarm is typing here, so nothing was sent.")),
            Err(_) => return Err(internal("the input lock could not be used, so nothing was sent")),
        }
    }
}

/// `GET /api/terminal/screen?peer=<id>&have=<hash>`. Looking never takes control.
pub(crate) fn screen(ws: &Workspace, conn: &Connection, _who: &Operator, peer: &str, have: &str) -> Reply {
    let cli = check_peer(ws, peer)?;
    let pane = find_pane(ws, peer)?;
    let seen = look(&pane, peer)
        .map_err(|_| internal("tmux could not be read"))?
        .ok_or_else(|| conflict("pane_changed", "The terminal changed while it was being read. Trying again."))?;
    let control = match active_lease(conn, peer) {
        Ok(lease) => json!({ "known": true, "tag": lease.map(|l| l.tag) }),
        Err(_) => json!({ "known": false, "tag": null }),
    };
    let mut v = json!({
        "peer": peer,
        "cli": cli,
        "control_on": ws.config.terminal.control,
        "pane": pane.opaque(peer),
        "hash": seen.hash,
        "cols": seen.screen.cols,
        "height": seen.screen.height,
        "cursor": { "x": seen.screen.cursor_x, "y": seen.screen.cursor_y, "on": seen.cursor_on },
        "mode": seen.mode,
        "dead": seen.dead,
        "input_unsafe": seen.input_unsafe,
        "control": control,
        "unsent_text": read_draft(conn, peer).is_ok_and(|d| d.is_some_and(|d| pane.has_draft(&d))),
    });
    if have != seen.hash {
        let options: Vec<Value> = if ws.config.terminal.control && can_offer(&seen) {
            options_for(peer, cli, &seen.screen).iter().map(|o| json!({ "id": o.id, "label": o.label })).collect()
        } else {
            Vec::new()
        };
        v["ansi"] = json!(seen.ansi);
        v["options"] = json!(options);
    }
    Ok(v)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ControlRequest {
    peer: String,
    #[serde(default)]
    pane: String,
    /// "take", "keep" or "end".
    action: String,
    #[serde(default)]
    control: String,
    /// The operator chose to take control from another device.
    #[serde(default)]
    from_other: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct KeysRequest {
    peer: String,
    pane: String,
    control: String,
    seq: u64,
    #[serde(default)]
    keys: Vec<KeyInput>,
    /// Leave tmux's copy mode instead. It works only there.
    #[serde(default)]
    leave_copy_mode: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OptionRequest {
    peer: String,
    pane: String,
    control: String,
    seq: u64,
    option: String,
    /// The exact screen that the operator saw.
    hash: String,
}

/// `POST /api/terminal/{control,keys,option}`.
pub(crate) fn post(ws: &Workspace, conn: &Connection, who: &Operator, path: &str, body: &[u8]) -> Reply {
    fn parse<'a, T: Deserialize<'a>>(body: &'a [u8]) -> std::result::Result<T, AuthError> {
        // The parser's own message can quote what was typed, so it isn't used.
        serde_json::from_slice(body).map_err(|_| AuthError::new(400, "bad_request", "The request isn't valid, so nothing was sent."))
    }
    if body.len() > MAX_BODY {
        return Err(AuthError::new(413, "too_large", "The request is too large, so nothing was sent."));
    }
    match path {
        "/api/terminal/control" => {
            let r: ControlRequest = parse(body)?;
            check_peer(ws, &r.peer)?;
            match r.action.as_str() {
                "take" => take(ws, conn, who, &r),
                "keep" => keep(ws, conn, who, &r),
                "end" => end(ws, conn, who, &r),
                _ => Err(AuthError::new(400, "bad_request", "unknown action")),
            }
        }
        "/api/terminal/keys" => keys(ws, conn, who, parse(body)?),
        "/api/terminal/option" => option(ws, conn, who, parse(body)?),
        _ => Err(AuthError::new(404, "not_found", "unknown terminal request")),
    }
}

fn check_switch(ws: &Workspace) -> std::result::Result<(), AuthError> {
    if ws.config.terminal.control {
        Ok(())
    } else {
        Err(AuthError::new(403, "control_off", "Terminal control is switched off, so nothing was sent."))
    }
}

fn check_pane(ws: &Workspace, peer: &str, opaque: &str) -> std::result::Result<LivePane, AuthError> {
    let pane = find_pane(ws, peer)?;
    if !is_process_alive(pane.pid, pane.start_ticks) || pane.start_ticks == 0 || pane.opaque(peer) != opaque {
        return Err(refused("changed"));
    }
    Ok(pane)
}

fn take(ws: &Workspace, conn: &Connection, who: &Operator, r: &ControlRequest) -> Reply {
    check_switch(ws)?;
    let _lock = wait_for_lock(ws, &r.peer)?;
    who.still_active(ws, conn)?;
    check_pane(ws, &r.peer, &r.pane)?;
    let id = random_id();
    let tag = control_tag(&id);
    let save = || -> Result<bool> {
        let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
        if !r.from_other && active_lease(&tx, &r.peer)?.is_some_and(|l| l.session != who.session_id) {
            return Ok(false);
        }
        let draft = read_row(&tx, &r.peer)?.and_then(|l| l.draft); // it may still be there
        save_lease(&tx, &r.peer, &Lease { tag: tag.clone(), session: who.session_id.clone(), until: boot_ms() + LEASE_MS, draft })?;
        tx.commit()?;
        Ok(true)
    };
    match save() {
        Ok(true) => {}
        Ok(false) => return Err(conflict("other_device", "Another device has control.")),
        Err(_) => return Err(internal("control could not be saved, so nothing was sent")),
    }
    let old = controls().insert(
        slot(ws, &r.peer),
        Control {
            id: id.clone(),
            tag: tag.clone(),
            session_hash: who.session_hash.clone(),
            pane: r.pane.clone(),
            last_seq: 0,
            in_use: false,
            last_key: boot_ms(),
            key_actions: 0,
            options: Vec::new(),
            window: Instant::now(),
            requests: 0,
            text_bytes: 0,
        },
    );
    if let Some(old) = old {
        log_end(conn, &r.peer, &old, "taken again or by another device");
    }
    let _ = log_event(
        conn,
        "terminal.control_start",
        "operator",
        &format!("The operator took control of {}'s terminal", r.peer),
        Some(&json!({ "peer_id": r.peer })),
    );
    Ok(json!({ "control": id, "tag": tag }))
}

fn control_ended() -> AuthError {
    conflict("control_ended", "Your control has ended, so nothing was sent.")
}

fn is_mine(c: &Control, who: &Operator, id: &str) -> bool {
    auth::ct_eq(c.id.as_bytes(), id.as_bytes()) && auth::ct_eq(c.session_hash.as_bytes(), who.session_hash.as_bytes())
}

/// Keeps control while the dialog is open and visible. It doesn't count as using it.
fn keep(ws: &Workspace, conn: &Connection, who: &Operator, r: &ControlRequest) -> Reply {
    check_switch(ws)?;
    who.still_active(ws, conn)?;
    let (tag, last_key) = match controls().get(&slot(ws, &r.peer)) {
        Some(c) if is_mine(c, who, &r.control) => (c.tag.clone(), c.last_key),
        _ => return Err(control_ended()),
    };
    match renew_lease(conn, &r.peer, &tag, last_key) {
        Ok(true) => Ok(json!({ "ok": true })),
        Ok(false) => Err(control_ended()),
        Err(_) => Err(internal("control could not be renewed")),
    }
}

fn end(ws: &Workspace, conn: &Connection, who: &Operator, r: &ControlRequest) -> Reply {
    let mine = {
        let mut all = controls();
        let key = slot(ws, &r.peer);
        if all.get(&key).is_some_and(|c| is_mine(c, who, &r.control)) { all.remove(&key) } else { None }
    };
    if let Some(c) = mine {
        let save = || -> Result<()> {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            if let Some(lease) = read_lease(&tx, &r.peer)?.filter(|l| l.tag == c.tag) {
                let until = lease.until.min(boot_ms());
                save_lease(&tx, &r.peer, &Lease { until, ..lease })?; // it stays, to say when control ended
            }
            tx.commit()?;
            Ok(())
        };
        let _ = save(); // if it can't be saved, the lease still expires by itself
        log_end(conn, &r.peer, &c, "closed");
    }
    Ok(json!({ "ok": true }))
}

/// One request's turn. Its number is used up when this is made, whatever happens next.
struct Turn {
    key: (PathBuf, String),
    id: String,
    tag: String,
}

impl Drop for Turn {
    fn drop(&mut self) {
        if let Some(c) = controls().get_mut(&self.key).filter(|c| c.id == self.id) {
            c.in_use = false;
        }
    }
}

fn start_turn(ws: &Workspace, who: &Operator, peer: &str, pane: &str, id: &str, seq: u64, text_bytes: usize) -> std::result::Result<Turn, AuthError> {
    let key = slot(ws, peer);
    let mut all = controls();
    let c = all.get_mut(&key).filter(|c| is_mine(c, who, id)).ok_or_else(control_ended)?;
    if c.pane != pane {
        return Err(refused("changed"));
    }
    if seq <= c.last_seq {
        return Err(conflict("repeated", "This request was already used, so nothing was sent again."));
    }
    if seq != c.last_seq + 1 || c.in_use {
        return Err(conflict("out_of_order", "This request is out of order, so nothing was sent."));
    }
    if c.window.elapsed() >= RATE_WINDOW {
        (c.window, c.requests, c.text_bytes) = (Instant::now(), 0, 0);
    }
    c.last_seq = seq;
    c.requests += 1;
    c.text_bytes += text_bytes;
    if c.requests > MAX_REQUESTS || c.text_bytes > MAX_TEXT_BYTES_IN_WINDOW {
        return Err(AuthError::new(429, "too_fast", "That was too fast, so nothing was sent. Wait a few seconds."));
    }
    c.in_use = true;
    Ok(Turn { tag: c.tag.clone(), id: id.to_string(), key })
}

impl Turn {
    /// The one check just before sending, under the input lock. It also counts as using control.
    fn check(&self, ws: &Workspace, conn: &Connection, who: &Operator, peer: &str, opaque: &str) -> std::result::Result<LivePane, AuthError> {
        check_switch(ws)?;
        who.still_active(ws, conn)?;
        let pane = check_pane(ws, peer, opaque)?;
        let now = boot_ms();
        match renew_lease(conn, peer, &self.tag, now) {
            Ok(true) => {}
            Ok(false) => return Err(control_ended()),
            Err(_) => return Err(internal("control could not be checked, so nothing was sent")),
        }
        let mut all = controls();
        let c = all.get_mut(&self.key).filter(|c| c.id == self.id).ok_or_else(control_ended)?;
        c.last_key = now;
        Ok(pane)
    }

    fn count(&self, keys: usize, option: Option<&str>) {
        if let Some(c) = controls().get_mut(&self.key).filter(|c| c.id == self.id) {
            c.key_actions += keys;
            c.options.extend(option.map(str::to_string));
        }
    }
}

fn keys(ws: &Workspace, conn: &Connection, who: &Operator, r: KeysRequest) -> Reply {
    check_switch(ws)?;
    check_peer(ws, &r.peer)?;
    let text_bytes: usize = r.keys.iter().filter_map(|k| k.text.as_ref()).map(String::len).sum();
    let checked = if r.leave_copy_mode != r.keys.is_empty() || r.keys.len() > MAX_KEYS || text_bytes > MAX_TEXT_BYTES {
        Err(AuthError::new(400, "bad_request", "The request has no keys or too many, so nothing was sent."))
    } else {
        r.keys.iter().map(key_to_send).collect::<std::result::Result<Vec<_>, _>>()
    };
    let turn = start_turn(ws, who, &r.peer, &r.pane, &r.control, r.seq, text_bytes)?;
    let sends = checked?;
    let _lock = wait_for_lock(ws, &r.peer)?;
    let pane = turn.check(ws, conn, who, &r.peer, &r.pane)?;
    let commands = if r.leave_copy_mode {
        format!("send-keys -t {} -X cancel", pane.id)
    } else {
        sends.iter().map(|s| send_command(&pane, s)).collect::<Vec<_>>().join(" ; ")
    };
    // Saved before the text goes to tmux, so a crash can't lose it. It stays if the send fails or
    // its result isn't known. Only plain Enter after the last text clears it, once it's surely sent.
    let last_text = r.keys.iter().rposition(|k| k.text.is_some());
    let last_enter = sends.iter().rposition(|s| *s == Send::Named("Enter".to_string()));
    if last_text.is_some() {
        let draft = Draft { until: boot_ms() + DRAFT_MS, pane: pane.id.clone(), pid: pane.pid, start_ticks: pane.start_ticks };
        save_draft(conn, &r.peer, Some(draft)).map_err(|_| internal("that you may have unsent text could not be saved, so nothing was sent"))?;
    }
    match press(&pane, &commands, r.leave_copy_mode) {
        Pressed::Sent => {
            if last_enter > last_text {
                let _ = save_draft(conn, &r.peer, None); // if it can't be cleared, it just lasts longer
            }
            turn.count(sends.len().max(1), None);
            Ok(json!({ "result": "sent" }))
        }
        Pressed::Refused(why) => Err(refused(why)),
        Pressed::Unknown => {
            turn.count(sends.len().max(1), None);
            Ok(json!({ "result": "unknown" }))
        }
    }
}

// ---------------------------------------------------------------------------
// Options the operator picks
// ---------------------------------------------------------------------------

type Matches = Box<dyn Fn(&Screen) -> bool>;

/// An option, with only what is needed to show it and run it.
struct Offer {
    id: String,
    label: String,
    steps: Vec<(StepAction, Matches)>,
}

impl From<KnownOption> for Offer {
    fn from(o: KnownOption) -> Self {
        let steps = o.steps.into_iter().map(|s| (s.action, Box::new(move |after: &Screen| s.matches(after)) as Matches)).collect();
        Offer { id: o.id, label: o.label, steps }
    }
}

#[cfg(test)]
thread_local! {
    /// Tests look at what has been saved just before tmux is told to send anything.
    static TEST_BEFORE_PRESS: std::cell::RefCell<Option<Box<dyn Fn()>>> = const { std::cell::RefCell::new(None) };
    /// Tests lose tmux's answer after it has run the command.
    static TEST_LOSE_RESULT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(test)]
thread_local! {
    /// Tests use made-up options. The product only has `known_options`.
    static TEST_OFFERS: std::cell::Cell<Option<fn(&Screen) -> Vec<Offer>>> = const { std::cell::Cell::new(None) };
}

fn options_for(peer: &str, cli: &str, screen: &Screen) -> Vec<Offer> {
    #[cfg(test)]
    if let Some(offers) = TEST_OFFERS.with(std::cell::Cell::get) {
        return offers(screen);
    }
    known_options(peer, cli, screen).into_iter().map(Offer::from).collect()
}

fn can_offer(seen: &Look) -> bool {
    !seen.dead && seen.mode.is_empty() && !seen.input_unsafe
}

fn action_name(action: StepAction) -> &'static str {
    match action {
        StepAction::Key(StepKey::Up) => "Up",
        StepAction::Key(StepKey::Down) => "Down",
        StepAction::Key(StepKey::Enter) => "Enter",
        StepAction::Key(StepKey::Escape) | StepAction::CloseAgyUsage { .. } => "Escape",
    }
}

fn run_step(pane: &LivePane, action: StepAction, height: u16) -> Pressed {
    match action {
        // Escape can cancel agy's work, so this one has its own checks in the same tmux command.
        // If it refuses, an ordinary Escape is never sent instead.
        StepAction::CloseAgyUsage { heading, keys, prompt } => {
            if !pane.same_process() || [heading, keys, prompt].iter().any(|row| *row >= height as usize) {
                return Pressed::Refused("changed");
            }
            // An option counts rows from 0, like `Screen::rows`. This function counts from 1.
            // Target session/window/ownership conditions run inside the SAME `if-shell -F` command (#145 I3/R4 I4).
            let proc_ref = PaneProcess {
                id: pane.id.clone(),
                pid: pane.pid,
                identity: pane.pane_identity(),
            };
            match tmux::close_agy_usage_screen(
                &proc_ref,
                heading + 1,
                keys + 1,
                prompt + 1,
            ) {
                Ok(tmux::AgyEscape::Sent) => Pressed::Sent,
                Ok(_) => Pressed::Refused("changed"),
                Err(_) => Pressed::Unknown,
            }
        }
        action => press(pane, &send_command(pane, &Send::Named(action_name(action).to_string())), false),
    }
}

/// Runs the option that the operator picked, if the screen is still exactly what they saw. Each
/// key is pressed once. If its expected screen doesn't show, it stops: no undo, retry or Escape.
fn option(ws: &Workspace, conn: &Connection, who: &Operator, r: OptionRequest) -> Reply {
    check_switch(ws)?;
    let cli = check_peer(ws, &r.peer)?;
    let turn = start_turn(ws, who, &r.peer, &r.pane, &r.control, r.seq, 0)?;
    let _lock = wait_for_lock(ws, &r.peer)?;
    let pane = turn.check(ws, conn, who, &r.peer, &r.pane)?;
    let changed = || conflict("screen_changed", "The screen changed, so nothing was sent. Check it and pick again.");
    let seen = look(&pane, &r.peer).map_err(|_| internal("the screen could not be read, so nothing was sent"))?.ok_or_else(changed)?;
    if seen.hash != r.hash || !can_offer(&seen) {
        return Err(changed());
    }
    let mut offers: Vec<Offer> = options_for(&r.peer, cli, &seen.screen).into_iter().filter(|o| o.id == r.option).collect();
    if offers.len() != 1 || offers[0].steps.is_empty() || offers[0].steps.len() > MAX_STEPS {
        return Err(changed());
    }
    let steps = offers.remove(0).steps;
    let mut sent: Vec<&str> = Vec::new();
    let mut result = "done";
    for (action, matches) in &steps {
        match run_step(&pane, *action, seen.screen.height) {
            Pressed::Sent => sent.push(action_name(*action)),
            Pressed::Refused(_) if sent.is_empty() => return Err(changed()),
            Pressed::Refused(_) => result = "stopped",
            Pressed::Unknown => result = "unknown",
        }
        if result == "done" && !shows_expected(&pane, &r.peer, matches) {
            result = "stopped";
        }
        if result != "done" {
            break;
        }
    }
    if result == "done" && r.option == NUDGE_OPTION {
        let _ = save_draft(conn, &r.peer, None); // the whole draft was PeerSwarm's, and it's sent
    }
    turn.count(sent.len() + usize::from(result == "unknown"), Some(&r.option));
    // Which keys were sent goes only to the operator, never to a log.
    Ok(json!({ "result": result, "sent": sent, "steps": steps.len() }))
}

fn shows_expected(pane: &LivePane, peer: &str, matches: &Matches) -> bool {
    let started = Instant::now();
    loop {
        match look(pane, peer) {
            Ok(Some(after)) if !can_offer(&after) => return false,
            Ok(Some(after)) if matches(&after.screen) => return true,
            Ok(Some(_)) => {}
            _ => return false,
        }
        if started.elapsed() >= STEP_WAIT {
            return false;
        }
        std::thread::sleep(Duration::from_millis(60));
    }
}

/// For restarts: refuse, before anything is stopped, while someone has control.
pub(crate) fn refuse_if_controlled(conn: &Connection, peer: &str) -> Result<()> {
    match operator_has_control(conn, peer) {
        Ok(false) => Ok(()),
        Ok(true) => bail!("the operator has control of {peer}'s terminal, so it was not restarted. Try again when they're done"),
        Err(_) => bail!("could not check whether the operator has control of {peer}'s terminal, so it was not restarted. Try again"),
    }
}

#[cfg(test)]
#[path = "terminal_tests.rs"]
mod tests;
