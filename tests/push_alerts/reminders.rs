//! Item #153: alerts, reminders, Seen and the server watcher. All prompts and secrets here are made up.
//! "BASE" marks tests that depend on item #159's or Lock's current code. Run them again after a rebase.
use super::*;
use peerswarm::{db, proc_util, prompt_alerts};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

const TOP: &str = "────────────────────────────────────────────────────────────";
/// Words that are only in the prompt's command, or only in its reason.
const COMMAND: &str = "quillfeather";
const REASON: &str = "zebrawood";
fn secret() -> String { format!("ghp_{}", "QZxj7KVw".repeat(5)) }

fn ask(command: &str, reason: &str) -> String {
    format!("Example output\n{TOP}\n Bash command\n\n   {command}\n\n {reason}\n Do you want to proceed?\n ❯ 1. Yes\n   2. No\n\n Esc to cancel · Tab to amend")
}

/// Show `text` in the fake CLI and wait until the pane has all of it, and nothing else. This reads the same rows as the
/// server: tmux can move the top rows into history when a test makes the pane smaller.
fn show_text(dir: &Path, target: &str, text: &str) {
    let next = dir.join("screen.next");
    std::fs::write(&next, text).unwrap();
    std::fs::rename(&next, dir.join("screen")).unwrap();
    let plain = |s: &str| s.chars().filter(|c| !c.is_whitespace()).collect::<String>();
    let start = Instant::now();
    while plain(&tmux::capture_pane(target, 120).unwrap()) != plain(text) {
        assert!(start.elapsed() < Duration::from_secs(10), "never shown:\n{text}\n--- got:\n{}", tmux::capture_pane(target, 120).unwrap());
        thread::sleep(Duration::from_millis(20));
    }
}

fn saved_row(conn: &rusqlite::Connection, peer: &str) -> Option<Value> {
    db::get_meta(conn, &format!("prompt_alert.{peer}")).map(|v| serde_json::from_str(&v).unwrap())
}
/// The open prompt alert.
fn saved(conn: &rusqlite::Connection, peer: &str) -> Option<Value> {
    saved_row(conn, peer).map(|v| v["prompt"].clone()).filter(|v| !v.is_null())
}
fn set_due(conn: &rusqlite::Connection, peer: &str, secs_from_now: i64) {
    let mut v = saved_row(conn, peer).unwrap();
    v["prompt"]["schedule"]["due"] = json!(chrono::Utc::now().timestamp() + secs_from_now);
    db::set_meta(conn, &format!("prompt_alert.{peer}"), &v.to_string()).unwrap();
}
fn id(conn: &rusqlite::Connection) -> String { saved(conn, "claude").unwrap()["id"].as_str().unwrap().to_string() }
fn until(what: &str, secs: u64, done: impl Fn() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < Duration::from_secs(secs), "{what}");
        thread::sleep(Duration::from_millis(50));
    }
}

/// A fake Claude in a private tmux server, and every push, through the test hook.
struct Live { peer: FakeUsagePeer, pushes: Arc<Mutex<Vec<push::CapturedPush>>>, fail: Arc<AtomicBool>, _hook: push::TestPushHookGuard }
impl Live {
    fn start() -> Self {
        let peer = FakeUsagePeer::start_sized("claude", SCREEN_CLI, (80, 50), &[("screen", "Example no prompt")]);
        let (pushes, fail): (Arc<Mutex<Vec<push::CapturedPush>>>, Arc<AtomicBool>) = Default::default();
        let (got, failing) = (Arc::clone(&pushes), Arc::clone(&fail));
        let hook = push::install_test_push_hook(move |p| {
            got.lock().unwrap().push(p);
            if failing.load(Ordering::SeqCst) { anyhow::bail!("example failure") }
            Ok(())
        });
        Self { peer, pushes, fail, _hook: hook }
    }
    fn show(&self, text: &str) { show_text(&self.peer.dir, &self.peer.target, text) }
    fn check(&mut self) { server::collect_once(&self.peer.ws, &mut self.peer.conn, false, false, false, false) }
    fn sent(&self) -> usize { self.pushes.lock().unwrap().len() }
    /// Show a screen, check it `n` times and say how many pushes that sent.
    fn see(&mut self, text: &str, n: usize) -> usize {
        let before = self.sent();
        self.show(text);
        for _ in 0..n { self.check(); }
        self.sent() - before
    }
}

/// BASE (#159).
#[test]
fn reminders_are_saved_before_they_are_sent() {
    in_own_process("reminders::reminders_are_saved_before_they_are_sent", || {
        let mut l = Live::start();
        let (a, gone) = (ask("example one", "Example reason"), "Example no prompt");
        let started_at = chrono::Utc::now().timestamp();
        assert_eq!(l.see(&a, 5), 1, "one first alert");
        let first = id(&l.peer.conn);
        let row = saved(&l.peer.conn, "claude").unwrap();
        let first_at = row["first"]["at"].as_i64().unwrap();
        let due = row["schedule"]["due"].as_i64().unwrap();
        assert_eq!(due - first_at, 120, "2 minutes: {row}");
        assert!(
            (started_at..=chrono::Utc::now().timestamp()).contains(&first_at),
            "first alert recorded within check window: {first_at}"
        );
        // Due, restarted, then checked again: one reminder. Very late: still only one.
        set_due(&l.peer.conn, "claude", 0);
        l.peer.conn = open_workspace_db(&l.peer.ws).unwrap();
        assert_eq!(l.see(&a, 3), 1);
        set_due(&l.peer.conn, "claude", -100_000);
        l.peer.conn = open_workspace_db(&l.peer.ws).unwrap();
        assert_eq!(l.see(&a, 3), 1, "one late reminder after downtime");
        assert_eq!(saved(&l.peer.conn, "claude").unwrap()["reminder_count"], 2);
        // It can't be saved, so it isn't sent. The next check that can save it sends it once.
        set_due(&l.peer.conn, "claude", 0);
        l.peer.conn.execute_batch("CREATE TRIGGER example BEFORE INSERT ON schema_meta WHEN NEW.key='prompt_alert.claude' BEGIN SELECT RAISE(ABORT,'example'); END").unwrap();
        assert_eq!(l.see(&a, 2), 0);
        assert_eq!(l.see(gone, 1) + l.see(&a, 1), 0, "nothing can be saved, so the prompt's row doesn't change either");
        l.peer.conn.execute_batch("DROP TRIGGER example").unwrap();
        assert_eq!(l.see(&a, 2), 1);
        // Saved, but the send fails: no retry, and the schedule continues.
        l.fail.store(true, Ordering::SeqCst);
        set_due(&l.peer.conn, "claude", 0);
        assert_eq!(l.see(&a, 3), 1);
        l.fail.store(false, Ordering::SeqCst);
        assert_eq!(saved(&l.peer.conn, "claude").unwrap()["reminders"][3]["result"], "failed");
        set_due(&l.peer.conn, "claude", 0);
        assert_eq!(l.see(&a, 1), 1);
        // The clock went back by a day: nothing now, and the next one is no more than one normal wait away.
        set_due(&l.peer.conn, "claude", 86_400);
        assert_eq!(l.see(&a, 2), 0);
        assert!(saved(&l.peer.conn, "claude").unwrap()["schedule"]["due"].as_i64().unwrap() <= chrono::Utc::now().timestamp() + 3600);
        assert_eq!(id(&l.peer.conn), first, "it's still the same alert");
        // It clears, then comes back: #159's rule says that's a new prompt. It has a new ID.
        assert_eq!((l.see(gone, 2), saved(&l.peer.conn, "claude")), (0, None));
        assert_eq!(l.see(&a, 2), 1);
        assert_ne!(id(&l.peer.conn), first);
        // Two servers at the same time send one reminder.
        std::env::set_var(tmux::ENV_TEST_TMUX_ROOT, l.peer.tmux.root_dir());
        std::env::set_var(tmux::ENV_TEST_TMUX_SOCKET, l.peer.tmux.socket_path());
        for round in 1..=5 {
            set_due(&l.peer.conn, "claude", 0);
            let (before, start) = (l.sent(), Arc::new(Barrier::new(2)));
            let servers: Vec<_> = (0..2).map(|_| {
                let (ws, start) = (l.peer.ws.clone(), Arc::clone(&start));
                thread::spawn(move || { let mut conn = open_workspace_db(&ws).unwrap(); start.wait(); server::collect_once(&ws, &mut conn, false, false, false, false) })
            }).collect();
            for s in servers { s.join().unwrap(); }
            assert_eq!(l.sent() - before, 1, "round {round}");
        }
        // Damaged: reminders stop, and that's logged once. The next new prompt works.
        db::set_meta(&l.peer.conn, "prompt_alert.claude", "{").unwrap();
        assert_eq!(l.see(&a, 3), 0);
        assert_eq!(std::fs::read_to_string(&l.peer.ws.swarm_log_path).unwrap().matches("its saved alerts were damaged").count(), 1);
        assert_eq!(l.see(gone, 1) + l.see(&a, 2), 1);
        // Off: no reminders, but the first alert is still sent.
        l.peer.ws.config.alerts.reminders = false;
        set_due(&l.peer.conn, "claude", -10);
        assert_eq!(l.see(&a, 2), 0);
        assert_eq!(l.see(gone, 1) + l.see(&a, 2), 1);
        assert_eq!(db::get_meta(&l.peer.conn, "version").as_deref(), Some(db::SCHEMA_VERSION));
        for p in l.pushes.lock().unwrap().iter() {
            assert_eq!((p.title.as_str(), p.body.as_str(), p.url.as_str(), p.tag.as_str(), p.ask_id),
                ("PeerSwarm: Claude needs you", "Open PeerSwarm to see what's waiting.", "/?inbox=1#alert/claude", "peerswarm-asking-claude", None));
        }
    });
}

/// BASE (#159): dismissals, unreadable screens and process changes.
#[test]
fn seen_dismissal_and_unreadable_screens() {
    in_own_process("reminders::seen_dismissal_and_unreadable_screens", || {
        let mut l = Live::start();
        let (a, gone) = (ask("example one", "Example reason"), "Example no prompt");
        let status = |l: &Live| -> (String, Option<String>) {
            l.peer.conn.query_row("SELECT status, status_dismissed_hash FROM peers WHERE id='claude'", [], |r| Ok((r.get(0)?, r.get(1)?))).unwrap()
        };
        let seen = |l: &Live, id: &str, ok: bool| prompt_alerts::mark_seen(&l.peer.ws, &l.peer.conn, "claude", id, 1_900_000_000, |_| ok).unwrap();
        assert_eq!(l.see(&a, 1), 1);
        let first = id(&l.peer.conn);
        assert_eq!(seen(&l, "not-this-id", true), prompt_alerts::Seen::Changed);
        assert_eq!(seen(&l, &first, false), prompt_alerts::Seen::SignedOut, "a Lock that finished first wins");
        assert_eq!(saved(&l.peer.conn, "claude").unwrap()["seen_at"], Value::Null);
        // Dismissed after its alert: no reminders. When the dismissal ends in any way, one late reminder.
        for end in ["undo", "wait"] {
            let rec = tmux::get_peer_record(&l.peer.conn, "claude").unwrap();
            let hash = tmux::compute_status_evidence_hash(rec.status_evidence.as_deref()).unwrap();
            tmux::dismiss_peer_health(&l.peer.conn, "claude", "asking", &hash).unwrap();
            set_due(&l.peer.conn, "claude", -10);
            assert_eq!(l.see(&a, 2), 0, "{end}");
            assert_eq!((saved(&l.peer.conn, "claude").unwrap()["paused"].as_str(), status(&l).0.as_str()), (Some("dismissed"), "asking"));
            if end == "undo" {
                tmux::clear_peer_health_dismissal(&l.peer.conn, "claude").unwrap();
            } else {
                // `peerswarm wait` clears the dismissal in the same way.
                l.peer.conn.execute("UPDATE peers SET status_dismissed_status=NULL, status_dismissed_hash=NULL, status_dismissed_at=NULL WHERE id='claude'", []).unwrap();
            }
            assert_eq!(l.see(&a, 2), 1, "{end}");
        }
        // The pane isn't found: paused, with no reminders, until it can be read again. Then one late reminder.
        let (session, _) = l.peer.ws.tmux_session_for("claude");
        let hide = |l: &Live| l.peer.tmux(&["rename-session", "-t", &session, "example-hidden"]);
        let back = |l: &Live| l.peer.tmux(&["rename-session", "-t", "example-hidden", &session]);
        set_due(&l.peer.conn, "claude", -10);
        let before = l.sent();
        hide(&l);
        for _ in 0..3 { l.check(); }
        assert_eq!((l.sent() - before, saved(&l.peer.conn, "claude").unwrap()["paused"].as_str()), (0, Some("cannot_read")));
        assert_eq!(seen(&l, &first, true), prompt_alerts::Seen::Changed, "no pane to check");
        back(&l);
        assert_eq!(l.see(&a, 2), 1);
        assert_eq!(std::fs::read_to_string(&l.peer.ws.swarm_log_path).unwrap().matches("its reminders are paused").count(), 1);
        // Seen stops reminders, and nothing else. It stays after an unreadable check and a restart.
        let before = status(&l);
        l.peer.tmux(&["copy-mode", "-t", &l.peer.target]); // It works in copy mode too, and only for this exact alert.
        assert_eq!(seen(&l, "not-this-id", true), prompt_alerts::Seen::Changed);
        assert_eq!(seen(&l, &first, true), prompt_alerts::Seen::Saved(1_900_000_000));
        l.peer.tmux(&["send-keys", "-X", "-t", &l.peer.target, "cancel"]);
        assert_eq!(seen(&l, &first, true), prompt_alerts::Seen::Already(1_900_000_000));
        hide(&l);
        l.check();
        back(&l);
        l.peer.conn = open_workspace_db(&l.peer.ws).unwrap();
        set_due(&l.peer.conn, "claude", -10);
        assert_eq!(l.see(&a, 3), 0);
        assert_eq!((saved(&l.peer.conn, "claude").unwrap()["seen_at"].as_i64(), status(&l)), (Some(1_900_000_000), before));
        // A different reason is a new prompt, which isn't seen, and the old ID acknowledges only its archived alert.
        assert_eq!(l.see(&ask("example one", "Another reason"), 2), 1);
        assert_eq!((seen(&l, &first, true), saved(&l.peer.conn, "claude").unwrap()["seen_at"].clone()), (prompt_alerts::Seen::Already(1_900_000_000), Value::Null));
        // A new process with the same prompt: the old ID stops working at once, then #159's rule sends a new alert.
        let second = id(&l.peer.conn);
        l.peer.tmux(&["respawn-pane", "-k", "-t", &l.peer.target, &format!("exec python3 '{0}/cli.py' '{0}'", l.peer.dir.display())]);
        l.show(&ask("example one", "Another reason"));
        assert_eq!(seen(&l, &second, true), prompt_alerts::Seen::Changed, "another process");
        assert_eq!(l.see(&ask("example one", "Another reason"), 2), 1);
        assert_ne!(id(&l.peer.conn), second);
        assert_eq!((l.see(gone, 1), saved(&l.peer.conn, "claude")), (0, None));
    });
}

/// Prompts with the same reason. #159's rule compares up to 3 rows above the question, so this reason fills them.
/// Then only the same-reason rule can tell these prompts apart. BASE (#159): the captures that count.
#[test]
fn two_prompts_with_the_same_reason() {
    in_own_process("reminders::two_prompts_with_the_same_reason", || {
        let mut l = Live::start();
        let long = "example word ".repeat(10);
        let reason = "Example reason, part one\n part two\n part three";
        let (a, b) = (ask(&long, reason), ask("example two", reason));
        assert_eq!(l.see(&a, 2), 1);
        let evidence: String = l.peer.conn.query_row("SELECT status_evidence FROM peers WHERE id='claude'", [], |r| r.get(0)).unwrap();
        assert_eq!(evidence, "Example reason, part one part two part three", "none of the command");
        let first = id(&l.peer.conn);
        let same = |l: &mut Live, why: &str, text: &str| {
            assert_eq!(l.see(text, 3), 0, "{why}");
            assert_eq!(id(&l.peer.conn), first, "{why}");
        };
        prompt_alerts::mark_seen(&l.peer.ws, &l.peer.conn, "claude", &first, 5, |_| true).unwrap();
        same(&mut l, "the menu cursor moved", &a.replace("❯ 1. Yes\n   2. No", "  1. Yes\n ❯ 2. No"));
        for n in 1..=3 { same(&mut l, "a timer above the prompt", &a.replace("Example output", &format!("Example output {n}s"))); }
        for n in 1..=3 { same(&mut l, "a timer below the question", &a.replace("Tab to amend", &format!("Tab to amend · {n}s"))); }
        same(&mut l, "scrolled, with rows left out", &a.replace(&long, "example part of it").replace("\n\n Esc", "\n ↑ 11 more lines\n Esc"));
        same(&mut l, "the top edge isn't visible", &a.replace(TOP, ""));
        same(&mut l, "wrapped another way", &a.replace("word example word", "word\n   example word"));
        same(&mut l, "redrawn", &a);
        // One check sees different text, then it's back.
        for _ in 0..3 { assert_eq!(l.see(&b, 1) + l.see(&a, 1), 0, "a flicker"); }
        // An unreadable check in between starts the count again.
        let (session, _) = l.peer.ws.tmux_session_for("claude");
        assert_eq!(l.see(&b, 1), 0);
        l.peer.tmux(&["rename-session", "-t", &session, "example-hidden"]);
        l.check();
        l.peer.tmux(&["rename-session", "-t", "example-hidden", &session]);
        assert_eq!(l.see(&b, 1), 0, "only one check in a row");
        assert_eq!((l.see(&a, 1), id(&l.peer.conn)), (0, first.clone()));
        // A new size starts the comparison again, with the same ID and Seen.
        let window = l.peer.target.clone();
        for size in [("60", "40"), ("80", "50")] {
            l.peer.tmux(&["set-option", "-t", &session, "window-size", "manual"]);
            l.peer.tmux(&["resize-window", "-t", &window, "-x", size.0, "-y", size.1]);
            l.peer.assert_size(size.0.parse().unwrap(), size.1.parse().unwrap());
            same(&mut l, "a new size", &a);
        }
        assert_eq!(saved(&l.peer.conn, "claude").unwrap()["seen_at"], 5);
        // Changing the operator token, or the push keys with it, doesn't change the HMACs, the ID or Seen.
        let macs = saved(&l.peer.conn, "claude").unwrap()["macs"].clone();
        assert!(macs["text"]["mac"].as_str().is_some_and(|m| m.len() == 64), "{macs}");
        let keys = push::operator_keys_path(&l.peer.ws);
        if keys.exists() { std::fs::rename(&keys, keys.with_extension("old")).unwrap(); }
        push::ensure_operator_keys(&l.peer.ws).unwrap();
        same(&mut l, "new operator keys", &a);
        assert_eq!(saved(&l.peer.conn, "claude").unwrap()["macs"], macs);
        // A real second prompt with the same reason: one new alert, a new ID, and the old Seen doesn't apply. #159's own
        // row and evidence are the same for both, so only the same-reason rule can send this. Without it, this fails.
        let by_159 = |l: &Live| {
            let evidence: String = l.peer.conn.query_row("SELECT status_evidence FROM peers WHERE id='claude'", [], |r| r.get(0)).unwrap();
            (db::get_meta(&l.peer.conn, "server_prompt.claude").unwrap(), evidence)
        };
        let before = by_159(&l);
        assert_eq!(l.see(&b, 4), 1);
        assert_eq!(by_159(&l), before, "#159's rule can't tell these prompts apart");
        let now = saved(&l.peer.conn, "claude").unwrap();
        assert!(now["id"] != json!(first) && now["seen_at"].is_null() && now["reminder_count"] == 0);
        // KNOWN LIMIT: if text between the edges expands without a mark, it looks like a new prompt. That sends one
        // more alert and resets Seen. It never answers, dismisses or hides anything.
        let second = id(&l.peer.conn);
        prompt_alerts::mark_seen(&l.peer.ws, &l.peer.conn, "claude", &second, 6, |_| true).unwrap();
        let sent = l.see(&b.replace("example two", "example two\n   Example explanation"), 4);
        let after = saved(&l.peer.conn, "claude").unwrap();
        let status: String = l.peer.conn.query_row("SELECT status FROM peers WHERE id='claude'", [], |r| r.get(0)).unwrap();
        println!("APPROVAL expanded without a mark: alerts={sent} new_id={} seen_kept={} status={status}", after["id"] != json!(second), !after["seen_at"].is_null());
        assert!(sent == 1 && after["id"] != json!(second) && after["seen_at"].is_null() && status == "asking");
        // KNOWN LIMIT of #159's own rule: with a short reason, its 3 rows include the command. So scrolling or wrapping
        // that changes them is a new prompt, even though the same-reason rule wouldn't compare it.
        let short = ask("example words here", "Example reason");
        assert_eq!(l.see("Example no prompt", 1) + l.see(&short, 2), 1);
        let scrolled = short.replace("example words here", "example part of it").replace("\n\n Esc", "\n ↑ 11 more lines\n Esc");
        let sent = l.see(&scrolled, 3);
        println!("APPROVAL scrolled, with a short reason (#159's rule): alerts={sent}");
        assert_eq!(sent, 1);
    });
}

/// Results with a real receiver, and a Lock (as #60 says: no sessions or devices) between two reminders.
#[test]
fn results_lock_between_reminders_and_slow_devices() {
    in_own_process("reminders::results_lock_between_reminders_and_slow_devices", || {
        std::env::set_var("PEERSWARM_TEST_PUSH_PLAIN_LOOPBACK", "1");
        let mut peer = FakeUsagePeer::start_sized("claude", SCREEN_CLI, (80, 50), &[("screen", "Example no prompt")]);
        let receiver = Receiver::start();
        let check = |peer: &mut FakeUsagePeer| server::collect_once(&peer.ws, &mut peer.conn, false, false, false, false);
        let device = |peer: &FakeUsagePeer, path: &str| { peer.conn.execute("DELETE FROM push_subscriptions", []).unwrap(); if !path.is_empty() { subscribe(&peer.ws, &peer.conn, receiver.port, path) } };
        show_text(&peer.dir, &peer.target, &ask("example one", "Example reason"));
        device(&peer, "fail");
        check(&mut peer);
        until("no first result", 15, || saved(&peer.conn, "claude").unwrap()["first"]["result"] == "failed");
        for (n, (path, want)) in [("ok", "accepted"), ("", "no_devices"), ("gone", "failed"), ("drop", "unknown")].into_iter().enumerate() {
            device(&peer, path);
            let before = receiver.paths().len();
            set_due(&peer.conn, "claude", 0);
            check(&mut peer);
            check(&mut peer);
            push::wait_before_exit(Duration::from_secs(10));
            until(want, 15, || saved(&peer.conn, "claude").unwrap()["reminders"][n]["result"] == want);
            assert_eq!(receiver.paths().len() - before, !path.is_empty() as usize, "{path}: sent once, or not at all");
        }
        // A Lock between two reminders. The schedule continues, and nothing adds a device back.
        peer.conn.execute_batch("DELETE FROM push_subscriptions; UPDATE operator_sessions SET revoked_at='2026-12-01T00:00:00Z'").unwrap();
        let (before, due) = (receiver.paths().len(), |p: &FakeUsagePeer| saved(&p.conn, "claude").unwrap()["schedule"]["due"].as_i64().unwrap());
        set_due(&peer.conn, "claude", 0);
        check(&mut peer);
        until("no result", 15, || saved(&peer.conn, "claude").unwrap()["reminders"][4]["result"] == "no_devices");
        assert_eq!((receiver.paths().len() - before, push::list_subscriptions(&peer.conn).unwrap().len()), (0, 0));
        let next = due(&peer);
        // A device turned on later gets nothing until the next reminder is due, and never a batch.
        subscribe(&peer.ws, &peer.conn, receiver.port, "ok");
        for _ in 0..3 { check(&mut peer); }
        assert_eq!((receiver.paths().len() - before, due(&peer)), (0, next));
        set_due(&peer.conn, "claude", 0);
        for _ in 0..3 { check(&mut peer); }
        until("no reminder", 15, || saved(&peer.conn, "claude").unwrap()["reminders"][5]["result"] == "accepted");
        assert_eq!(receiver.paths().len() - before, 1);
        // A device that never answers doesn't hold up the checks.
        device(&peer, "hang");
        set_due(&peer.conn, "claude", 0);
        let start = Instant::now();
        for _ in 0..3 { check(&mut peer); }
        assert!(start.elapsed() < Duration::from_secs(5), "{:?}", start.elapsed());
    });
}

struct Web { addr: SocketAddr, stop: Arc<AtomicBool> }
impl Drop for Web { fn drop(&mut self) { self.stop.store(true, Ordering::SeqCst) } }
impl Web {
    fn start(ws: &Workspace) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let web = Self { addr: listener.local_addr().unwrap(), stop: Arc::default() };
        let (ws, stop) = (ws.clone(), Arc::clone(&web.stop));
        thread::spawn(move || { let _ = server::serve_listener(listener, ws, stop, Arc::new(AtomicU64::new(1))); });
        web
    }
    /// The status, the headers and the body.
    fn send(&self, method: &str, path: &str, headers: &[&str], body: &str) -> (u16, String, String) {
        let mut s = TcpStream::connect(self.addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        let extra: String = headers.iter().map(|h| format!("{h}\r\n")).collect();
        write!(s, "{method} {path} HTTP/1.1\r\nHost: localhost:{}\r\nAccept-Encoding: gzip\r\n{extra}Content-Length: {}\r\n\r\n{body}", self.addr.port(), body.len()).unwrap();
        let mut raw = Vec::new();
        s.read_to_end(&mut raw).unwrap();
        let text = String::from_utf8_lossy(&raw).to_string();
        let (head, body) = text.split_once("\r\n\r\n").unwrap();
        (head.split(' ').nth(1).unwrap().parse().unwrap(), head.to_string(), body.to_string())
    }
    /// BASE (Lock): a session from the operator token. Lock also needs the sign-in number, which starts at 0.
    fn sign_in(&self, ws: &Workspace) -> String {
        let token = format!("X-Operator-Token: {}", push::ensure_operator_keys(ws).unwrap().operator_token);
        let (code, head, _) = self.send("POST", "/api/operator/session", &[&token, "X-PeerSwarm-Auth-Epoch: 0"], "{}");
        assert_eq!(code, 200, "{head}");
        let cookie = head.lines().find_map(|l| l.strip_prefix("Set-Cookie: ")).unwrap().split(';').next().unwrap();
        format!("Cookie: {cookie}")
    }
}
const CSRF: &str = "X-PeerSwarm-Session: 1";

/// BASE (Lock): sign-in and sessions.
#[test]
fn only_a_signed_in_browser_gets_alerts_or_marks_them_seen() {
    in_own_process("reminders::only_a_signed_in_browser_gets_alerts_or_marks_them_seen", || {
        let mut l = Live::start();
        std::env::set_var(tmux::ENV_TEST_TMUX_ROOT, l.peer.tmux.root_dir());
        std::env::set_var(tmux::ENV_TEST_TMUX_SOCKET, l.peer.tmux.socket_path());
        let text = ask(&format!("{COMMAND} {}", secret()), "Example reason");
        // A second coordinator with its own prompt.
        let codex_dir = l.peer.ws.repo_root.join("fake-codex");
        std::fs::create_dir(&codex_dir).unwrap();
        std::fs::write(codex_dir.join("screen"), "Example").unwrap();
        let (session, window) = l.peer.ws.tmux_session_for("codex");
        let out = Command::new("tmux").arg("-S").arg(l.peer.tmux.socket_path())
            .args(["new-window", "-d", "-P", "-F", "#{pane_id}", "-t", &format!("{session}:"), "-n", &window.unwrap(), &format!("exec python3 '{}/cli.py' '{}'", l.peer.dir.display(), codex_dir.display())])
            .output().unwrap();
        assert!(out.status.success());
        // Started the way a launch starts it, so it is codex's own pane (#145).
        tag_as_launched(l.peer.tmux.socket_path(), &l.peer.ws, "codex", String::from_utf8_lossy(&out.stdout).trim());
        let codex = l.peer.ws.tmux_target_for("codex");
        until("codex didn't start", 10, || codex_dir.join("ready.log").exists());
        show_text(&codex_dir, &codex, "Example codex command\nPermission required\nPress enter to confirm");
        assert_eq!(l.see(&text, 2), 2, "one alert for each coordinator");
        let titles: Vec<String> = l.pushes.lock().unwrap().iter().map(|p| format!("{} {} {}", p.title, p.tag, p.url)).collect();
        assert_eq!(titles, ["PeerSwarm: Claude needs you peerswarm-asking-claude /?inbox=1#alert/claude",
            "PeerSwarm: Codex needs you peerswarm-asking-codex /?inbox=1#alert/codex"]);
        let codex_id = saved(&l.peer.conn, "codex").unwrap()["id"].as_str().unwrap().to_string();

        let web = Web::start(&l.peer.ws);
        let cookie = web.sign_in(&l.peer.ws);
        let token = format!("X-Operator-Token: {}", push::ensure_operator_keys(&l.peer.ws).unwrap().operator_token);
        let (list, seen) = ("/api/operator/prompt/alerts", "/api/operator/prompt/seen");
        let (want, seen_body) = (json!({"peer": "claude"}).to_string(), json!({"peer": "claude", "id": id(&l.peer.conn)}).to_string());
        let claude_id = id(&l.peer.conn);
        for (why, method, headers, code) in [
            ("signed out", "POST", vec![], 401),
            ("signed out, with the CSRF header", "POST", vec![CSRF], 401),
            ("the operator token only", "POST", vec![token.as_str(), CSRF], 401),
            ("no CSRF header", "POST", vec![cookie.as_str()], 403),
            ("a session and the token, but no CSRF header", "POST", vec![cookie.as_str(), token.as_str()], 403),
            ("another site", "POST", vec![cookie.as_str(), CSRF, "Origin: https://example.invalid"], 403),
            ("GET, as the read-only proxy sends", "GET", vec![cookie.as_str(), CSRF], 404),
            ("HEAD", "HEAD", vec![cookie.as_str(), CSRF], 404),
        ] {
            for (path, body) in [(list, &want), (seen, &seen_body)] {
                let (got, _, text) = web.send(method, path, &headers, body);
                assert!(got == code && !text.contains(&claude_id), "{why} {path}: {got}");
            }
        }
        // The removed prompt view has no route.
        assert_eq!(web.send("POST", "/api/operator/prompt", &[cookie.as_str(), CSRF], &want).0, 405);
        assert!(saved(&l.peer.conn, "claude").unwrap()["seen_at"].is_null());
        let signed_in = [cookie.as_str(), CSRF];
        let (code, head, body) = web.send("POST", list, &signed_in, &want);
        assert!(code == 200 && head.contains("Cache-Control: no-store") && !head.contains("Content-Encoding") && head.contains("application/json"), "{head}");
        let v: Value = serde_json::from_str(&body).unwrap();
        let keys = |v: &Value| v.as_object().unwrap().keys().cloned().collect::<Vec<_>>().join(" ");
        assert_eq!((keys(&v), keys(&v["alerts"][0])), ("alerts devices ok peer".into(), "active ended_at evidence first id label next_reminder_at paused reminder_count reminders seen_at source terminal_link".into()), "only the agreed fields");
        assert_eq!((v["devices"].as_i64(), v["alerts"][0]["label"].as_str(), v["alerts"][0]["first"]["result"].as_str(), v["alerts"].as_array().unwrap().len()), (Some(0), Some("approval"), Some("accepted"), 1));
        assert!(v["alerts"][0]["paused"].is_null() && v["alerts"][0]["next_reminder_at"].is_string());
        assert_eq!(v["alerts"][0]["source"], "check");
        assert_eq!(v["alerts"][0]["active"], true);
        assert!(!body.contains("QZxj7KVw"));
        assert!(v["alerts"][0]["evidence"]["screen"].as_str().is_some_and(|s| s.contains("Example")), "redacted CHECK evidence expected");
        println!("APPROVAL alerts reply: {}", body.replace(&claude_id, "EXAMPLE_ID"));
        // Other coordinators, IDs and requests.
        for (why, body, code) in [
            ("unknown coordinator", json!({"peer": "nobody", "id": "x"}), 404),
            ("another coordinator's ID", json!({"peer": "claude", "id": codex_id}), 409),
            ("an old ID", json!({"peer": "claude", "id": "0".repeat(32)}), 409),
            ("no ID", json!({"peer": "claude"}), 400),
            ("not an object", json!(5), 404),
        ] { assert_eq!(web.send("POST", seen, &signed_in, &body.to_string()).0, code, "{why}"); }
        assert!(saved(&l.peer.conn, "claude").unwrap()["seen_at"].is_null() && saved(&l.peer.conn, "codex").unwrap()["seen_at"].is_null());
        // Two tabs at the same time: one saves it, and the other finds it already saved.
        let mut replies: Vec<String> = thread::scope(|s| {
            let tabs: Vec<_> = (0..2).map(|_| s.spawn(|| web.send("POST", seen, &signed_in, &seen_body).2)).collect();
            tabs.into_iter().map(|t| t.join().unwrap()).collect()
        });
        replies.sort();
        for r in &replies { println!("APPROVAL seen reply: {r}"); }
        let codes: Vec<Value> = replies.iter().map(|r| serde_json::from_str::<Value>(r).unwrap()["code"].clone()).collect();
        assert_eq!(codes, ["already_seen", "seen"]);
        assert!(saved(&l.peer.conn, "codex").unwrap()["seen_at"].is_null());
        // Reading alerts and Seen never type anything.
        assert_eq!(l.peer.log("keys.log"), "");
        l.see("Example no prompt", 1);
        assert_eq!(web.send("POST", seen, &signed_in, &seen_body).0, 200, "retained ended alert can be acknowledged");
        let ended: Value = serde_json::from_str(&web.send("POST", list, &signed_in, &want).2).unwrap();
        assert_eq!(ended["alerts"][0]["active"], false);
        assert_eq!(ended["alerts"][0]["evidence"], v["alerts"][0]["evidence"]);
        assert!(ended["alerts"][0]["ended_at"].is_string());
        // A Lock, sign-out or other revoke: nothing more.
        l.peer.conn.execute("UPDATE operator_sessions SET revoked_at='2026-12-01T00:00:00Z'", []).unwrap();
        for (path, body) in [(list, &want), (seen, &seen_body)] {
            assert_eq!(web.send("POST", path, &signed_in, body).0, 401, "{path}");
        }
    });
}

/// Made-up `screen_state` rows, read by the real checks. Their made-up hash never matches the screen. The state table
/// itself is tested in `prompt_alerts.rs`, with made-up results and with real rows.
#[test]
fn made_up_deepseek_rows_start_confirm_and_end_alerts() {
    in_own_process("reminders::made_up_deepseek_rows_start_confirm_and_end_alerts", || {
        let mut l = Live::start();
        assert_eq!(l.see("Example no prompt", 2), 0);
        let out = Command::new("tmux").arg("-S").arg(l.peer.tmux.socket_path())
            .args(["display-message", "-p", "-t", &l.peer.target, "#{pane_id} #{pane_pid}"]).output().unwrap();
        let text = String::from_utf8(out.stdout).unwrap();
        let (pane, pid) = text.trim().split_once(' ').unwrap();
        let pid: i64 = pid.parse().unwrap();
        let ticks = proc_util::read_proc_stat(pid).unwrap().start_ticks;
        let row = |state: &str, needs: bool| json!({"v": 1, "result": "ok", "state": state, "needs_person": needs, "pane_id": pane, "pid": pid,
            "start_ticks": ticks, "screen_hash": "ab".repeat(32), "checked_at": peerswarm::models::now_iso()});
        // Saved times are whole seconds, so wait for a later one before each new result.
        let save = |l: &Live, v: Value| db::set_meta(&l.peer.conn, "screen_state.claude", &v.to_string()).unwrap();
        let later = || thread::sleep(Duration::from_millis(1100));
        let other = |l: &Live| saved_row(&l.peer.conn, "claude").unwrap()["other"]["ds"]["label"].as_str().map(str::to_string);
        let checks = |l: &mut Live, n: usize| { let before = l.sent(); for _ in 0..n { l.check(); } l.sent() - before };
        // None of these are evidence.
        later();
        for (key, value) in [("result", json!("failed")), ("result", json!("outdated")), ("pid", json!(pid + 1)), ("start_ticks", json!(ticks + 1)),
            ("pane_id", json!("%999")), ("state", Value::Null), ("extra", json!(1)), ("checked_at", json!("2026-01-01T00:00:00Z"))] {
            let mut v = row("quota", true);
            v[key] = value;
            save(&l, v);
            assert_eq!((checks(&mut l, 1), other(&l)), (0, None), "{key}");
        }
        // Off: saved rows are ignored.
        l.peer.ws.config.alerts.screen_check = false;
        save(&l, row("quota", true));
        assert_eq!((checks(&mut l, 2), other(&l)), (0, None), "off");
        l.peer.ws.config.alerts.screen_check = true;
        later();
        save(&l, row("quota", true));
        assert_eq!((checks(&mut l, 3), other(&l).as_deref()), (1, Some("quota")), "one alert");
        // Failed, outdated, damaged, missing or off: it stays open, and nothing is sent.
        // Use a later second, so the same-second rule can't be what ignores these rows.
        later();
        for v in [json!({"v": 1, "result": "failed", "state": null, "needs_person": null, "pane_id": pane, "pid": pid, "start_ticks": ticks, "screen_hash": null, "checked_at": peerswarm::models::now_iso()}),
            { let mut v = row("idle", false); v["result"] = json!("outdated"); v }, json!("damaged")] {
            save(&l, v.clone());
            assert_eq!((checks(&mut l, 2), other(&l).as_deref()), (0, Some("quota")), "{v}");
        }
        db::delete_meta(&l.peer.conn, "screen_state.claude").unwrap();
        l.peer.ws.config.alerts.screen_check = false;
        assert_eq!((checks(&mut l, 2), other(&l).as_deref()), (0, Some("quota")), "missing and off");
        l.peer.ws.config.alerts.screen_check = true;
        // Another label is a new alert. It has the same tag, so it replaces the older notification.
        later();
        save(&l, row("login", true));
        assert_eq!((checks(&mut l, 2), other(&l).as_deref()), (1, Some("login")));
        let tags: Vec<String> = l.pushes.lock().unwrap().iter().map(|p| format!("{}|{}|{}|{}", p.title, p.body, p.tag, p.url)).collect();
        assert!(tags.len() == 2 && tags[0] == tags[1] && !tags[0].contains("login") && !tags[0].contains("quota"), "{tags:?}");
        // Then it's working: it ends, and nothing is sent.
        later();
        save(&l, row("working", false));
        assert_eq!((checks(&mut l, 2), other(&l)), (0, None));
        // CHECK sees a prompt that DS saw first: one alert.
        later();
        save(&l, row("approval", true));
        assert_eq!(checks(&mut l, 1), 1);
        let first = id(&l.peer.conn);
        assert_eq!((l.see(&ask("example one", "Example reason"), 3), id(&l.peer.conn)), (0, first));
        assert!(saved(&l.peer.conn, "claude").unwrap()["ds"].is_null(), "CHECK sees it now");
        let log = std::fs::read_to_string(&l.peer.ws.swarm_log_path).unwrap();
        assert!(!log.contains("quota") && !log.contains("login"), "labels are not added to logs");
    });
}

/// Every place in a JSON value that has `word`, such as `peers[claude].status_evidence`. A list entry is named by its ID.
fn places(v: &Value, path: &str, word: &str, out: &mut std::collections::BTreeSet<String>) {
    match v {
        Value::String(s) if s.contains(word) => { out.insert(path.to_string()); }
        Value::Array(a) => a.iter().for_each(|x| places(x, &format!("{path}[{}]", x["id"].as_str().unwrap_or("")), word, out)),
        Value::Object(o) => o.iter().for_each(|(k, x)| {
            if k.contains(word) { out.insert(format!("{path}.<key>")); }
            places(x, &format!("{path}.{k}"), word, out)
        }),
        _ => {}
    }
}

/// Prompt text was already kept in a few places, and #270 adds only the redacted triggering alert evidence. `peers.status_evidence` has up to 3
/// rows above the question, so with a short reason it has the command too (with known secrets removed). This names each of them exactly, and
/// fails if the text is anywhere else. It doesn't show that nothing leaks.
#[test]
fn prompt_text_is_only_where_authorized() {
    in_own_process("reminders::prompt_text_is_only_where_authorized", || {
        let mut l = Live::start();
        std::env::set_var(tmux::ENV_TEST_TMUX_ROOT, l.peer.tmux.root_dir());
        std::env::set_var(tmux::ENV_TEST_TMUX_SOCKET, l.peer.tmux.socket_path());
        let text = ask(&format!("{COMMAND} {}", secret()), &format!("Example {REASON}"));
        assert_eq!(l.see(&text, 2), 1);
        set_due(&l.peer.conn, "claude", 0);
        assert_eq!(l.see(&text, 2), 1);
        let web = Web::start(&l.peer.ws);
        let cookie = web.sign_in(&l.peer.ws);
        let signed_in = [cookie.as_str(), CSRF];
        let alerts = web.send("POST", "/api/operator/prompt/alerts", &signed_in, r#"{"peer":"claude"}"#).2;
        let detail: Value = serde_json::from_str(&alerts).unwrap();
        let evidence = detail["alerts"][0]["evidence"]["screen"].as_str().expect("redacted evidence");
        assert!(evidence.contains(COMMAND) && evidence.contains(REASON) && !evidence.contains("QZxj7KVw"));
        assert!(!alerts.contains("QZxj7KVw"));
        web.send("POST", "/api/operator/prompt/seen", &signed_in, &json!({"peer": "claude", "id": COMMAND}).to_string());
        web.send("POST", "/api/operator/prompt/seen", &signed_in, &json!({"peer": "claude", "id": id(&l.peer.conn)}).to_string());
        l.check();

        let secret = "QZxj7KVw";
        let mut db_places = std::collections::BTreeSet::new();
        let tables: Vec<String> = l.peer.conn.prepare("SELECT name FROM sqlite_master WHERE type='table'").unwrap()
            .query_map([], |r| r.get(0)).unwrap().map(|r| r.unwrap()).collect();
        for table in &tables {
            let mut rows = l.peer.conn.prepare(&format!("SELECT * FROM \"{table}\"")).unwrap();
            let names: Vec<String> = rows.column_names().iter().map(|s| s.to_string()).collect();
            let mut rows = rows.query([]).unwrap();
            while let Some(row) = rows.next().unwrap() {
                for (i, name) in names.iter().enumerate() {
                    let value = match row.get_ref(i).unwrap() {
                        rusqlite::types::ValueRef::Text(b) | rusqlite::types::ValueRef::Blob(b) => String::from_utf8_lossy(b).to_string(),
                        _ => continue,
                    };
                    for (kind, word) in [("command", COMMAND), ("reason", REASON), ("secret", secret)] {
                        // The first column names the row, so a copy in another row isn't allowed either.
                        let first = match row.get_ref(0).unwrap() { rusqlite::types::ValueRef::Text(b) => String::from_utf8_lossy(b).to_string(), _ => "?".into() };
                        if value.contains(word) { db_places.insert(format!("{table}[{first}].{name} {kind}")); }
                    }
                }
            }
        }
        let allowed = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<std::collections::BTreeSet<_>>();
        println!("APPROVAL database places: {db_places:?}");
        assert_eq!(db_places, allowed(&["pane_snapshots[claude].ansi_content command", "pane_snapshots[claude].ansi_content reason", "pane_snapshots[claude].ansi_content secret",
            "pane_snapshots[claude].plain_content command", "pane_snapshots[claude].plain_content reason", "pane_snapshots[claude].plain_content secret",
            "peers[claude].status_evidence command", "peers[claude].status_evidence reason",
            "schema_meta[prompt_alert.claude].value command", "schema_meta[prompt_alert.claude].value reason"]));
        // Every file PeerSwarm wrote, except the database itself and the fake CLI's own screen.
        let mut folders = vec![l.peer.ws.work_dir.clone()];
        let mut files = 0;
        while let Some(folder) = folders.pop() {
            for entry in std::fs::read_dir(folder).unwrap().flatten() {
                let path = entry.path();
                if path.is_dir() { folders.push(path); continue }
                if path.file_name().unwrap().to_string_lossy().starts_with("peerswarm.db") { continue }
                files += 1;
                let text = String::from_utf8_lossy(&std::fs::read(&path).unwrap()).to_string();
                for word in [COMMAND, REASON, secret] { assert!(!text.contains(word), "{} has {word}", path.display()); }
            }
        }
        assert!(files >= 2, "the log and the keys");
        for p in l.pushes.lock().unwrap().iter() {
            for word in [COMMAND, REASON, secret] { assert!(!format!("{p:?}").contains(word)); }
        }
        // Every other answer the page reads. The service worker keeps only the snapshot (`sw.js`).
        let mut api = std::collections::BTreeSet::new();
        for path in ["/api/snapshot", "/api/snapshot?slim=1", "/api/snapshot?slim=1&bounded=1", "/api/series", "/api/history?kind=items", "/api/history?kind=merges",
            "/api/panes", "/api/peer?id=claude", "/api/replay?hours=6", "/api/operator/asks", "/api/operator/session"] {
            let (code, head, body) = web.send("GET", path, &[cookie.as_str(), "Accept-Encoding: identity"], "");
            assert_eq!(code, 200, "{path}");
            let body: Value = if head.contains("Content-Encoding: gzip") { read_plain(&web, path, &cookie) } else { serde_json::from_str(&body).unwrap() };
            for (kind, word) in [("command", COMMAND), ("reason", REASON), ("secret", secret)] {
                let mut found = std::collections::BTreeSet::new();
                places(&body, "", word, &mut found);
                api.extend(found.into_iter().map(|f| format!("{path} {f} {kind}")));
            }
        }
        for (event, body) in read_stream(&web, &cookie) {
            for (kind, word) in [("command", COMMAND), ("reason", REASON), ("secret", secret)] {
                let mut found = std::collections::BTreeSet::new();
                places(&body, "", word, &mut found);
                api.extend(found.into_iter().map(|f| format!("/api/stream {event} {f} {kind}")));
            }
        }
        let (code, _, body) = web.send("GET", "/api/stream?slim=1&hb=1", &[], "");
        assert!(code == 401 && ![COMMAND, REASON, secret].iter().any(|w| body.contains(w)), "signed out: {code}");
        println!("APPROVAL API places: {api:?}");
        assert_eq!(api, allowed(&["/api/stream panes .panes.claude.ansi_content command", "/api/stream panes .panes.claude.ansi_content reason",
            "/api/stream panes .panes.claude.plain_content command", "/api/stream panes .panes.claude.plain_content reason",
            "/api/panes .panes.claude.ansi_content command", "/api/panes .panes.claude.ansi_content reason",
            "/api/panes .panes.claude.plain_content command", "/api/panes .panes.claude.plain_content reason",
            "/api/snapshot .peers[claude].status_evidence command", "/api/snapshot .peers[claude].status_evidence reason",
            "/api/snapshot?slim=1 .peers[claude].status_evidence command", "/api/snapshot?slim=1 .peers[claude].status_evidence reason",
            "/api/snapshot?slim=1&bounded=1 .peers[claude].status_evidence command", "/api/snapshot?slim=1&bounded=1 .peers[claude].status_evidence reason"]));
    });
}

/// The signed-in stream, until it has sent a tick and the panes (#528: an `hb=1` stream never sends the snapshot; the
/// page reads it from `/api/snapshot`, checked above).
fn read_stream(web: &Web, cookie: &str) -> Vec<(String, Value)> {
    use std::io::{BufRead, BufReader};
    let mut s = TcpStream::connect(web.addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    write!(s, "GET /api/stream?slim=1&hb=1 HTTP/1.1\r\nHost: localhost:{}\r\n{cookie}\r\n\r\n", web.addr.port()).unwrap();
    let (mut event, mut events) = (String::new(), Vec::new());
    for line in BufReader::new(s).lines() {
        let line = line.unwrap();
        if let Some(name) = line.strip_prefix("event: ") { event = name.to_string(); }
        if let Some(data) = line.strip_prefix("data: ") { events.push((event.clone(), serde_json::from_str(data).unwrap())); }
        if ["tick", "panes"].iter().all(|want| events.iter().any(|(e, _)| e == want)) { break }
    }
    events
}

/// The same answer without compression.
fn read_plain(web: &Web, path: &str, cookie: &str) -> Value {
    let mut s = TcpStream::connect(web.addr).unwrap();
    write!(s, "GET {path} HTTP/1.1\r\nHost: localhost:{}\r\n{cookie}\r\n\r\n", web.addr.port()).unwrap();
    let mut text = String::new();
    s.read_to_string(&mut text).unwrap();
    serde_json::from_str(text.split_once("\r\n\r\n").unwrap().1).unwrap()
}

/// A real server process. Its heartbeat shows whether its collector still works.
#[test]
fn the_heartbeat_follows_only_the_collectors_core_steps() {
    let peer = FakeUsagePeer::start_sized("claude", SCREEN_CLI, (80, 50), &[("screen", "Example no prompt")]);
    let config = peer.ws.repo_root.join("peerswarm.toml");
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(&config, format!("{text}\n[dashboard]\npoll_interval_secs = 1\n")).unwrap();
    // A fake `ssh` that always fails, and a job on that host.
    let bin = peer.ws.repo_root.join("fake-bin");
    std::fs::create_dir(&bin).unwrap();
    for (name, code) in [("ssh", 255), ("systemctl", 1), ("systemd-run", 1)] {
        let path = bin.join(name);
        std::fs::write(&path, format!("#!/bin/sh\necho {name} >> '{}/calls.log'\nexit {code}\n", bin.display())).unwrap();
        std::fs::set_permissions(&path, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
    }
    let mut cmd = Command::new(bin_path());
    peer.tmux.configure_child_cmd(&mut cmd);
    cmd.env("PATH", format!("{}:{}", bin.display(), std::env::var("PATH").unwrap()))
        .arg("--root").arg(&peer.ws.repo_root)
        .args(["serve", "--bind", "127.0.0.1", "--port", "0", "--no-watchdog", "--no-usage-probe", "--no-auto-failover", "--no-gh-watch"])
        .stdout(std::process::Stdio::null()).stderr(std::process::Stdio::null());
    let mut running = ChildGroupGuard::spawn(&mut cmd);
    let path = peer.ws.work_dir.join("server-heartbeat.json");
    let beat = || std::fs::read_to_string(&path).ok();
    let moves = |why: &str| for _ in 0..3 { let last = beat(); until(&format!("no heartbeat: {why}"), 30, || beat().is_some() && beat() != last); };
    let stops = |why: &str| {
        thread::sleep(Duration::from_millis(2500)); // the pass that was already running
        let last = beat();
        thread::sleep(Duration::from_secs(5));
        assert_eq!(beat(), last, "still a heartbeat: {why}");
    };
    let sql = |text: &str| { let c = rusqlite::Connection::open(&peer.ws.db_path).unwrap(); c.busy_timeout(Duration::from_secs(10)).unwrap(); c.execute_batch(text).unwrap() };
    moves("normal passes, with two coordinators that have no pane");
    let first: Value = serde_json::from_str(&beat().unwrap()).unwrap();
    assert!(proc_util::is_process_alive(first["pid"].as_i64().unwrap(), first["ticks"].as_i64().unwrap()));
    assert_eq!(std::os::unix::fs::PermissionsExt::mode(&std::fs::metadata(&path).unwrap().permissions()) & 0o777, 0o600);
    // These don't stop it.
    let now = peerswarm::models::now_iso();
    sql(&format!("INSERT INTO jobs(name,unit_name,host,workdir,command,log_path,exit_file,status,started_at,exec_mode,remote_phase) VALUES('example','peerswarm-example','offline-host','/tmp','true','/tmp/example.log','/tmp/example.exit','running','{now}','remote_supervised','reconciling')"));
    moves("a remote host is offline");
    let calls = std::fs::read_to_string(bin.join("calls.log")).unwrap_or_default();
    assert!(!calls.is_empty(), "the remote job was never checked");
    sql("DELETE FROM jobs");
    let (session, _) = peer.ws.tmux_session_for("claude");
    peer.tmux(&["set-hook", "-g", "after-display-message", &format!("rename-session -t '{session}' example-hidden")]);
    moves("a coordinator's screen can't be read, then its pane isn't found");
    peer.tmux(&["set-hook", "-gu", "after-display-message"]);
    peer.tmux(&["rename-session", "-t", "example-hidden", &session]);
    sql("CREATE TRIGGER example BEFORE INSERT ON pane_snapshots BEGIN SELECT RAISE(ABORT,'example'); END");
    moves("an optional step fails every time");
    sql("DROP TRIGGER example");
    // These do.
    sql("UPDATE schema_meta SET value=x'00ff' WHERE key='server_prompt.claude'");
    stops("a database read fails");
    sql("UPDATE schema_meta SET value='none' WHERE key='server_prompt.claude'");
    moves("the read works again");
    sql("CREATE TRIGGER example BEFORE UPDATE OF status ON peers BEGIN SELECT RAISE(ABORT,'example'); END");
    stops("a required write fails");
    sql("DROP TRIGGER example");
    moves("the write works again");
    // The private tmux server stops answering, so the collector waits for it. Other threads still work.
    let out = Command::new("tmux").arg("-S").arg(peer.tmux.socket_path()).args(["display-message", "-p", "#{pid}"]).output().unwrap();
    let pid: i32 = String::from_utf8_lossy(&out.stdout).trim().parse().unwrap();
    assert!(pid > 1 && proc_util::read_proc_stat(pid as i64).unwrap().comm.starts_with("tmux"));
    assert_eq!(unsafe { libc::kill(pid, libc::SIGSTOP) }, 0);
    let stuck = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        stops("a step is stuck");
        assert!(proc_util::is_process_alive(first["pid"].as_i64().unwrap(), first["ticks"].as_i64().unwrap()), "the server is still running");
    }));
    assert_eq!(unsafe { libc::kill(pid, libc::SIGCONT) }, 0);
    if let Err(e) = stuck { std::panic::resume_unwind(e) }
    moves("the step is no longer stuck");
    running.terminate_and_wait();
    let log = std::fs::read_to_string(&peer.ws.swarm_log_path).unwrap();
    for step in ["read the saved prompt", "check a coordinator"] {
        assert_eq!(log.matches(&format!("No heartbeat, because these steps failed: {step}")).count(), 1, "{step}: logged once, not every pass");
    }
}

/// A fake model server on loopback. It counts calls, and answers each with an error or never answers. No real model.
fn fake_model(hang: bool) -> (u16, Arc<AtomicU64>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let calls: Arc<AtomicU64> = Arc::default();
    let count = Arc::clone(&calls);
    thread::spawn(move || {
        let mut kept = Vec::new();
        for mut stream in listener.incoming().flatten() {
            let mut buf = [0u8; 4096];
            if !matches!(stream.read(&mut buf), Ok(n) if n > 0) { continue }
            count.fetch_add(1, Ordering::SeqCst);
            if hang { kept.push(stream); continue }
            let _ = stream.write_all(b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
        }
    });
    (port, calls)
}

/// A real server process with its summarizer on, whose only model is the fake one.
fn server_with_summaries(peer: &FakeUsagePeer, model_port: u16) -> ChildGroupGuard {
    let (config, key) = (peer.ws.repo_root.join("peerswarm.toml"), peer.ws.repo_root.join("example.key"));
    std::fs::write(&key, "example-model-key").unwrap();
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(&config, format!("{text}\n[dashboard]\npoll_interval_secs = 1\n\n[summarizer]\nenabled = true\napi_base = \"http://127.0.0.1:{model_port}\"\nmodel = \"example\"\napi_key_env = \"\"\napi_key_file = \"{}\"\n", key.display())).unwrap();
    let mut cmd = Command::new(bin_path());
    peer.tmux.configure_child_cmd(&mut cmd);
    cmd.env("PEERSWARM_TEST_PUSH_PLAIN_LOOPBACK", "1").arg("--root").arg(&peer.ws.repo_root)
        .args(["serve", "--bind", "127.0.0.1", "--port", "0", "--no-watchdog", "--no-usage-probe", "--no-auto-failover", "--no-gh-watch"])
        .stdout(std::process::Stdio::null()).stderr(std::process::Stdio::null());
    ChildGroupGuard::spawn(&mut cmd)
}

/// The whole path, with no model: the real screen check proves an exact unsent nudge, saves its row, and the collector
/// sends one alert. After `FRESH` seconds, only the real matching hash can confirm it.
#[test]
fn a_real_server_alerts_once_for_an_exact_nudge_and_its_hash_keeps_it_open() {
    let peer = FakeUsagePeer::start_sized("claude", SCREEN_CLI, (80, 50), &[("screen", "Example no prompt")]);
    let receiver = Receiver::start();
    subscribe(&peer.ws, &peer.conn, receiver.port, "ok");
    let (port, _calls) = fake_model(false);
    let mut running = server_with_summaries(&peer, port);
    until("the server never checked", 20, || db::get_meta(&peer.conn, "server_prompt.claude").is_some());
    // The whole idle screen, with the nudge as its draft, and the cursor just after it.
    let nudge = "You have 3 unread peerswarm message(s). Run `peerswarm mail inbox --peer claude --unread`.";
    let (first, second) = nudge.split_at(nudge[..76].rfind(' ').unwrap());
    let rule = "─".repeat(80);
    let mut rows: Vec<String> = (0..44).map(|i| format!("  Example output line {i}")).collect();
    rows.extend(["".into(), rule.clone(), format!("❯\u{a0}{first}"), format!("  {}", second.trim_start()), rule, "  ⏵⏵ bypass permissions on (shift+tab to cycle)".into()]);
    assert_eq!(rows.len(), 50);
    let column = rows[47].chars().count() + 1;
    std::fs::write(peer.dir.join("screen.next"), format!("{}\x1b[48;{column}H", rows.join("\n"))).unwrap();
    std::fs::rename(peer.dir.join("screen.next"), peer.dir.join("screen")).unwrap();
    let state = || db::get_meta(&peer.conn, "screen_state.claude").map(|v| serde_json::from_str::<Value>(&v).unwrap());
    until("the nudge was never proven", 60, || state().is_some_and(|v| v["state"] == "draft"));
    let row = state().unwrap();
    assert!(row["result"] == "ok" && row["needs_person"] == true && row["v"] == 1, "{row}");
    let other = || saved_row(&peer.conn, "claude").map(|v| v["other"].clone()).unwrap_or(Value::Null);
    until("no alert", 20, || receiver.paths().len() == 1);
    let alert = other();
    assert_eq!(alert["ds"]["label"], "draft");
    // Its row isn't saved again. So after 30 seconds, only its matching hash confirms the alert.
    let sent = alert["first"]["at"].as_i64().unwrap();
    until("the hash never confirmed it", 70, || other()["ds"]["confirmed"].as_i64().is_some_and(|at| at > sent + 35));
    assert_eq!((state().unwrap(), other()["id"].clone(), receiver.paths().len()), (row, alert["id"].clone(), 1), "one alert, and one row");
    running.terminate_and_wait();
    let log = std::fs::read_to_string(&peer.ws.swarm_log_path).unwrap();
    assert!(!log.contains("unread peerswarm message") && !log.contains("draft"), "no screen text or label in the log");
}

/// The summarizer has its own thread. A model that doesn't answer can't stop the prompt check or the heartbeat.
#[test]
fn a_slow_model_call_doesnt_stop_the_prompt_check_or_the_heartbeat() {
    let peer = FakeUsagePeer::start_sized("claude", SCREEN_CLI, (80, 50), &[("screen", "Example no prompt")]);
    let receiver = Receiver::start();
    subscribe(&peer.ws, &peer.conn, receiver.port, "ok");
    let (port, calls) = fake_model(true);
    let mut running = server_with_summaries(&peer, port);
    until("no model call started", 60, || calls.load(Ordering::SeqCst) == 1);
    let started = Instant::now();
    let path = peer.ws.work_dir.join("server-heartbeat.json");
    let beat = || std::fs::read_to_string(&path).ok();
    for _ in 0..3 { let last = beat(); until("no heartbeat during the call", 10, || beat().is_some() && beat() != last); }
    show_text(&peer.dir, &peer.target, &ask("example one", "Example reason"));
    until("no alert during the call", 10, || receiver.paths().len() == 1);
    let last = beat();
    until("no heartbeat after the alert", 10, || beat() != last);
    // Its read limit is 20 seconds. Only one call started, so it was still waiting the whole time.
    let took = started.elapsed();
    assert!(took < Duration::from_secs(19) && calls.load(Ordering::SeqCst) == 1, "{took:?}, {} calls", calls.load(Ordering::SeqCst));
    println!("APPROVAL slow model: 4 heartbeats and an alert in {took:?}, during one call that never answered");
    running.terminate_and_wait();
}

/// Real watcher processes, all for the same 75 seconds.
#[test]
fn the_watcher_alerts_when_the_heartbeat_stops() {
    let receiver = Receiver::start();
    let cases = ["sent", "no devices", "locked database", "missing database", "planned restart", "healthy"];
    // Set up all workspaces before spawning watchers so case #0 ("sent") does not burn part of its
    // 60-second heartbeat window while later workspaces run `git init`/DB/CLI setup.
    let mut prepared = Vec::new();
    for case in cases {
        let (tmp, ws, conn) = workspace();
        if case != "no devices" { subscribe(&ws, &conn, receiver.port, &format!("ok-{}", case.replace(' ', "-"))); }
        let (pid, ticks) = proc_util::current_pid_and_ticks();
        let beat = move |ws: &Workspace, pass: u64| std::fs::write(ws.work_dir.join("server-heartbeat.json"), json!({"pid": pid, "ticks": ticks, "pass": pass}).to_string()).unwrap();
        beat(&ws, 1);
        if case == "locked database" { conn.execute_batch("BEGIN IMMEDIATE").unwrap(); }
        if case == "missing database" { std::fs::rename(&ws.db_path, ws.db_path.with_extension("moved")).unwrap(); }
        if case == "planned restart" {
            assert_eq!(cli(&ws, true, &["server-watch", "--planned-restart"]).code, Some(0));
            let again = cli(&ws, true, &["server-watch", "--planned-restart"]);
            assert!(again.code == Some(1) && again.err.contains("can't be extended"), "{}", again.err);
        }
        let before: Vec<(String, String)> = if case == "sent" { vec![] } else { db_rows(&conn) };
        prepared.push((case, tmp, ws, conn, beat, before));
    }
    let started = Instant::now();
    let mut running = Vec::new();
    for (case, tmp, ws, conn, beat, before) in prepared {
        let mut cmd = cli_cmd(&ws.repo_root, true);
        let out = std::fs::File::create(ws.repo_root.join("watch.out")).unwrap();
        cmd.arg("server-watch").stdout(out).stderr(std::process::Stdio::null());
        running.push((case, ChildGroupGuard::spawn(&mut cmd), tmp, ws, conn, beat, before));
    }
    // A second watcher in the same place refuses to start.
    let ws = running[0].3.clone();
    let said = |ws: &Workspace| std::fs::read_to_string(ws.repo_root.join("watch.out")).unwrap();
    until("the watcher didn't start", 10, || said(&ws).contains("watching the server's heartbeat"));
    let second = cli(&ws, true, &["server-watch"]);
    assert!(second.code == Some(1) && second.err.contains("already running"), "{}", second.err);
    let mut checked_before_limit = false;
    for pass in 2..=26 {
        thread::sleep(Duration::from_secs(3));
        let r = running.iter().find(|r| r.0 == "healthy").unwrap();
        (r.5)(&r.3, pass);
        let elapsed = started.elapsed();
        if elapsed < Duration::from_secs(55) {
            assert!(receiver.paths().is_empty(), "nothing before 60 seconds ({elapsed:?}): {:?}", receiver.paths());
            if elapsed >= Duration::from_secs(45) {
                checked_before_limit = true;
            }
        }
    }
    assert!(checked_before_limit, "should have verified no alert between 45s and 55s");
    assert_eq!(receiver.paths(), ["ok-locked-database", "ok-sent"], "one alert each");
    for (case, child, _tmp, ws, conn, _, before) in &mut running {
        child.terminate_and_wait();
        let out = said(ws);
        let want = match *case {
            "sent" => "the push service accepted the alert",
            "no devices" => "alert not sent, because no devices are set up for alerts",
            "missing database" => "alert not sent, because the database or push keys couldn't be read",
            "planned restart" | "healthy" | "locked database" => "watching",
            _ => unreachable!(),
        };
        assert!(out.contains(want), "{case}: {out}");
        assert!(!out.contains("127.0.0.1") && !out.contains("QZxj"), "{out}");
        if *case == "missing database" { assert!(!ws.db_path.exists(), "it never creates a database"); }
        if matches!(*case, "no devices" | "planned restart" | "healthy") { assert_eq!(&db_rows(conn), before, "{case}: nothing in the database changed"); }
    }
    // Off: it stops at once, without an error.
    let (_tmp, ws, _conn) = workspace();
    let config = ws.repo_root.join("peerswarm.toml");
    std::fs::write(&config, format!("{}\n[alerts]\nserver_watch = false\n", std::fs::read_to_string(&config).unwrap())).unwrap();
    let off = cli(&ws, true, &["server-watch"]);
    assert!(off.code == Some(0) && off.out.contains("server-watch is off"), "{}", off.out);
    let none = cli(&ws, true, &["server-watch", "--planned-restart"]);
    assert!(none.code == Some(1) && none.err.contains("no heartbeat from a running server"), "{}", none.err);
}

fn db_rows(conn: &rusqlite::Connection) -> Vec<(String, String)> {
    let mut rows: Vec<(String, String)> = conn.prepare("SELECT key, CAST(value AS TEXT) FROM schema_meta").unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?))).unwrap().map(|r| r.unwrap()).collect();
    rows.extend(["events", "push_subscriptions", "messages"].map(|t| (t.to_string(), count(conn, &format!("SELECT COUNT(*) FROM {t}")).to_string())));
    rows.push(("devices".into(), conn.prepare("SELECT COALESCE(last_sent_at,'')||COALESCE(last_error,'') FROM push_subscriptions").unwrap()
        .query_map([], |r| r.get::<_, String>(0)).unwrap().map(|r| r.unwrap()).collect()));
    rows
}
