//! Private tmux servers, fake CLIs and a made-up home only.

use super::*;
use crate::tmux::ScopedTestTmuxSocket;
use std::io::{Read, Write};
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::sync::Mutex;

const IDLE: &str = "────────────────────\n❯\u{a0}\n────────────────────\n  ⏵⏵ bypass permissions on (shift+tab to cycle)\n";
const BUSY: &str = "✻ Working… (12s)\n────────────────────\n❯\u{a0}\n────────────────────\n  ⏵⏵ bypass permissions on (shift+tab to cycle) · esc to interrupt\n";
const ORIGIN: &str = "https://dash.example.test";
const OLD: &str = "old-session-id";

/// A fake Claude. It draws `screen`, writes its new session's file unless `silent` is there, and
/// records what is typed. With `dies` it exits at once.
const CLI: &str = r#"#!/bin/sh
cd "$(dirname "$0")"
echo "$@" >> args
[ -e dies ] && exit 1
while [ $# -gt 0 ]; do [ "$1" = --session-id ] && sid=$2; shift; done
[ -n "$sid" ] && [ ! -e silent ] && echo '{"type":"user"}' > "$(cat projects)/$sid.jsonl"
cat screen
stty raw -echo; exec cat >> keys
"#;

struct Fx {
    // Dropped first, while the folder is still there.
    scratch: ScopedTestTmuxSocket,
    tmp: tempfile::TempDir,
    ws: Workspace,
    conn: Connection,
    projects: PathBuf,
}

fn fx() -> Fx {
    use std::os::unix::fs::PermissionsExt;
    let mut scratch = ScopedTestTmuxSocket::new().unwrap();
    scratch.preflight_start_scratch_server("rotation-sentinel").unwrap();
    assert!(tmux::tmux_cmd(&["set-option", "-g", "default-size", "80x50"]).unwrap().status.success());
    let tmp = tempfile::TempDir::new().unwrap();
    let root = tmp.path().join("repo");
    std::fs::create_dir_all(&root).unwrap();
    let cli = tmp.path().join("fake-cli.sh");
    std::fs::write(&cli, CLI).unwrap();
    std::fs::set_permissions(&cli, std::fs::Permissions::from_mode(0o755)).unwrap();
    std::fs::write(tmp.path().join("screen"), IDLE).unwrap();
    let peers: String = ["claude", "codex"]
        .map(|p| format!("[peers.{p}]\ncli = \"{p}\"\nvendor = \"example\"\nmodel = \"example\"\nexecutable = \"{}\"\n\n", cli.display()))
        .concat();
    std::fs::write(
        root.join("peerswarm.toml"),
        format!("[project]\nname = \"t\"\nmaster = \"codex\"\nstate_dir = \"peerswarm.state\"\n[dashboard]\npublic_origin = \"{ORIGIN}\"\n[watchdog]\nready_timeout_secs = 5\nsession_rotate_warn_mb = 1\nsession_rotate_warn_days = 7\n[tmux]\nlayout = \"sessions\"\nsession_name = \"t\"\n\n{peers}"),
    )
    .unwrap();
    let ws = Workspace::discover(Some(&root)).unwrap();
    crate::state::init_workspace(&ws, true).unwrap();
    let main = ws.peer_main_worktree("claude");
    std::fs::create_dir_all(&main).unwrap();
    let home = tmp.path().join("home");
    let projects = home.join(".claude/projects").join(usage::encode_claude_project_dir(&main));
    std::fs::create_dir_all(&projects).unwrap();
    std::fs::write(tmp.path().join("projects"), projects.display().to_string()).unwrap();
    TEST_HOMES.lock().unwrap().push((ws.repo_root.clone(), home));
    let conn = db::open_workspace_db(&ws).unwrap();
    conn.execute("UPDATE peers SET desired_state = 'running'", []).unwrap();
    let mut f = Fx { scratch, tmp, ws, conn, projects };
    f.old_session();
    f
}

impl Fx {
    /// A running Claude on an old session, with its notice from the real check.
    fn old_session(&mut self) {
        self.write_old();
        self.conn.execute("UPDATE peers SET session_id = ?1 WHERE id = 'claude'", [OLD]).unwrap();
        let (session, window) = self.ws.tmux_session_for("claude");
        self.scratch.track_session(&session);
        let cli = self.path("fake-cli.sh").display().to_string();
        tmux::create_owned_session_for_test(&self.ws, &session, window.as_deref(), self.tmp.path(), &cli).unwrap();
        self.until("the fake CLI's screen", |f| tmux::probe_peer_health(&f.ws, &f.conn, "claude").unwrap().status == "idle");
        assert_eq!(self.evaluate().len(), 1);
    }
    fn write_old(&self) {
        std::fs::write(self.projects.join(format!("{OLD}.jsonl")), "{\"timestamp\":\"2020-01-01T00:00:00Z\"}\n").unwrap();
    }
    fn evaluate(&self) -> Vec<OperatorNoticeRecord> {
        usage::evaluate_session_rotation_notices_in_home(&home(&self.ws), &self.ws, &self.conn, Utc::now()).unwrap()
    }
    fn until(&self, what: &str, done: impl Fn(&Fx) -> bool) {
        let began = std::time::Instant::now();
        while !done(self) {
            assert!(began.elapsed() < Duration::from_secs(40), "never happened: {what}");
            std::thread::sleep(Duration::from_millis(50));
        }
    }
    fn path(&self, name: &str) -> PathBuf {
        self.tmp.path().join(name)
    }
    fn put(&self, name: &str, text: &str) {
        std::fs::write(self.path(name), text).unwrap();
    }
    /// The running CLI draws another screen.
    fn draw(&self, screen: &str) {
        let tty = tmux::tmux_cmd(&["display-message", "-p", "-t", &self.ws.tmux_target_for("claude"), "#{pane_tty}"]).unwrap();
        let tty = String::from_utf8_lossy(&tty.stdout).trim().to_string();
        std::fs::write(Path::new(&tty), format!("\x1b[2J\x1b[H{}", screen.replace('\n', "\r\n"))).unwrap();
        let busy = screen == BUSY;
        self.until("the new screen", |f| (tmux::probe_peer_health(&f.ws, &f.conn, "claude").unwrap().status == "busy") == busy);
    }
    fn pid(&self) -> Option<i64> {
        pane_pid(&self.ws, "claude")
    }
    fn id(&self) -> i64 {
        self.conn.query_row("SELECT MAX(id) FROM operator_notices WHERE transition = ?1", [TRANSITION], |r| r.get(0)).unwrap()
    }
    fn notice(&self) -> OperatorNoticeRecord {
        notice(&self.conn, self.id()).unwrap().unwrap()
    }
    fn rotation(&self) -> Rotation {
        rotation_of(&self.notice()).unwrap()
    }
    fn state(&self) -> String {
        self.rotation().state
    }
    /// A start that only collects what it would run.
    fn ask(&self, mode: &str, rid: &str) -> (u16, Value, Vec<Job>) {
        let mut jobs = Vec::new();
        let (status, body) = start(&self.ws, &self.conn, &json!({ "notice_id": self.id(), "mode": mode, "request_id": rid }), "test", &mut |j| jobs.push(j));
        (status, body, jobs)
    }
    fn tick(&self) -> (bool, Vec<Job>) {
        let mut jobs = Vec::new();
        let changed = tick(&self.ws, &self.conn, &mut |j| jobs.push(j));
        (changed, jobs)
    }
    fn set(&self, field: &str, value: &str) {
        self.set_on(self.id(), field, value);
    }
    fn set_on(&self, id: i64, field: &str, value: &str) {
        self.conn
            .execute("UPDATE operator_notices SET details_json = json_set(details_json, ?1, json(?2)) WHERE id = ?3", params![format!("$.rotation.{field}"), value, id])
            .unwrap();
    }
    fn rotate(&self, job: &Job) {
        run(&self.ws, job, &|conn| restart(&self.ws, conn, job));
    }
    fn subagent(&self, status: &str) {
        self.conn
            .execute(
                "INSERT OR REPLACE INTO subagents (id, peer_id, name, status, started_at, last_seen_at) VALUES ('claude:a', 'claude', 'a', ?1, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')",
                [status],
            )
            .unwrap();
    }
}

fn code(body: &Value) -> &str {
    body["code"].as_str().unwrap_or("")
}

#[test]
fn now_starts_a_new_session_with_its_handoff_and_the_old_notice_cannot_do_it_again() {
    let f = fx();
    assert_eq!(f.notice().url, format!("/?inbox=1#rotate/{}", f.id()), "the push opens the confirm step");
    let old = f.pid().unwrap();
    let (status, body, jobs) = f.ask("now", "press0001");
    assert_eq!((status, &body["already_running"], jobs.len()), (200, &json!(false), 1), "{body}");
    assert_eq!((f.state().as_str(), f.rotation().step.as_deref()), ("rotating", Some("stopping")));
    assert!(body["rotation"].get("owner").is_none());
    f.rotate(&jobs[0]);
    let r = f.rotation();
    assert_eq!((r.state.as_str(), &r.warning, &r.error, &r.owner), ("done", &None, &None, &None), "{r:?}");
    assert!(f.notice().read_at.is_some());
    assert!(Path::new(r.handoff_path.as_deref().unwrap()).is_file());
    assert_ne!(f.pid().unwrap(), old);
    let typed = std::fs::read_to_string(f.path("keys")).unwrap();
    assert!(typed.contains("to fresh session") && typed.contains("session rotation"), "{typed}");
    // The same press again, a new press, and another notice about the same old session.
    assert_eq!(f.ask("now", "press0001").1["already_received"], true);
    let (status, body, jobs) = f.ask("now", "press0002");
    assert_eq!((status, code(&body), jobs.len()), (409, "already_rotated", 0));
    f.conn.execute("UPDATE operator_notices SET details_json = json_remove(details_json, '$.rotation')", []).unwrap();
    let (status, body, jobs) = f.ask("idle", "press0003");
    assert_eq!((status, code(&body), jobs.len()), (409, "already_rotated", 0));
}

#[test]
fn a_new_session_that_has_not_written_its_file_yet_still_counts() {
    let f = fx();
    f.put("silent", "");
    std::thread::sleep(Duration::from_secs(1));
    tmux::restart_peers(&f.ws, &f.conn, Some("claude"), false, true, false, "by hand").unwrap();
    let (status, body, _) = f.ask("now", "press0001");
    assert_eq!((status, code(&body)), (409, "already_rotated"), "{body}");
    assert!(f.notice().details.get("rotation").is_none());
}

/// tmux renames a window nobody named when its CLI ends, between the stop and the new start. The restart
/// refused that as another window, after it had already stopped the CLI.
#[test]
fn tmux_renaming_the_window_of_the_stopped_cli_does_not_leave_the_peer_down() {
    let f = fx();
    assert!(tmux::tmux_cmd(&["set-hook", "-g", "pane-died", "rename-window renamed-by-tmux"]).unwrap().status.success());
    let (_, _, jobs) = f.ask("now", "press0001");
    f.rotate(&jobs[0]);
    assert_eq!(f.state(), "done", "{:?}", f.rotation());
    let name = tmux::tmux_cmd(&["display-message", "-p", "-t", &f.ws.tmux_target_for("claude"), "#{window_name}"]).unwrap();
    assert_eq!(String::from_utf8_lossy(&name.stdout).trim(), "renamed-by-tmux", "it was renamed in between");
}

/// Another restart after the checks, before this one has the lock: its new session is left alone.
#[test]
fn a_session_that_replaced_the_checked_one_is_never_stopped() {
    let f = fx();
    let (_, _, jobs) = f.ask("now", "press0001");
    tmux::restart_peers(&f.ws, &f.conn, Some("claude"), false, true, false, "by hand").unwrap();
    let new = f.pid();
    // As it is until that restart has saved its session's id.
    f.conn.execute("UPDATE peers SET session_id = ?1 WHERE id = 'claude'", [OLD]).unwrap();
    f.rotate(&jobs[0]);
    let error = f.rotation().error.unwrap();
    assert_eq!((error.code.as_str(), error.peer_running, f.pid()), ("restart_failed", true, new), "{error:?}");
    assert!(error.message.contains("something else restarted claude"), "{error:?}");
}

impl Fx {
    /// The CLI dies, and nothing starts it again.
    fn kill_cli(&self) {
        unsafe { libc::kill(self.pid().unwrap() as i32, libc::SIGKILL) };
        self.until("the CLI's end", |f| f.pid().is_none());
    }
}

/// After a crash, or with its whole tmux session gone, there is nothing to stop. The button starts a new
/// session with the handoff, now or through a wait.
#[test]
fn a_coordinator_that_is_not_running_gets_its_new_session() {
    for (gone, mode) in [(false, "now"), (true, "now"), (false, "idle")] {
        let f = fx();
        f.subagent("running");
        if gone {
            assert!(tmux::tmux_cmd(&["kill-session", "-t", &format!("={}", f.ws.tmux_session_for("claude").0)]).unwrap().status.success());
            f.until("the session's end", |f| f.pid().is_none());
        } else {
            f.kill_cli();
        }
        let p = preview(&f.ws, &f.conn, Some(&f.id().to_string())).1;
        assert_eq!((&p["can_rotate"], &p["status"], &p["busy"], &p["idle"]), (&json!(true), &json!("dead"), &json!(false), &json!(true)), "{p}");
        let (status, body, mut jobs) = f.ask(mode, "press0001dead");
        assert_eq!(status, 200, "{body}");
        if mode == "idle" {
            f.tick();
            f.set("idle_since", "\"2026-01-01T00:00:00Z\"");
            jobs = f.tick().1;
        }
        assert_eq!((jobs.len(), f.rotation().step.as_deref()), (1, Some("starting")), "gone={gone} {mode}");
        f.rotate(&jobs[0]);
        let r = f.rotation();
        assert_eq!(r.state, "done", "gone={gone} {mode}: {r:?}");
        assert!(r.handoff_path.is_some() && f.pid().is_some());
    }
}

/// It was not running when it was checked. Whatever runs under the lock was never checked, so it stays.
#[test]
fn a_cli_that_appears_after_a_check_that_found_none_is_never_stopped() {
    let f = fx();
    f.kill_cli();
    let (_, _, jobs) = f.ask("now", "press0001");
    tmux::restart_peers(&f.ws, &f.conn, Some("claude"), false, true, false, "by hand").unwrap();
    let new = f.pid();
    f.conn.execute("UPDATE peers SET session_id = ?1 WHERE id = 'claude'", [OLD]).unwrap();
    f.rotate(&jobs[0]);
    let error = f.rotation().error.unwrap();
    assert!(new.is_some() && f.pid() == new && error.message.contains("something else restarted claude"), "{error:?}");
}

/// Two panes say they are this peer's, so nobody can tell which runs it. That is not "not running".
#[test]
fn a_cli_that_cannot_be_told_is_refused_and_a_wait_for_it_never_starts() {
    let f = fx();
    let target = f.ws.tmux_target_for("claude");
    let (_, _, jobs) = f.ask("now", "press0001");
    let tag = tmux::scoped_target_tag(&f.ws, &target);
    let pane = tmux::tmux_cmd(&["split-window", "-d", "-P", "-F", "#{pane_id}", "-t", &target, "sleep 60"]).unwrap();
    let pane = String::from_utf8_lossy(&pane.stdout).trim().to_string();
    for option in ["@peerswarm_target", "@peerswarm_managed_target"] {
        assert!(tmux::tmux_cmd(&["set-option", "-p", "-t", &pane, option, &tag]).unwrap().status.success());
    }
    assert!(cli(&f.ws, "claude").is_err());
    // Under the lock it refuses too, and both panes live on.
    f.rotate(&jobs[0]);
    assert_eq!(f.rotation().error.unwrap().code, "restart_failed");
    let alive = tmux::tmux_cmd(&["list-panes", "-t", &target, "-F", "#{pane_dead}"]).unwrap();
    assert_eq!(String::from_utf8_lossy(&alive.stdout).trim(), "0\n0");
    for mode in ["now", "idle"] {
        let (status, body, jobs) = f.ask(mode, "press0002");
        assert_eq!((status, code(&body), jobs.len()), (503, "state_unknown", 0), "{body}");
    }
    assert_eq!(preview(&f.ws, &f.conn, Some(&f.id().to_string())).0, 503);
    f.set("state", "\"waiting\"");
    f.set("expires_at", "\"2999-01-01T00:00:00Z\"");
    f.set("idle_since", "\"2026-01-01T00:00:00Z\"");
    assert_eq!((f.tick().1.len(), f.rotation().idle_since), (0, None));
}

/// Session B's checks never touch the notice, and the waiting rotation, of session A.
#[test]
fn a_refresh_only_changes_the_notice_of_its_own_session() {
    let f = fx();
    f.draw(BUSY);
    f.ask("idle", "press0001");
    let a = f.id();
    std::fs::write(f.projects.join("session-b.jsonl"), "{\"timestamp\":\"2020-01-01T00:00:00Z\"}\n").unwrap();
    f.conn.execute("UPDATE peers SET session_id = 'session-b' WHERE id = 'claude'", []).unwrap();
    assert_eq!(f.evaluate().len(), 1);
    assert_ne!(f.id(), a);
    assert!(f.evaluate().is_empty());
    let saved = |id| notice(&f.conn, id).unwrap().unwrap();
    assert_eq!(saved(a).read_at, None, "a newer notice's refresh does not dismiss a waiting one");
    usage::mark_notice_read(&f.conn, f.id()).unwrap();
    assert!(f.evaluate().is_empty());
    assert!(saved(a).details["session_key"].as_str().unwrap().contains(OLD));
    assert_eq!(rotation_of(&saved(a)).unwrap().state, "waiting");
}

#[test]
fn a_peer_that_does_not_come_back_is_a_failure_and_stays_on_the_list() {
    let f = fx();
    f.conn.execute("INSERT INTO push_subscriptions (endpoint, p256dh, auth, created_at) VALUES ('https://push.example.test/x', 'x', 'x', 'x')", []).unwrap();
    let pushes = Arc::new(Mutex::new(Vec::new()));
    let (seen, root) = (Arc::clone(&pushes), f.ws.repo_root.clone());
    let _hook = crate::push::install_test_push_hook(move |p| {
        if p.repo_root == root {
            seen.lock().unwrap().push((p.title, p.url));
        }
        Ok(())
    });
    f.put("dies", "");
    let (_, _, jobs) = f.ask("now", "press0001");
    f.rotate(&jobs[0]);
    let r = f.rotation();
    let error = r.error.clone().unwrap();
    assert_eq!((r.state.as_str(), error.peer_running), ("failed", false), "{r:?}");
    assert!(matches!(error.code.as_str(), "peer_down" | "restart_failed"), "{error:?}");
    assert_eq!(*pushes.lock().unwrap(), [("Claude session rotation failed".to_string(), f.notice().url)]);
    // Neither the next check nor a small new session hides it.
    std::fs::write(f.projects.join("new.jsonl"), "{}").unwrap();
    f.conn.execute("UPDATE peers SET session_id = 'new'", []).unwrap();
    assert!(f.evaluate().is_empty());
    assert_eq!((f.notice().read_at, f.state().as_str()), (None, "failed"));
}

#[test]
fn a_cli_that_never_reaches_its_prompt_is_a_failure_and_a_restart_error_can_be_tried_again() {
    let f = fx();
    let (_, _, jobs) = f.ask("now", "press0001");
    run(&f.ws, &jobs[0], &|_| anyhow::bail!("made-up refusal"));
    let error = f.rotation().error.unwrap();
    assert_eq!((error.code.as_str(), error.peer_running), ("restart_failed", true));
    assert!(error.message.contains("made-up refusal"));
    let (_, _, jobs) = f.ask("now", "press0002");
    run(&f.ws, &jobs[0], &|_| panic!("made-up panic"));
    assert_eq!(f.rotation().error.unwrap().code, "restart_failed");
    f.put("screen", "Booting the example\n");
    let (status, body, jobs) = f.ask("now", "press0003");
    assert_eq!((status, jobs.len()), (200, 1), "{body}");
    f.rotate(&jobs[0]);
    let error = f.rotation().error.unwrap();
    assert_eq!((error.code.as_str(), error.peer_running), ("peer_not_ready", true), "{error:?}");
}

#[test]
fn one_rotation_per_peer_even_with_two_presses_at_once() {
    let f = fx();
    let id = f.id();
    let ran = Arc::new(AtomicU64::new(0));
    let (tx, replies) = std::sync::mpsc::channel::<Reply>();
    for rid in ["pressAAAA", "pressBBBB", "pressBBBB"] {
        let (ws, ran, tx) = (f.ws.clone(), Arc::clone(&ran), tx.clone());
        // Its threads use this test's tmux server.
        tmux::spawn_tmux_worker(move || {
            let conn = db::open_workspace_db(&ws).unwrap();
            let body = json!({ "notice_id": id, "mode": "now", "request_id": rid });
            tx.send(start(&ws, &conn, &body, "test", &mut |_| { ran.fetch_add(1, Ordering::Relaxed); })).unwrap();
        });
    }
    let replies: Vec<Reply> = (0..3).map(|_| replies.recv_timeout(Duration::from_secs(30)).unwrap()).collect();
    assert_eq!(ran.load(Ordering::Relaxed), 1);
    let first = f.rotation().rotation_id;
    for (status, body) in replies {
        assert_eq!((status, body["rotation"]["rotation_id"].as_str()), (200, Some(first.as_str())), "{body}");
    }
    // Another notice for the same peer gets the running one, with its notice.
    f.conn.execute("INSERT INTO operator_notices (kind, severity, peer_id, vendor, account, transition, old_state, new_state, title, body, url, details_json, created_at)
                    SELECT kind, severity, peer_id, vendor, account, transition, old_state, new_state, title, body, url, json_remove(details_json, '$.rotation'), created_at FROM operator_notices WHERE id = ?1", [id]).unwrap();
    assert_ne!(f.id(), id);
    let (_, body, jobs) = f.ask("idle", "pressCCCC");
    assert_eq!((&body["already_running"], &body["notice_id"], jobs.len()), (&json!(true), &json!(id), 0), "{body}");
}

#[test]
fn idle_waits_for_the_turn_and_its_subagents_then_starts_once() {
    let f = fx();
    f.draw(BUSY);
    let (status, body, jobs) = f.ask("idle", "press0001idle");
    assert_eq!((status, body["rotation"]["state"].as_str(), jobs.len()), (200, Some("waiting"), 0));
    assert_eq!((f.tick().1.len(), f.rotation().idle_since), (0, None), "it is busy");
    f.draw(IDLE);
    f.subagent("running");
    assert_eq!((f.tick().1.len(), f.rotation().idle_since), (0, None), "a subagent runs");
    f.subagent("completed");
    assert_eq!((f.tick().0, f.state().as_str()), (true, "waiting"));
    assert!(f.rotation().idle_since.is_some());
    assert_eq!(f.tick().1.len(), 0, "not idle for long enough yet");
    // Work again starts the count again.
    f.draw(BUSY);
    f.tick();
    assert_eq!(f.rotation().idle_since, None);
    f.draw(IDLE);
    f.tick();
    f.set("idle_since", "\"2026-01-01T00:00:00Z\"");
    // The session check and the operator's own look at the notice keep the wait.
    assert!(f.evaluate().is_empty());
    usage::mark_notice_read(&f.conn, f.id()).unwrap();
    assert_eq!(f.state(), "waiting");
    // A new server process has only the database. It keeps the wait, but looks for 30 seconds itself.
    let conn = db::open_workspace_db(&f.ws).unwrap();
    let new_server = || SEEN_IDLE.lock().unwrap().retain(|(id, _)| id != "press0001idle");
    new_server();
    let mut jobs = Vec::new();
    assert!(tick(&f.ws, &conn, &mut |j| jobs.push(j)));
    assert_eq!((jobs.len(), f.state().as_str()), (0, "waiting"));
    assert_ne!(f.rotation().idle_since.as_deref(), Some("2026-01-01T00:00:00Z"));
    // So does a look that failed, or one long after the last.
    f.set("idle_since", "\"2026-01-01T00:00:00Z\"");
    f.conn.execute_batch("ALTER TABLE subagents RENAME TO moved").unwrap();
    assert_eq!((f.tick().1.len(), f.rotation().idle_since), (0, None));
    f.conn.execute_batch("ALTER TABLE moved RENAME TO subagents").unwrap();
    f.tick();
    f.set("idle_since", "\"2026-01-01T00:00:00Z\"");
    for (id, t) in SEEN_IDLE.lock().unwrap().iter_mut() {
        if id == "press0001idle" {
            *t -= IDLE_GAP;
        }
    }
    assert_eq!(f.tick().1.len(), 0);
    f.set("idle_since", "\"2026-01-01T00:00:00Z\"");
    assert!(tick(&f.ws, &conn, &mut |j| jobs.push(j)));
    assert_eq!((jobs.len(), f.state().as_str()), (1, "rotating"));
    assert_eq!(f.tick().1.len(), 0, "it starts once");
    f.rotate(&jobs[0]);
    assert_eq!(f.state(), "done");
}

#[test]
fn a_wait_ends_by_cancel_expiry_or_another_rotation() {
    let f = fx();
    f.draw(BUSY);
    let (_, body, _) = f.ask("idle", "press0001");
    assert_eq!(f.ask("now", "press0002").1["rotation"], body["rotation"], "the running one, not a new one");
    let stop = |rid: &str| cancel(&f.ws, &f.conn, &json!({ "notice_id": f.id(), "rotation_id": rid }), "test");
    assert_eq!(code(&stop("another01").1), "not_waiting");
    for _ in 0..2 {
        let (status, body) = stop("press0001");
        assert_eq!((status, body["rotation"]["state"].as_str()), (200, Some("cancelled")), "{body}");
    }
    assert_eq!(f.tick().1.len(), 0);

    f.ask("idle", "press0003");
    f.set("expires_at", "\"2026-01-01T00:00:00Z\"");
    assert!(f.tick().0);
    assert_eq!(f.state(), "expired");
    assert_eq!(code(&stop("press0003").1), "not_waiting");

    f.ask("idle", "press0004");
    tmux::restart_peers(&f.ws, &f.conn, Some("claude"), false, true, false, "by hand").unwrap();
    assert!(f.tick().0);
    assert_eq!(f.state(), "superseded");
}

#[test]
fn cancel_is_too_late_once_it_started_and_a_lost_server_is_reported() {
    let f = fx();
    let (_, _, jobs) = f.ask("now", "press0001");
    let (status, body) = cancel(&f.ws, &f.conn, &json!({ "notice_id": f.id(), "rotation_id": "press0001" }), "test");
    assert_eq!((status, code(&body), body["rotation"]["state"].as_str()), (409, "already_started", Some("rotating")));
    assert!(!f.tick().0, "this process runs it");
    let done = ended(&jobs[0].rotation, "done", "x".into());
    f.set("owner", "[999999999, 1]");
    assert!(f.tick().0);
    assert_eq!(f.rotation().error.unwrap().code, "server_restarted");
    assert!(!save(&f.conn, f.id(), "rotating", &done).unwrap(), "a late result changes nothing");
    // The restart had finished, and only the record of it was lost.
    let (_, _, jobs) = f.ask("now", "press0002");
    tmux::restart_peers(&f.ws, &f.conn, Some("claude"), false, true, true, REASON).unwrap();
    f.set("owner", "[999999999, 1]");
    assert!(f.tick().0);
    assert_eq!((jobs.len(), f.state().as_str()), (1, "done"), "{:?}", f.rotation());
    // A thread that never reports, in a server that still runs.
    f.set("state", "\"rotating\"");
    f.set("owner", &serde_json::to_string(&me()).unwrap());
    f.set("started_at", "\"2026-01-01T00:00:00Z\"");
    assert!(f.tick().0);
    assert_eq!(f.rotation().error.unwrap().code, "no_result");
}

#[test]
fn what_stops_a_start_and_what_the_preview_says() {
    let mut f = fx();
    let look = |f: &Fx| preview(&f.ws, &f.conn, Some(&f.id().to_string())).1;
    let p = look(&f);
    assert_eq!((&p["can_rotate"], &p["blocked"], &p["busy"], &p["idle"], &p["subagents"]), (&json!(true), &Value::Null, &json!(false), &json!(true), &json!(0)), "{p}");
    assert!(p["command"].as_str().unwrap().contains("restart --peer claude --fresh"));
    f.draw(BUSY);
    f.subagent("running");
    f.conn.execute("INSERT INTO jobs (name, peer_id, status, command, workdir, unit_name, log_path, exit_file, started_at) VALUES ('j', 'claude', 'running', '', '', 'u', '', '', 'x')", []).unwrap();
    let p = look(&f);
    assert_eq!((&p["busy"], &p["idle"], &p["subagents"], &p["jobs"]), (&json!(true), &json!(false), &json!(1), &json!({ "running": 1, "queued": 0 })), "{p}");
    assert!(f.notice().details.get("rotation").is_none(), "a preview changes nothing");

    let refused = |f: &Fx, want: &str| {
        let (status, body, jobs) = f.ask("now", "press0001");
        assert_eq!((code(&body), jobs.len()), (want, 0), "{status} {body}");
        let p = preview(&f.ws, &f.conn, Some(&f.id().to_string()));
        assert!(p.0 != 200 || p.1["blocked"]["code"] == want, "{p:?}");
        assert!(f.notice().details.get("rotation").is_none());
    };
    f.conn.execute("UPDATE peers SET desired_state = 'stopped' WHERE id = 'claude'", []).unwrap();
    refused(&f, "peer_stopped");
    f.conn.execute("UPDATE peers SET desired_state = 'running' WHERE id = 'claude'", []).unwrap();
    f.ws.config.peers.get_mut("claude").unwrap().session_id = Some("fixed".into());
    refused(&f, "session_pinned");
    f.ws.config.peers.get_mut("claude").unwrap().session_id = None;
    std::fs::rename(&f.projects, f.path("moved")).unwrap();
    refused(&f, "session_unknown");
    std::fs::rename(f.path("moved"), &f.projects).unwrap();
    let claude = f.ws.config.peers.remove("claude").unwrap();
    refused(&f, "not_found");
    f.ws.config.peers.insert("claude".into(), claude);
    for (id, want) in [(None, 400), (Some("x"), 400), (Some("999"), 404)] {
        assert_eq!(preview(&f.ws, &f.conn, id).0, want);
    }
}

/// The real route, over loopback.
#[test]
fn the_route_has_the_usual_sign_in_checks_and_really_rotates() {
    let f = fx();
    let keys = crate::push::ensure_operator_keys(&f.ws).unwrap();
    let ctx = crate::auth::RequestOriginContext {
        cookie_mode: crate::auth::CookieMode::PublicHttps,
        host: "dash.example.test".into(),
        origin: ORIGIN.into(),
        peer_ip: "127.0.0.1".into(),
        user_agent: String::new(),
        device_label: "test".into(),
        tailscale_login: None,
        tailscale_name: None,
    };
    let (_, cookie) = crate::auth::start_token_session(&f.ws, &f.conn, &keys, &ctx, &keys.operator_token, "0", &json!({})).unwrap();
    let cookie = cookie.split(';').next().unwrap().to_string();
    let send = |method: &str, path: &str, origin: &str, headers: &str, body: Value| {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let body = if body.is_null() { String::new() } else { body.to_string() };
        let request = format!(
            "{method} {path} HTTP/1.1\r\nHost: dash.example.test\r\nOrigin: {origin}\r\nX-Forwarded-Proto: https\r\n{headers}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let client = std::thread::spawn(move || {
            let mut stream = std::net::TcpStream::connect(address).unwrap();
            stream.write_all(request.as_bytes()).unwrap();
            let mut out = String::new();
            let _ = stream.read_to_string(&mut out);
            out
        });
        let (stream, _) = listener.accept().unwrap();
        let _ = crate::server::handle_connection(stream, Arc::new(f.ws.clone()), Arc::new(AtomicBool::new(false)), Arc::new(AtomicU64::new(1)));
        let out = client.join().unwrap();
        let status: u16 = out.split(' ').nth(1).unwrap().parse().unwrap();
        let text = out.split_once("\r\n\r\n").map_or("", |x| x.1).to_string();
        (status, serde_json::from_str::<Value>(&text).unwrap_or(Value::Null))
    };
    const START: &str = "/api/operator/session-rotation/start";
    let preview_path = format!("/api/operator/session-rotation?notice={}", f.id());
    let signed_in = format!("Cookie: {cookie}\r\nX-PeerSwarm-Session: 1\r\n");
    let press = |id: i64, mode: &str, rid: &str| json!({ "notice_id": id, "mode": mode, "request_id": rid });
    let old = f.pid();

    for (origin, headers, status) in [
        (ORIGIN, String::new(), 401),
        (ORIGIN, format!("Cookie: {cookie}\r\n"), 403),
        ("https://other.example.test", signed_in.clone(), 403),
    ] {
        let got = send("POST", START, origin, &headers, press(f.id(), "now", "press0001"));
        assert_eq!(got.0, status, "{got:?}");
    }
    assert_eq!(send("GET", &preview_path, ORIGIN, "", Value::Null).0, 401);
    assert_ne!(send("GET", START, ORIGIN, &signed_in, Value::Null).0, 200);
    assert_eq!(send("POST", START, ORIGIN, &signed_in, press(f.id(), "later", "press0001")).0, 400);
    assert_eq!(send("POST", START, ORIGIN, &signed_in, press(f.id(), "now", "x")).0, 400);
    assert_eq!(send("POST", START, ORIGIN, &signed_in, press(999, "now", "press0001")).0, 404);
    let p = send("GET", &preview_path, ORIGIN, &signed_in, Value::Null);
    assert_eq!((p.0, &p.1["can_rotate"]), (200, &json!(true)), "{p:?}");
    assert_eq!((f.pid(), f.notice().details.get("rotation")), (old, None), "nothing so far started anything");

    let w = send("POST", START, ORIGIN, &signed_in, press(f.id(), "idle", "press0001"));
    assert_eq!((w.0, w.1["rotation"]["state"].as_str()), (200, Some("waiting")), "{w:?}");
    let c = send("POST", "/api/operator/session-rotation/cancel", ORIGIN, &signed_in, json!({ "notice_id": f.id(), "rotation_id": "press0001" }));
    assert_eq!((c.0, c.1["rotation"]["state"].as_str()), (200, Some("cancelled")), "{c:?}");

    let first = send("POST", START, ORIGIN, &signed_in, press(f.id(), "now", "press0002"));
    let second = send("POST", START, ORIGIN, &signed_in, press(f.id(), "now", "press0003"));
    assert_eq!((first.0, &first.1["already_running"]), (200, &json!(false)), "{first:?}");
    assert_eq!((second.0, &second.1["already_running"], &second.1["rotation"]["rotation_id"]), (200, &json!(true), &json!("press0002")), "{second:?}");
    f.until("the rotation", |f| f.state() != "rotating");
    assert_eq!(f.state(), "done", "{:?}", f.rotation());
    assert_ne!(f.pid(), old);
    assert_eq!(std::fs::read_to_string(f.path("args")).unwrap().matches("--session-id").count(), 1, "one new session");
    let stale = send("POST", START, ORIGIN, &signed_in, press(f.id(), "now", "press0004"));
    assert_eq!((stale.0, code(&stale.1)), (409, "already_rotated"));

    let snapshot = send("GET", "/api/snapshot", ORIGIN, &signed_in, Value::Null).1;
    assert!(snapshot["capabilities"].as_array().unwrap().contains(&json!(CAPABILITY)));
    assert_eq!(snapshot["operator_notices"][0]["details"]["rotation"]["state"], "done");
}

#[test]
fn an_active_rotation_is_listed_however_old_its_notice_is_and_a_refresh_keeps_it() {
    let f = fx();
    f.draw(BUSY);
    f.ask("idle", "press0001");
    let id = f.id();
    assert!(f.evaluate().is_empty());
    assert_eq!(f.state(), "waiting", "the refresh kept it");
    for n in 0..5 {
        f.conn.execute("INSERT INTO operator_notices (kind, severity, peer_id, vendor, account, transition, old_state, new_state, title, body, url, details_json, created_at)
                        VALUES ('budget_notice', 'info', 'codex', '', '', 'quota_reset', '', '', ?1, '', '', '{}', 'x')", [n]).unwrap();
    }
    let listed: Vec<i64> = usage::list_operator_notices(&f.conn, 2).unwrap().iter().map(|n| n.id).collect();
    assert_eq!(listed, [id + 5, id + 4, id]);
    f.set_on(id, "state", "\"failed\"");
    assert_eq!(usage::list_operator_notices(&f.conn, 2).unwrap().len(), 3, "a failure stays until it is read");
    usage::mark_notice_read(&f.conn, id).unwrap();
    assert_eq!(usage::list_operator_notices(&f.conn, 2).unwrap().len(), 2);
    f.set_on(id, "state", "\"cancelled\"");
    assert_eq!(usage::list_operator_notices(&f.conn, 2).unwrap().len(), 2);
}
