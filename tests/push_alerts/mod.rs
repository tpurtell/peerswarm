//! Reproduction (base APIs only): phone alerts lost when a CLI command exits, and approval alerts hidden by another check.
use super::*;
use peerswarm::push;
use std::io::Read;
use std::net::TcpListener;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

/// Counts TLS connections. It never answers, so the real push code's TLS checks are unchanged.
fn tls_counter() -> (u16, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let hits = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&hits);
    thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let seen = Arc::clone(&seen);
            thread::spawn(move || {
                let mut stream = stream;
                let mut first = [0u8; 1];
                if stream.read_exact(&mut first).is_ok() && first[0] == 0x16 { seen.fetch_add(1, Ordering::SeqCst); }
            });
        }
    });
    (port, hits)
}

fn subscribe(ws: &Workspace, conn: &rusqlite::Connection, port: u16) {
    let keys = push::ensure_operator_keys(ws).unwrap();
    push::save_subscription(conn, &format!("https://127.0.0.1:{port}/device"), &keys.vapid_public_key, "AAAAAAAAAAAAAAAAAAAAAA", "test").unwrap();
}

#[test]
fn repro_cli_exit_loses_alerts() {
    let (_tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let conn = open_workspace_db(&ws).unwrap();
    let (port, hits) = tls_counter();
    subscribe(&ws, &conn, port);
    let run = |args: &[&str]| {
        let start = Instant::now();
        let mut cmd = Command::new(bin_path());
        tmux::ScopedTestTmuxSocket::block_tmux_in_child_cmd(&mut cmd);
        let out = cmd.arg("--root").arg(&root).args(args).output().unwrap();
        (out.status.code(), start.elapsed())
    };
    let (code, took) = run(&["ask", "test-push"]);
    println!("CONTROL ask test-push (waits for the send): exit={code:?} took={took:?} connections={}", hits.load(Ordering::SeqCst));
    assert_eq!(hits.load(Ordering::SeqCst), 1, "control: the receiver works");
    hits.store(0, Ordering::SeqCst);
    for n in 0..20 {
        assert_eq!(run(&["ask", "create", "--from", "claude", "--subject", &format!("q{n}"), "--no-gh"]).0, Some(0));
        assert_eq!(run(&["mail", "send", "--from", "claude", "--to", "operator", "--kind", "chat", "--subject", &format!("c{n}"), "--body", "b"]).0, Some(0));
        assert_eq!(run(&["mail", "send", "--from", "claude", "--to", "operator", "--kind", "status", "--subject", &format!("s{n}"), "--body", "b"]).0, Some(0));
    }
    thread::sleep(Duration::from_secs(1));
    let count = |sql: &str| conn.query_row(sql, [], |r| r.get::<_, i64>(0)).unwrap();
    let (asks, chats) = (count("SELECT COUNT(*) FROM operator_asks"), count("SELECT COUNT(*) FROM messages WHERE kind='chat'"));
    println!("REPRO 1: saved asks={asks} chats={chats}; alert connections={} of 60", hits.load(Ordering::SeqCst));
    assert_eq!((asks, chats), (40, 20));
    assert_eq!(hits.load(Ordering::SeqCst), 60);
}

const SCREEN_CLI: &str = r#"
import sys, time, pathlib
d = pathlib.Path(sys.argv[1]); last = None
while True:
    now = (d / "screen").read_text()
    if now != last:
        sys.stdout.write("\x1b[2J\x1b[H" + now.rstrip("\n").replace("\n", "\r\n")); sys.stdout.flush()
        last = now; (d / "ready.log").write_text("x")
    time.sleep(0.02)
"#;

fn prompt(reason: &str) -> String {
    format!("╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌\n │ {reason}\n Do you want to proceed?\n ❯ 1. Yes\n   2. No\n Esc to cancel · Tab to amend\n")
}

#[test]
fn repro_other_check_hides_approval_alert() {
    for other_check_first in [false, true] {
        let mut peer = FakeUsagePeer::start_sized("claude", SCREEN_CLI, (100, 30), &[("screen", &prompt("Example reason one"))]);
        let alerts = Arc::new(Mutex::new(Vec::new()));
        let (seen, root) = (Arc::clone(&alerts), peer.ws.repo_root.clone());
        let _hook = push::install_test_push_hook(move |p| { if p.repo_root == root { seen.lock().unwrap().push(p.tag); } Ok(()) });
        if other_check_first {
            let mut cmd = Command::new(bin_path());
            peer.tmux.configure_child_cmd(&mut cmd);
            let out = cmd.arg("--root").arg(&peer.ws.repo_root).args(["peer", "health", "--peer", "claude"]).output().unwrap();
            assert!(out.status.success());
        }
        for _ in 0..3 { peerswarm::server::collect_once(&peer.ws, &mut peer.conn, false, false, false, false); }
        let status = tmux::get_peer_record(&peer.conn, "claude").unwrap().status;
        println!("REPRO 2: other check first={other_check_first} status={status} alerts={:?}", alerts.lock().unwrap());
        assert_eq!(status, "asking");
        assert_eq!(alerts.lock().unwrap().len(), 1, "other check first: {other_check_first}");
    }
}
