//! Item #159: alerts sent by a CLI command that then exits, and one approval alert for each new prompt.
//! Every receiver is on this machine's loopback. No real subscription, key or push service is used.
mod storage;
mod evidence;
mod reminders;

use super::*;
use peerswarm::{auth, push, server};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::os::fd::AsRawFd;
use std::sync::{Arc, Barrier, Mutex};

const SECRET_TEXT: &str = "example-private-words";
/// The 3-second limit, plus time for the command's own work on a busy machine. Less than every timeout it must beat.
const MOST: Duration = Duration::from_millis(4500);

fn workspace() -> (TempDir, Workspace, rusqlite::Connection) {
    let (tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let conn = open_workspace_db(&ws).unwrap();
    (tmp, ws, conn)
}

/// A request with the operator token, on an address where cookies work.
fn token_request() -> auth::RequestOriginContext {
    auth::RequestOriginContext {
        cookie_mode: auth::CookieMode::LocalHttp,
        host: "127.0.0.1".into(),
        origin: "http://127.0.0.1".into(),
        peer_ip: "127.0.0.1".into(),
        user_agent: "test".into(),
        device_label: "example-label".into(),
        tailscale_login: None,
        tailscale_name: None,
    }
}

/// Saves a device the way the server does: the request is checked again in the transaction that saves it.
fn try_subscribe(ws: &Workspace, conn: &rusqlite::Connection, endpoint: &str) -> Result<i64, auth::AuthError> {
    let token = push::ensure_operator_keys(ws).unwrap().operator_token;
    let (keys, caller, start) = auth::authenticate_write(ws, conn, &token_request(), &token, "").unwrap();
    assert_eq!(caller.token_valid, Some(true));
    auth::save_subscribe_if_still_signed_in(conn, &start, |checked| {
        push::save_subscription(checked, endpoint, &keys.vapid_public_key, "AAAAAAAAAAAAAAAAAAAAAA", "test").map(|s| s.id)
    })
}

fn subscribe(ws: &Workspace, conn: &rusqlite::Connection, port: u16, path: &str) {
    try_subscribe(ws, conn, &format!("https://127.0.0.1:{port}/{path}")).unwrap();
}

/// A plain HTTP receiver. What it answers depends on the path. `hits` has each request's path, headers and body size.
#[derive(Clone)]
struct Receiver { port: u16, hits: Arc<Mutex<Vec<(String, String, usize)>>>, at_once: Arc<Mutex<(usize, usize)>> }

impl Receiver {
    fn start() -> Self { Self::start_with(|| {}) }
    /// `on_lock` runs before the answer to /lock.
    fn start_with(on_lock: impl Fn() + Send + Sync + 'static) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let me = Self { port: listener.local_addr().unwrap().port(), hits: Arc::default(), at_once: Arc::default() };
        let (hits, at_once, on_lock) = (Arc::clone(&me.hits), Arc::clone(&me.at_once), Arc::new(on_lock));
        thread::spawn(move || for mut stream in listener.incoming().flatten() {
            let (hits, at_once, on_lock) = (Arc::clone(&hits), Arc::clone(&at_once), Arc::clone(&on_lock));
            thread::spawn(move || {
                let (mut data, mut buf) = (Vec::new(), [0u8; 4096]);
                let (head, size) = loop {
                    let Ok(n) = stream.read(&mut buf) else { return };
                    if n == 0 { return }
                    data.extend_from_slice(&buf[..n]);
                    let Some(end) = data.windows(4).position(|w| w == b"\r\n\r\n") else { continue };
                    let head = String::from_utf8_lossy(&data[..end]).to_string();
                    let size = head.lines().find_map(|l| l.to_ascii_lowercase().strip_prefix("content-length: ").map(|v| v.parse::<usize>().unwrap())).unwrap_or(0);
                    if data.len() >= end + 4 + size { break (head, size) }
                };
                let path = head.split(' ').nth(1).unwrap().trim_start_matches('/').to_string();
                hits.lock().unwrap().push((path.clone(), head, size));
                if let Some(port) = path.strip_prefix("redirect-") {
                    let _ = write!(stream, "HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1:{port}/followed\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
                    return;
                }
                { let mut n = at_once.lock().unwrap(); n.0 += 1; n.1 = n.1.max(n.0); }
                let answer = match path.split('-').next().unwrap() {
                    "gone" => "410 Gone",
                    "missing" => "404 Not Found",
                    "fail" => "500 Internal Server Error",
                    "drop" => return,
                    "hang" => { thread::sleep(Duration::from_secs(30)); return }
                    // Expired, but only after /lock has the database.
                    "lategone" => { thread::sleep(Duration::from_secs(1)); "410 Gone" }
                    "slow" => { thread::sleep(Duration::from_secs(1)); "201 Created" }
                    "lock" => { on_lock(); "201 Created" }
                    _ => "201 Created",
                };
                at_once.lock().unwrap().0 -= 1;
                let _ = write!(stream, "HTTP/1.1 {answer}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
            });
        });
        me
    }
    fn paths(&self) -> Vec<String> {
        let mut paths: Vec<String> = self.hits.lock().unwrap().iter().map(|h| h.0.clone()).collect();
        paths.sort();
        paths
    }
}

/// Counts TLS connections, then closes each one, or keeps it open and never answers.
fn tls_listener(keep_open: bool) -> (u16, Arc<Mutex<Vec<u8>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let first_bytes: Arc<Mutex<Vec<u8>>> = Arc::default();
    let seen = Arc::clone(&first_bytes);
    thread::spawn(move || {
        let mut kept = Vec::new();
        for mut stream in listener.incoming().flatten() {
            let mut first = [0u8; 1];
            if stream.read_exact(&mut first).is_ok() { seen.lock().unwrap().push(first[0]); }
            if keep_open { kept.push(stream); }
        }
    });
    (port, first_bytes)
}

/// An address where new connections get no answer: its queue is full and nothing accepts.
fn full_listener() -> (TcpListener, Vec<TcpStream>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    assert_eq!(unsafe { libc::listen(listener.as_raw_fd(), 0) }, 0);
    let addr: SocketAddr = listener.local_addr().unwrap();
    let mut queued = Vec::new();
    while let Ok(stream) = TcpStream::connect_timeout(&addr, Duration::from_millis(300)) {
        queued.push(stream);
        assert!(queued.len() < 50, "the queue never filled");
    }
    (listener, queued)
}

struct Ran { code: Option<i32>, out: String, err: String, took: Duration }

fn cli_cmd(root: &Path, plain: bool) -> Command {
    let mut cmd = Command::new(bin_path());
    tmux::ScopedTestTmuxSocket::block_tmux_in_child_cmd(&mut cmd);
    if plain { cmd.env("PEERSWARM_TEST_PUSH_PLAIN_LOOPBACK", "1"); }
    cmd.arg("--root").arg(root);
    cmd
}

fn finish(mut cmd: Command) -> Ran {
    let start = Instant::now();
    let out = cmd.output().unwrap();
    let text = |b: &[u8]| String::from_utf8_lossy(b).to_string();
    Ran { code: out.status.code(), out: text(&out.stdout), err: text(&out.stderr), took: start.elapsed() }
}

fn cli(ws: &Workspace, plain: bool, args: &[&str]) -> Ran {
    let mut cmd = cli_cmd(&ws.repo_root, plain);
    cmd.args(args);
    finish(cmd)
}

const ASK: &[&str] = &["--json", "ask", "create", "--from", "claude", "--subject", SECRET_TEXT, "--body", SECRET_TEXT, "--no-gh"];
fn mail_args(kind: &'static str) -> Vec<&'static str> {
    vec!["--json", "mail", "send", "--from", "claude", "--to", "operator", "--kind", kind, "--subject", SECRET_TEXT, "--body", SECRET_TEXT]
}

/// The push lines in the log, which must never have private text.
fn push_log(ws: &Workspace) -> Vec<String> {
    let log = std::fs::read_to_string(&ws.swarm_log_path).unwrap_or_default();
    let lines: Vec<String> = log.lines().filter(|l| l.contains("[push]")).map(str::to_string).collect();
    let keys = push::ensure_operator_keys(ws).map(|k| k.vapid_public_key).unwrap_or_else(|_| "no keys".into());
    for line in &lines {
        for private in [SECRET_TEXT, "127.0.0.1", "https:", "http:", "AAAAAAAA", "example-label", "claude", keys.as_str(), ws.repo_root.to_str().unwrap()] {
            assert!(!line.contains(private), "private text in the log: {line}");
        }
    }
    lines
}

fn count(conn: &rusqlite::Connection, sql: &str) -> i64 { conn.query_row(sql, [], |r| r.get(0)).unwrap() }

/// Run a test alone in its own process. The test push hook and environment are shared by the whole process.
fn in_own_process(name: &str, body: impl FnOnce()) {
    if std::env::var("PUSH_ALERTS_CHILD").is_ok_and(|v| v == name) {
        return body();
    }
    // Isolate HOME/XDG dirs so `collect_once` never scans real host CLI transcripts.
    let fake_home = TempDir::new().unwrap();
    let out = Command::new(std::env::current_exe().unwrap())
        .args([&format!("push_alerts::{name}"), "--exact", "--nocapture"])
        .env("PUSH_ALERTS_CHILD", name)
        .env("HOME", fake_home.path())
        .env("XDG_CONFIG_HOME", fake_home.path().join(".config"))
        .output().unwrap();
    let text = format!("{}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
    assert!(out.status.success() && text.contains("1 passed; 0 failed"), "in its own process:\n{}", text.replace("test result:", "child result:"));
    for line in text.lines().filter(|l| l.starts_with("APPROVAL ")) { println!("{line}"); }
}

#[test]
fn cli_alerts_are_sent_before_the_command_exits() {
    let (_tmp, ws, conn) = workspace();
    let receiver = Receiver::start();
    // No devices: nothing to send or log.
    let none = cli(&ws, true, ASK);
    assert_eq!((none.code, receiver.paths().len(), push_log(&ws).len()), (Some(0), 0, 0));
    assert!(none.took < Duration::from_millis(2500), "no devices, so no long wait: {:?}", none.took);
    subscribe(&ws, &conn, receiver.port, "slow");
    conn.execute("INSERT INTO operator_passkeys(id,label,credential_id,public_key_spki,public_key_sec1,created_at) VALUES('pk_example1','example-label','c','s','p','2026-01-01T00:00:00Z')", []).unwrap();
    let (chat, status) = (mail_args("chat"), mail_args("status"));
    let passkey: &[&str] = &["--json", "auth", "passkeys", "remove", "pk_example1"];
    for (n, (args, name)) in [(ASK, "ask #2:"), (&chat[..], "chat:"), (ASK, "ask #3:"), (passkey, "auth:")].into_iter().enumerate() {
        let ran = cli(&ws, true, args);
        assert_eq!(ran.code, Some(0), "{args:?}: {}", ran.err);
        serde_json::from_str::<serde_json::Value>(&ran.out).expect("the output must still be JSON");
        assert_eq!(receiver.paths().len(), n + 1, "{args:?}");
        let log = push_log(&ws);
        assert_eq!(log.len(), n + 1, "{log:?}");
        assert!(log[n].contains(&format!("Web Push {name} accepted=1/1 expired=0 failed=0 unknown=0")), "{}", log[n]);
    }
    // #700: mail to operator other than chat is refused, so it makes no Ask, no message and no push.
    let refused = cli(&ws, true, &status);
    assert_eq!(refused.code, Some(1), "{}", refused.out);
    assert!(refused.err.contains("peerswarm ask create"), "{}", refused.err);
    assert_eq!((receiver.paths().len(), push_log(&ws).len()), (4, 4));
    // The existing switches still work, and still save the message.
    let quiet = |args: &[&str], flag| cli(&ws, true, &[args, &[flag]].concat()).code;
    assert_eq!((quiet(ASK, "--no-push"), quiet(&chat, "--no-nudge")), (Some(0), Some(0)));
    assert_eq!((receiver.paths().len(), push_log(&ws).len()), (4, 4));
    assert_eq!((count(&conn, "SELECT COUNT(*) FROM operator_asks"), count(&conn, "SELECT COUNT(*) FROM messages WHERE to_peer='operator'")), (4, 2));
}

#[test]
fn cli_never_waits_past_its_limit_and_keeps_its_output() {
    for case in ["hang", "slow connection", "silent TLS", "stuck log, sent", "stuck log, hang", "locked database", "locked database, more devices", "hang, then an error exit"] {
        let (_tmp, ws, conn) = workspace();
        let locker: Arc<Mutex<Option<rusqlite::Connection>>> = Arc::default();
        let (lock, db) = (Arc::clone(&locker), ws.db_path.clone());
        let receiver = Receiver::start_with(move || {
            // Take the database's write lock after the message is saved, but before the device's result is.
            let other = rusqlite::Connection::open(&db).unwrap();
            other.busy_timeout(Duration::from_secs(10)).unwrap();
            other.execute_batch("BEGIN IMMEDIATE").unwrap();
            *lock.lock().unwrap() = Some(other);
        });
        let full = (case == "slow connection").then(full_listener);
        let (port, path, plain) = match case {
            "slow connection" => (full.as_ref().unwrap().0.local_addr().unwrap().port(), "x", false),
            "silent TLS" => (tls_listener(true).0, "x", false),
            "stuck log, sent" => (receiver.port, "ok", true),
            "locked database" | "locked database, more devices" => (receiver.port, "lock", true),
            _ => (receiver.port, "hang", true),
        };
        subscribe(&ws, &conn, port, path);
        // These answer (or don't) after the first device's result is waiting for the database.
        let more: &[&str] = if case.ends_with("more devices") { &["slow", "lategone", "hang"] } else { &[] };
        for path in more { subscribe(&ws, &conn, port, path); }
        let devices = 1 + more.len() as i64;
        let stuck_log = case.starts_with("stuck log");
        if stuck_log {
            // Opening a pipe that nothing reads blocks, like a log on a disk that's stopped responding.
            if ws.swarm_log_path.exists() { std::fs::rename(&ws.swarm_log_path, ws.swarm_log_path.with_extension("before")).unwrap(); }
            let fifo = std::ffi::CString::new(ws.swarm_log_path.to_str().unwrap()).unwrap();
            assert_eq!(unsafe { libc::mkfifo(fifo.as_ptr(), 0o600) }, 0);
        }
        let error = case.ends_with("error exit");
        if error { conn.execute_batch("CREATE TRIGGER example BEFORE INSERT ON events WHEN NEW.kind='mail.send' BEGIN SELECT RAISE(ABORT,'example database error'); END").unwrap(); }
        let ran = if error { cli(&ws, plain, &mail_args("chat")) } else { cli(&ws, plain, ASK) };
        println!("LIMIT {case}: exit={:?} took={:?}", ran.code, ran.took);
        assert!(ran.took > Duration::from_millis(2500) && ran.took < MOST, "{case}: {:?}", ran.took);
        drop(locker.lock().unwrap().take());
        if error {
            assert_eq!((ran.code, ran.out.as_str()), (Some(1), ""));
            assert!(ran.err.starts_with("peerswarm: error: ") && ran.err.contains("example database error"), "{}", ran.err);
            assert_eq!(count(&conn, "SELECT COUNT(*) FROM messages WHERE kind='chat'"), 1);
        } else {
            assert_eq!(ran.code, Some(0), "{case}: {}", ran.err);
            assert_eq!(serde_json::from_str::<serde_json::Value>(&ran.out).unwrap()["subject"], SECRET_TEXT);
            assert_eq!(count(&conn, "SELECT COUNT(*) FROM operator_asks"), 1);
        }
        assert!(receiver.paths().len() as i64 <= devices, "{case}: never sent twice");
        // Only the device that accepted it, with the database free, is marked as sent. None is marked as failed.
        let sent = (case == "stuck log, sent") as i64;
        assert_eq!(count(&conn, "SELECT COUNT(*) FROM push_subscriptions WHERE last_error IS NULL AND (last_sent_at IS NOT NULL)=0"), devices - sent, "{case}: not sent");
        assert_eq!(count(&conn, "SELECT COUNT(*) FROM push_subscriptions WHERE last_error IS NULL AND last_sent_at IS NOT NULL"), sent, "{case}: sent");
        if !stuck_log {
            let log = push_log(&ws);
            assert_eq!(log.len(), 1, "{case}: {log:?}");
            let want = if case.ends_with("more devices") { "accepted=2/4 expired=1 failed=0 unknown=1" } else if case == "locked database" { "accepted=1/1 expired=0 failed=0 unknown=0" } else { "accepted=0/1 expired=0 failed=0 unknown=1" };
            assert!(log[0].contains(want), "{case}: {}", log[0]);
        }
    }
}

#[test]
fn each_device_gets_its_own_result_and_one_request() {
    let (_tmp, ws, conn) = workspace();
    let receiver = Receiver::start();
    let sent = ["ok", "slow", "gone", "missing", "fail", "drop"];
    for path in sent { subscribe(&ws, &conn, receiver.port, path); }
    let closed = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    subscribe(&ws, &conn, closed, "refused");
    // A removed device is never sent to.
    subscribe(&ws, &conn, receiver.port, "removed");
    push::remove_subscription(&conn, &format!("https://127.0.0.1:{}/removed", receiver.port)).unwrap();
    let test_push = cli(&ws, true, &["--json", "ask", "test-push"]);
    println!("DEVICES test-push took={:?} json={}", test_push.took, test_push.out.split_whitespace().collect::<String>());
    let rows = || -> Vec<String> {
        let mut rows: Vec<String> = push::list_subscriptions(&conn).unwrap().into_iter().map(|s| {
            let error = s.last_error.map(|e| if e.starts_with("HTTP 500") { "HTTP 500" } else { "network error" });
            format!("{} sent={} error={error:?}", s.endpoint.rsplit('/').next().unwrap(), s.last_sent_at.is_some())
        }).collect();
        rows.sort();
        rows
    };
    let mut requests: Vec<String> = receiver.hits.lock().unwrap().iter().map(|(path, head, size)| {
        let mut lines: Vec<String> = head.lines().filter(|l| !l.to_ascii_lowercase().starts_with("host:")).map(|l| l.split("vapid t=").next().unwrap().to_string()).collect();
        lines.sort();
        format!("{path} {size} {lines:?}")
    }).collect();
    requests.sort();
    for line in requests.iter().chain(&rows()) { println!("DEVICES {line}"); }
    assert_eq!(serde_json::from_str::<serde_json::Value>(&test_push.out).unwrap(),
        serde_json::json!({"attempted": 7, "delivered": 2, "expired_removed": 2, "failed": 3}));
    let want = ["drop sent=false error=Some(\"network error\")", "fail sent=false error=Some(\"HTTP 500\")", "ok sent=true error=None",
        "refused sent=false error=Some(\"network error\")", "slow sent=true error=None"];
    assert_eq!(rows(), want);
    assert_eq!(receiver.paths(), ["drop", "fail", "gone", "missing", "ok", "slow"]);
    if std::env::var("PUSH_ALERTS_COMPARE").is_ok() { return } // the rest needs the fix
    assert!(push_log(&ws)[0].contains("Web Push test: accepted=2/7 expired=2 failed=2 unknown=1"), "{:?}", push_log(&ws));
    // A device that never answers doesn't hold up the others, and isn't marked as failed.
    // An expired one is still removed, because the database can be used.
    subscribe(&ws, &conn, receiver.port, "hang");
    subscribe(&ws, &conn, receiver.port, "gone");
    receiver.hits.lock().unwrap().clear();
    let ran = cli(&ws, true, ASK);
    assert_eq!(ran.code, Some(0));
    assert_eq!(receiver.paths(), ["drop", "fail", "gone", "hang", "ok", "slow"]);
    let log = push_log(&ws);
    assert!(log.len() == 2 && log[1].contains("Web Push ask #1: accepted=2/7 expired=1 failed=2 unknown=2"), "{log:?}");
    assert!(rows().contains(&"hang sent=false error=None".to_string()) && !rows().iter().any(|r| r.starts_with("gone")), "{:?}", rows());
}

#[test]
fn commands_at_the_same_time_each_send_their_own_alert_once() {
    let (_tmp, ws, conn) = workspace();
    let receiver = Receiver::start();
    subscribe(&ws, &conn, receiver.port, "slow");
    let start = Arc::new(Barrier::new(2));
    let running: Vec<_> = (0..2).map(|_| {
        let (ws, start) = (ws.clone(), Arc::clone(&start));
        thread::spawn(move || { start.wait(); cli(&ws, true, ASK).code })
    }).collect();
    for r in running { assert_eq!(r.join().unwrap(), Some(0)); }
    assert_eq!(count(&conn, "SELECT COUNT(*) FROM operator_asks"), 2);
    let mut names: Vec<String> = push_log(&ws).iter().map(|l| l.split("Web Push ").nth(1).unwrap().to_string()).collect();
    names.sort();
    assert_eq!(names, ["ask #1: accepted=1/1 expired=0 failed=0 unknown=0", "ask #2: accepted=1/1 expired=0 failed=0 unknown=0"]);
    assert_eq!(receiver.paths(), ["slow", "slow"]);
}

#[test]
fn saved_messages_survive_database_and_key_errors() {
    let (_tmp, ws, conn) = workspace();
    let receiver = Receiver::start();
    subscribe(&ws, &conn, receiver.port, "ok");
    // The message is saved and its alert started, then the command fails. It still sends that alert, once.
    conn.execute_batch("CREATE TRIGGER example BEFORE INSERT ON events WHEN NEW.kind='mail.send' BEGIN SELECT RAISE(ABORT,'example database error'); END").unwrap();
    let ran = cli(&ws, true, &mail_args("chat"));
    assert_eq!((ran.code, ran.out.as_str()), (Some(1), ""));
    assert!(ran.err.contains("example database error"), "{}", ran.err);
    assert_eq!((count(&conn, "SELECT COUNT(*) FROM messages WHERE kind='chat'"), receiver.paths().len()), (1, 1));
    // The device's result can't be saved. It's still logged once, and nothing is sent again.
    conn.execute_batch("DROP TRIGGER example; UPDATE push_subscriptions SET last_sent_at=NULL;
        CREATE TRIGGER example BEFORE UPDATE ON push_subscriptions BEGIN SELECT RAISE(ABORT,'example'); END").unwrap();
    assert_eq!(cli(&ws, true, ASK).code, Some(0));
    assert_eq!((receiver.paths().len(), push_log(&ws).len()), (2, 2));
    assert!(push_log(&ws)[1].contains("ask #1: accepted=1/1"), "{:?}", push_log(&ws));
    assert_eq!(count(&conn, "SELECT COUNT(*) FROM push_subscriptions WHERE last_sent_at IS NULL"), 1);
    // The keys can't be read.
    std::fs::write(push::operator_keys_path(&ws), "{").unwrap();
    assert_eq!(cli(&ws, true, ASK).code, Some(0));
    assert_eq!((count(&conn, "SELECT COUNT(*) FROM operator_asks"), receiver.paths().len()), (2, 2));
    assert!(push_log(&ws)[2].ends_with("Web Push ask #2: not sent, because it couldn't be set up"), "{:?}", push_log(&ws));
}

/// PUSH_ALERTS_BIN runs this on another build of the program. The gate runs it on the release build.
#[test]
fn real_addresses_and_tls_are_always_checked() {
    let release = std::env::var_os("PUSH_ALERTS_BIN");
    let (_tmp, ws, conn) = workspace();
    let keys = push::ensure_operator_keys(&ws).unwrap();
    for bad in ["http://127.0.0.1:9/x", "http://[::1]:9/x", "http://example.invalid/x", "ftp://127.0.0.1/x", "127.0.0.1:9/x"] {
        let refused = try_subscribe(&ws, &conn, bad).unwrap_err();
        assert_eq!((refused.status, refused.message.as_str()), (400, "push subscription endpoint must use https://"), "{bad}");
        assert!(push::build_vapid_auth_header(bad, &keys).is_err(), "{bad}");
    }
    let run = |plain: bool| {
        let mut cmd = cli_cmd(&ws.repo_root, plain);
        if let Some(bin) = &release {
            let mut other = Command::new(bin);
            for (k, v) in cmd.get_envs() { match v { Some(v) => other.env(k, v), None => other.env_remove(k) }; }
            other.args(cmd.get_args());
            cmd = other;
        }
        cmd.args(ASK);
        finish(cmd)
    };
    // A plain HTTP row that got into the database anyway is refused, even with the test setting on.
    let receiver = Receiver::start();
    subscribe(&ws, &conn, receiver.port, "ok");
    conn.execute("UPDATE push_subscriptions SET endpoint='http' || substr(endpoint, 6)", []).unwrap();
    assert_eq!(run(true).code, Some(0));
    let saved = |sql: &str| conn.query_row(sql, [], |r| r.get::<_, Option<String>>(0)).unwrap().unwrap_or_default();
    assert!(saved("SELECT last_error FROM push_subscriptions").contains("must start with https://"));
    assert!(receiver.paths().is_empty());
    conn.execute("DELETE FROM push_subscriptions", []).unwrap();
    // Without the test setting, a debug build uses TLS on loopback. A release build does with the setting on too.
    let (port, first_bytes) = tls_listener(false);
    subscribe(&ws, &conn, port, "x");
    assert_eq!(run(release.is_some()).code, Some(0));
    assert_eq!(*first_bytes.lock().unwrap(), [0x16], "a TLS handshake, not plain HTTP");
    conn.execute("DELETE FROM push_subscriptions", []).unwrap();
    // The test setting never applies to a name, even one that means loopback.
    let (port, first_bytes) = tls_listener(false);
    try_subscribe(&ws, &conn, &format!("https://localhost:{port}/x")).unwrap();
    assert_eq!(run(true).code, Some(0));
    assert!(first_bytes.lock().unwrap().iter().all(|b| *b == 0x16), "{first_bytes:?}");
    println!("ADDRESSES checked release={}", release.is_some());
}

#[test]
fn another_database_writer_does_not_delay_a_send() {
    in_own_process("another_database_writer_does_not_delay_a_send", || {
        let (_tmp, ws, conn) = workspace();
        let (port, first_bytes) = tls_listener(true);
        subscribe(&ws, &conn, port, "x");
        conn.execute_batch("BEGIN IMMEDIATE").unwrap();
        push::notify_async(&ws, "t".into(), "b".into(), "/".into(), "peerswarm-test".into(), None);
        let start = Instant::now();
        while first_bytes.lock().unwrap().is_empty() && start.elapsed() < Duration::from_secs(5) { thread::sleep(Duration::from_millis(10)); }
        assert_eq!(*first_bytes.lock().unwrap(), [0x16], "the send waited for the database lock");
        conn.execute_batch("ROLLBACK").unwrap();
    });
}

const SCREEN_CLI: &str = r#"
import sys, time, pathlib
d = pathlib.Path(sys.argv[1]); last = None
while True:
    now = (d / "screen").read_text()
    if now != last:
        sys.stdout.write("\x1b[2J\x1b[3J\x1b[H" + now.rstrip("\n").replace("\n", "\r\n")); sys.stdout.flush()
        last = now; (d / "ready.log").write_text("x")
    time.sleep(0.02)
"#;

fn screen(what: char) -> String {
    if what == '-' { return format!("  Example no prompt\n{RULE}\n❯\u{a0}\n{RULE}\n  ⏵⏵ bypass permissions on (shift+tab to cycle)\n"); }
    format!("╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌\n │ Example reason {what}\n Do you want to proceed?\n ❯ 1. Yes\n   2. No\n Esc to cancel · Tab to amend\n")
}

/// A fake Claude in a private tmux server, the server's checks, and the approval alerts they sent.
struct Prompts { peer: FakeUsagePeer, alerts: Arc<Mutex<usize>>, _hook: push::TestPushHookGuard }

impl Prompts {
    fn start() -> Self {
        let mut peer = FakeUsagePeer::start_sized("claude", SCREEN_CLI, (100, 30), &[("screen", &screen('-'))]);
        // The server's first tmux command must be claude's. tmux also runs an after-display-message hook for a pane
        // that doesn't exist, so a check of another peer would use up the one-time hooks below.
        peer.ws.config.peers.retain(|id, _| id == "claude");
        let alerts: Arc<Mutex<usize>> = Arc::default();
        let (seen, root) = (Arc::clone(&alerts), peer.ws.repo_root.clone());
        let hook = push::install_test_push_hook(move |p| {
            if p.repo_root == root { assert_eq!(p.tag, "peerswarm-asking-claude"); *seen.lock().unwrap() += 1; }
            Ok(())
        });
        Self { peer, alerts, _hook: hook }
    }
    fn show(&self, what: char) {
        show_screen(&self.peer, what);
    }
    fn server(&mut self) { server::collect_once(&self.peer.ws, &mut self.peer.conn, false, false, false, false); }
    fn cli(&self, args: &[&str]) -> Ran {
        let mut cmd = Command::new(bin_path());
        self.peer.tmux.configure_child_cmd(&mut cmd);
        cmd.arg("--root").arg(&self.peer.ws.repo_root).args(args);
        finish(cmd)
    }
    /// Runs steps such as "SA": a check by the server (S) or a real CLI command (C), of a screen with prompt A, prompt
    /// B or none (-). Others: "S!" pane not found, "S?" screen can't be read, "Se" check fails, "Sr" server restarts,
    /// "PA" the pane's process is replaced during a server check, "KK" and "KG" it ends before one,
    /// "D" dismiss, "U" undo it, and "W" runs `peerswarm wait`, which also clears the dismissal.
    fn run(&mut self, steps: &str) -> usize {
        for step in steps.split(' ') {
            let mut chars = step.chars();
            match (chars.next().unwrap(), chars.next()) {
                ('S', Some('!')) => {
                    let (session, _) = self.peer.ws.tmux_session_for("claude");
                    self.peer.tmux(&["rename-session", "-t", &session, "example-hidden"]);
                    self.server();
                    self.peer.tmux(&["rename-session", "-t", "example-hidden", &session]);
                }
                ('S', Some('?')) => {
                    // The session disappears after the pane is found, so reading its screen fails. The pane is found
                    // with list-panes. Since #145 the screen is captured first and then checked with display-message in
                    // the same tmux command, so the rename has to come after list-panes, not after display-message.
                    let (session, _) = self.peer.ws.tmux_session_for("claude");
                    self.peer.tmux(&["set-hook", "-g", "after-list-panes", &format!("rename-session -t '{session}' example-hidden")]);
                    let health = tmux::probe_peer_health(&self.peer.ws, &self.peer.conn, "claude").unwrap();
                    assert!(health.pane_alive && health.status != "asking", "the pane must be found, but not its screen: {}", health.status);
                    self.peer.tmux(&["rename-session", "-t", "example-hidden", &session]);
                    self.server();
                    let status = tmux::get_peer_record(&self.peer.conn, "claude").unwrap().status;
                    assert_eq!(status, "starting", "the server must find the pane, but not its screen");
                    self.peer.tmux(&["set-hook", "-gu", "after-list-panes"]);
                    self.peer.tmux(&["rename-session", "-t", "example-hidden", &session]);
                }
                ('S', Some('e')) => {
                    self.peer.conn.execute_batch("CREATE TRIGGER example_probe BEFORE UPDATE OF status ON peers BEGIN SELECT RAISE(ABORT,'example'); END").unwrap();
                    self.server();
                    self.peer.conn.execute_batch("DROP TRIGGER example_probe").unwrap();
                }
                ('P', Some(what)) => {
                    // Another process, already showing a prompt, takes the pane's place after the check reads the PID
                    // and before it reads the screen.
                    let dir = self.peer.dir.join("other-process");
                    std::fs::create_dir(&dir).unwrap();
                    std::fs::write(dir.join("screen"), screen(what)).unwrap();
                    self.peer.tmux.track_session("example-other");
                    self.peer.tmux(&["new-session", "-d", "-x", "100", "-y", "30", "-s", "example-other",
                        &format!("exec python3 {}/cli.py {}", self.peer.dir.display(), dir.display())]);
                    let start = Instant::now();
                    while !tmux::capture_pane("example-other", 0).unwrap().contains("Tab to amend") {
                        assert!(start.elapsed() < Duration::from_secs(10), "the other process never showed its prompt");
                        thread::sleep(Duration::from_millis(20));
                    }
                    // It takes claude's place in claude's own window, as a new process in the same pane would. That
                    // pane keeps claude's pane tag, so this one carries it too (#145).
                    let tag = tmux::scoped_target_tag(&self.peer.ws, &self.peer.target);
                    self.peer.tmux(&["set-option", "-p", "-t", "example-other", "@peerswarm_target", &tag]);
                    let before = tmux::pane_info(&self.peer.target).unwrap();
                    self.peer.tmux(&["set-hook", "-g", "after-display-message", &format!(
                        "set-hook -gu after-display-message ; swap-pane -s example-other -t '{}'", self.peer.target)]);
                    self.server();
                    let after = tmux::pane_info(&self.peer.target).unwrap();
                    assert!(!before.0 && !after.0 && before.1 != after.1, "the pane's process must change during the check");
                    assert!(tmux::capture_pane(&self.peer.target, 0).unwrap().contains("Tab to amend"));
                }
                ('K', Some(how)) => {
                    // The prompt's process ends, the server checks, then a new process starts. 'K': the dead pane
                    // stays. 'G': the whole session is gone.
                    let cli = format!("exec python3 {0}/cli.py {0}", self.peer.dir.display());
                    let (session, window) = self.peer.ws.tmux_session_for("claude");
                    if how == 'K' {
                        self.peer.tmux(&["set-option", "-g", "remain-on-exit", "on"]);
                        self.peer.tmux(&["respawn-pane", "-k", "-t", &self.peer.target, "true"]);
                        let start = Instant::now();
                        while !tmux::pane_info(&self.peer.target).is_some_and(|(dead, _)| dead) {
                            assert!(start.elapsed() < Duration::from_secs(10), "the pane never died");
                            thread::sleep(Duration::from_millis(20));
                        }
                        self.server();
                        self.peer.tmux(&["respawn-pane", "-k", "-t", &self.peer.target, &cli]);
                    } else {
                        let pid = tmux::pane_info(&self.peer.target).unwrap().1;
                        self.peer.tmux(&["kill-session", "-t", &session]);
                        let start = Instant::now();
                        while peerswarm::proc_util::is_process_alive(pid, 0) {
                            assert!(start.elapsed() < Duration::from_secs(10), "the process never ended");
                            thread::sleep(Duration::from_millis(20));
                        }
                        self.server();
                        let mut again = vec!["new-session", "-d", "-P", "-F", "#{pane_id}", "-x", "100", "-y", "30", "-s", &session];
                        if let Some(window) = &window { again.extend(["-n", window]); }
                        again.push(&cli);
                        let out = Command::new("tmux").arg("-S").arg(self.peer.tmux.socket_path()).args(&again).output().unwrap();
                        assert!(out.status.success(), "{again:?}");
                        // A new session, so it is started and owned the way a launch does it (#145).
                        tag_as_launched(self.peer.tmux.socket_path(), &self.peer.ws, "claude", String::from_utf8_lossy(&out.stdout).trim());
                    }
                }
                ('S', Some('r')) => self.peer.conn = open_workspace_db(&self.peer.ws).unwrap(),
                ('S', Some(what)) => { self.show(what); self.server(); }
                ('C', Some(what)) => { self.show(what); assert_eq!(self.cli(&["peer", "health", "--peer", "claude"]).code, Some(0)); }
                ('D', None) => {
                    let rec = tmux::get_peer_record(&self.peer.conn, "claude").unwrap();
                    let hash = tmux::compute_status_evidence_hash(rec.status_evidence.as_deref()).unwrap();
                    tmux::dismiss_peer_health(&self.peer.conn, "claude", "asking", &hash).unwrap();
                }
                ('U', None) => { tmux::clear_peer_health_dismissal(&self.peer.conn, "claude").unwrap(); }
                ('W', None) => {
                    let ran = self.cli(&["wait", "--peer", "claude", "--timeout", "1"]);
                    assert_eq!(ran.code, Some(124), "{}", ran.err);
                }
                other => panic!("{other:?}"),
            }
        }
        *self.alerts.lock().unwrap()
    }
}

fn show_screen(peer: &FakeUsagePeer, what: char) {
    let (next, path) = (peer.dir.join("screen.next"), peer.dir.join("screen"));
    std::fs::write(&next, screen(what)).unwrap();
    std::fs::rename(&next, &path).unwrap();
    let (mark, last) = if what == '-' { ("Example no prompt".to_string(), "bypass permissions") } else { (format!("Example reason {what}"), "Tab to amend") };
    let start = Instant::now();
    loop {
        let shown = tmux::capture_pane(&peer.target, 0).unwrap();
        if shown.contains(&mark) && shown.contains(last) && (what != '-' || !shown.contains("proceed")) {
            assert_eq!(tmux::classify_screen("claude", &shown).0 == "asking", what != '-');
            return;
        }
        assert!(start.elapsed() < Duration::from_secs(10), "screen {what} was never shown");
        thread::sleep(Duration::from_millis(20));
    }
}

/// Fewer alerts now than before means fewer repeats for a prompt that's still open, not a missed new prompt. The one
/// known gap is marked "limit".
/// (steps, alerts now, alerts before this fix, why). PUSH_ALERTS_COMPARE runs the old code and checks the second number.
const APPROVALS: &[(&str, usize, usize, &str)] = &[
    ("SA", 1, 1, "only the server checks"),
    ("CA SA", 1, 0, "the bug: another check saw it first"),
    ("SA CA SA CA CA SA", 1, 1, "many checks, one prompt"),
    ("CA CA SA SA CA SA", 1, 0, "many checks, another check first"),
    ("SA S- SA", 2, 2, "a new prompt with the same reason"),
    ("SA S- CA SA", 2, 1, "the same, but another check saw it first"),
    ("SA C- SA", 1, 2, "only another check saw no prompt"),
    ("SA C- CA SA", 1, 1, "limit: a new prompt with the same reason between two server checks"),
    ("CA SA C- SA", 1, 1, "another check first, then only another check saw no prompt"),
    ("SA SB", 2, 2, "a different reason"),
    ("SA CB SB", 2, 1, "a different reason, another check first"),
    ("CA SA CB SB CA SA", 3, 0, "each prompt seen first by another check"),
    ("SA CB CA SA", 1, 1, "another check saw a different prompt between two server checks"),
    ("SA S! SA", 1, 2, "pane not found"),
    ("SA S? SA", 1, 2, "screen can't be read"),
    ("SA Se SA", 1, 1, "the check fails"),
    ("Se SA", 1, 1, "the check fails, then works"),
    ("CA S! SA", 1, 1, "another check first, then pane not found"),
    ("SA Sr SA", 1, 1, "restart with the same prompt"),
    ("SA Sr CA SA Sr SA", 1, 1, "restarts and another check"),
    ("SA S- Sr CA SA", 2, 1, "a new prompt with the same reason after a restart, another check first"),
    ("CA D SA SA", 0, 0, "dismissed before the server's check"),
    ("SA D SA CA SA", 1, 1, "dismissed after its alert"),
    ("CA D SA U SA", 0, 0, "dismissal undone while the prompt is open"),
    ("SA D SA U CA SA", 1, 1, "dismissal undone after its alert"),
    ("CA D SA S- SA", 1, 1, "a new prompt with the dismissed prompt's reason"),
    ("CA D SA S- CA SA", 1, 0, "the same, another check first"),
    ("CA D S? SA", 0, 1, "a screen that can't be read must not end a dismissal"),
    ("SA D S? SA", 1, 2, "the same after its alert"),
    ("CA D S! S! SA", 0, 1, "a pane that can't be found, whose process is still running, must not end one either"),
    ("CA D S? S- SA", 1, 1, "then the server sees that it's gone, so the next prompt alerts"),
    ("CA D KK SA", 1, 1, "a dead pane ends a dismissal, as before"),
    ("CA D KG SA", 1, 1, "so does a missing pane whose process has ended"),
    ("S- PA SA", 1, 1, "the pane's process is replaced between its PID and its screen"),
    ("SA D SB", 2, 2, "dismissed, then a different reason"),
    ("CA D SA CB SB", 1, 0, "the same, another check first"),
    // A dismissed prompt stays quiet while it's open, even if `peerswarm wait` ends the dismissal. Once the server sees
    // that it's gone, the next prompt alerts, even with the same reason.
    ("CA D SA W SA", 0, 1, "`peerswarm wait` ends a dismissal while the prompt is open"),
    ("SA D SA W CA SA W SA", 1, 2, "the same after its alert, with another check and a second wait"),
    ("CA D SA W SA S- SA", 1, 2, "then the prompt goes away and a new one has the same reason"),
    ("CA D SA W SA S- CA SA", 1, 1, "the same, but another check sees the new prompt first"),
    ("SA W SA", 1, 2, "`peerswarm wait` changes the status while the prompt is open"),
];

#[test]
fn each_new_prompt_gets_one_alert_whoever_checks_first() {
    in_own_process("each_new_prompt_gets_one_alert_whoever_checks_first", || {
        let old = std::env::var("PUSH_ALERTS_COMPARE").is_ok();
        let mut wrong = Vec::new();
        for (steps, now, before, why) in APPROVALS {
            let (got, want) = (Prompts::start().run(steps), if old { *before } else { *now });
            println!("APPROVAL {steps}: alerts={got} expected={want} ({why})");
            if got != want { wrong.push(format!("{steps}: {got}, not {want} ({why})")); }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    });
}

#[test]
fn approval_state_is_saved_before_its_alert_and_by_one_server() {
    in_own_process("approval_state_is_saved_before_its_alert_and_by_one_server", || {
        let saved = |p: &Prompts| peerswarm::db::get_meta(&p.peer.conn, "server_prompt.claude");
        let mut p = Prompts::start();
        // Other checks never change the server's row.
        assert_eq!((p.run("CA C- CB"), saved(&p)), (0, None));
        p.peer.conn.execute_batch("CREATE TRIGGER example BEFORE INSERT ON schema_meta WHEN NEW.key='server_prompt.claude' BEGIN SELECT RAISE(ABORT,'example'); END").unwrap();
        assert_eq!((p.run("SA SA"), saved(&p)), (0, None), "not saved, so not sent");
        p.peer.conn.execute_batch("DROP TRIGGER example").unwrap();
        assert_eq!(p.run("SA SA"), 1, "the next check tries again");
        let row = saved(&p).unwrap();
        let (pid, hash) = row.split_once(':').unwrap();
        assert!(pid.parse::<u32>().is_ok() && hash.len() == 64 && hash.bytes().all(|b| b.is_ascii_hexdigit()), "only a PID and a hash: {row}");
        p.run("S-");
        assert_eq!(saved(&p).as_deref(), Some("none"));
        assert_eq!(peerswarm::db::get_meta(&p.peer.conn, "version").as_deref(), Some(peerswarm::db::SCHEMA_VERSION));
        // Two servers check the same new prompt at the same time. Only this thread has its private socket set, so give
        // the same one to the server threads through the environment. This process runs no other test.
        std::env::set_var(tmux::ENV_TEST_TMUX_ROOT, p.peer.tmux.root_dir());
        std::env::set_var(tmux::ENV_TEST_TMUX_SOCKET, p.peer.tmux.socket_path());
        for round in 1..=5 {
            p.run("S-");
            p.show('A');
            let before = *p.alerts.lock().unwrap();
            let start = Arc::new(Barrier::new(2));
            let servers: Vec<_> = (0..2).map(|_| {
                let (ws, start) = (p.peer.ws.clone(), Arc::clone(&start));
                thread::spawn(move || {
                    let mut conn = open_workspace_db(&ws).unwrap();
                    start.wait();
                    server::collect_once(&ws, &mut conn, false, false, false, false);
                })
            }).collect();
            for s in servers { s.join().unwrap(); }
            assert_eq!(*p.alerts.lock().unwrap(), before + 1, "round {round}");
        }
    });
}

/// Real server processes with a private tmux server, stopped and started again.
#[test]
fn a_restarted_server_alerts_only_for_new_prompts() {
    let peer = FakeUsagePeer::start_sized("claude", SCREEN_CLI, (100, 30), &[("screen", &screen('-'))]);
    let config = peer.ws.repo_root.join("peerswarm.toml");
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(&config, format!("{text}\n[dashboard]\npoll_interval_secs = 1\n")).unwrap();
    let receiver = Receiver::start();
    subscribe(&peer.ws, &peer.conn, receiver.port, "ok");
    let wait = |what: &str, done: &dyn Fn() -> bool| {
        let start = Instant::now();
        while !done() {
            assert!(start.elapsed() < Duration::from_secs(20), "{what}");
            thread::sleep(Duration::from_millis(50));
        }
    };
    let checked_at = || peer.conn.query_row("SELECT last_seen_at FROM peers WHERE id='claude'", [], |r| r.get::<_, Option<String>>(0)).unwrap();
    let checks = |n: usize| for _ in 0..n { let last = checked_at(); wait("the server stopped checking", &|| checked_at() != last); };
    let serve = || {
        let mut cmd = Command::new(bin_path());
        peer.tmux.configure_child_cmd(&mut cmd);
        cmd.env("PEERSWARM_TEST_PUSH_PLAIN_LOOPBACK", "1").arg("--root").arg(&peer.ws.repo_root)
            .args(["serve", "--bind", "127.0.0.1", "--port", "0", "--no-watchdog", "--no-usage-probe", "--no-auto-failover", "--no-gh-watch"])
            .stdout(std::process::Stdio::null()).stderr(std::process::Stdio::null());
        ChildGroupGuard::spawn(&mut cmd)
    };
    let other_check = || {
        let mut cmd = Command::new(bin_path());
        peer.tmux.configure_child_cmd(&mut cmd);
        assert_eq!(finish({ cmd.arg("--root").arg(&peer.ws.repo_root).args(["peer", "health", "--peer", "claude"]); cmd }).code, Some(0));
    };
    let mut running = serve();
    checks(2);
    show_screen(&peer, 'A');
    wait("no first alert", &|| receiver.paths().len() == 1);
    wait("the first alert was never logged", &|| push_log(&peer.ws).len() == 1);
    running.terminate_and_wait();
    other_check();
    let mut running = serve();
    checks(3);
    assert_eq!(receiver.paths().len(), 1, "the same prompt after a restart");
    running.terminate_and_wait();
    show_screen(&peer, 'B');
    other_check();
    let mut running = serve();
    wait("no alert for a prompt another check saw while the server was stopped", &|| receiver.paths().len() == 2);
    checks(3);
    running.terminate_and_wait();
    assert_eq!(receiver.paths().len(), 2);
    let log = push_log(&peer.ws);
    assert!(log.len() == 2 && log.iter().all(|l| l.ends_with("Web Push asking: accepted=1/1 expired=0 failed=0 unknown=0")), "{log:?}");
}

/// A usage check that may have interrupted agy tells the operator by chat. It can run in a CLI command or the server.
#[test]
fn an_interrupted_usage_check_alerts_from_the_cli_and_the_server() {
    in_own_process("an_interrupted_usage_check_alerts_from_the_cli_and_the_server", || {
        for in_server in [false, true] {
            let (_, _, idle) = agy_helper_screens().remove(0);
            let after = idle.replace("  Done. Waiting for reviews.", "  Done. Waiting for reviews.\n  Interrupted (example text)");
            let mut peer = FakeUsagePeer::start("agy", &idle, "interrupts", &after);
            let receiver = Receiver::start();
            subscribe(&peer.ws, &peer.conn, receiver.port, "slow");
            if in_server {
                std::env::set_var("PEERSWARM_TEST_PUSH_PLAIN_LOOPBACK", "1");
                server::collect_once(&peer.ws, &mut peer.conn, false, true, false, false);
                push::wait_before_exit(Duration::from_secs(10));
            } else {
                let mut cmd = Command::new(bin_path());
                peer.tmux.configure_child_cmd(&mut cmd);
                cmd.env("PEERSWARM_TEST_PUSH_PLAIN_LOOPBACK", "1").arg("--root").arg(&peer.ws.repo_root).args(["--json", "budget", "--probe"]);
                let ran = finish(cmd);
                assert_eq!(ran.code, Some(0), "{}", ran.err);
                serde_json::from_str::<serde_json::Value>(&ran.out).expect("the output must still be JSON");
            }
            assert_eq!(peer.keys(), peer.one_check(), "in_server={in_server}");
            assert_eq!(count(&peer.conn, "SELECT COUNT(*) FROM messages WHERE to_peer='operator' AND kind='chat'"), 1, "in_server={in_server}");
            assert_eq!(receiver.paths(), ["slow"], "in_server={in_server}");
            let log = push_log(&peer.ws);
            assert!(log.len() == 1 && log[0].ends_with("Web Push chat: accepted=1/1 expired=0 failed=0 unknown=0"), "{log:?}");
        }
    });
}

#[test]
fn sends_use_a_limited_number_of_threads() {
    in_own_process("sends_use_a_limited_number_of_threads", || {
        let (_tmp, ws, conn) = workspace();
        let receiver = Receiver::start();
        std::env::set_var("PEERSWARM_TEST_PUSH_PLAIN_LOOPBACK", "1");
        // Failed sends must give their threads back, or the sends below would be one at a time.
        for n in 0..20 { subscribe(&ws, &conn, receiver.port, &format!("{}-{n}", ["fail", "drop", "gone"][n % 3])); }
        for _ in 0..2 { push::send_push_to_all(&ws, &conn, "t", "b", "/", "peerswarm-test", None).unwrap(); }
        conn.execute("DELETE FROM push_subscriptions", []).unwrap();
        receiver.hits.lock().unwrap().clear();
        *receiver.at_once.lock().unwrap() = (0, 0);
        let earlier = push_log(&ws).len();
        for n in 0..20 { subscribe(&ws, &conn, receiver.port, &format!("slow-{n}")); }
        for _ in 0..2 { push::notify_async(&ws, "t".into(), "b".into(), "/".into(), "peerswarm-test".into(), None); }
        push::wait_before_exit(Duration::from_secs(30));
        let most = receiver.at_once.lock().unwrap().1;
        // 16 shared, plus each alert's own thread, which sends one at a time while they're all in use, as before.
        assert!((10..=18).contains(&most), "{most} requests at once");
        assert_eq!(receiver.paths().len(), 40, "each alert to each device, once");
        let log = push_log(&ws);
        assert!(log.len() == earlier + 2 && log[earlier..].iter().all(|l| l.ends_with("accepted=20/20 expired=0 failed=0 unknown=0")), "{log:?}");
    });
}

#[test]
fn an_alert_thread_that_cannot_start_never_writes_a_log_on_the_callers_thread() {
    in_own_process("an_alert_thread_that_cannot_start_never_writes_a_log_on_the_callers_thread", || {
        let (_tmp, ws, _conn) = workspace();
        thread::spawn(|| { thread::sleep(Duration::from_secs(10)); eprintln!("stuck on the log"); std::process::exit(3) });
        let old_log = ws.swarm_log_path.with_extension("before");
        if ws.swarm_log_path.exists() { std::fs::rename(&ws.swarm_log_path, &old_log).unwrap(); }
        let fifo = std::ffi::CString::new(ws.swarm_log_path.to_str().unwrap()).unwrap();
        assert_eq!(unsafe { libc::mkfifo(fifo.as_ptr(), 0o600) }, 0);
        // A real failure to start a thread: this user may have no more of them.
        let mut limit = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
        assert_eq!(unsafe { libc::getrlimit(libc::RLIMIT_NPROC, &mut limit) }, 0);
        let none = libc::rlimit { rlim_cur: 1, rlim_max: limit.rlim_max };
        assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_NPROC, &none) }, 0);
        assert!(thread::Builder::new().spawn(|| {}).is_err(), "threads must not be able to start");
        let start = Instant::now();
        push::notify_async(&ws, "t".into(), "b".into(), "/".into(), "peerswarm-chat-x".into(), None);
        assert!(start.elapsed() < Duration::from_secs(1), "{:?}", start.elapsed());
        // The log works again and threads can start, so the time-limited step logs the saved result, without waiting.
        assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_NPROC, &limit) }, 0);
        std::fs::rename(&ws.swarm_log_path, ws.swarm_log_path.with_extension("fifo")).unwrap();
        let start = Instant::now();
        push::wait_before_exit(push::EXIT_WAIT);
        assert!(start.elapsed() < Duration::from_secs(1), "{:?}", start.elapsed());
        let log = push_log(&ws);
        assert!(log.len() == 1 && log[0].ends_with("Web Push chat: not sent, because it couldn't be set up"), "{log:?}");
    });
}

#[test]
fn plain_http_is_only_for_a_private_test_workspace() {
    in_own_process("plain_http_is_only_for_a_private_test_workspace", || {
        let (_tmp, ws, conn) = workspace();
        std::env::set_var("PEERSWARM_TEST_PUSH_PLAIN_LOOPBACK", "1");
        let send = |ws: &Workspace| push::send_push_to_all(ws, &conn, "t", "b", "/", "peerswarm-test", None).unwrap();
        // The public functions don't check the workspace first, so the sender has to.
        for outside in ["repo_root", "state_dir", "db_path"] {
            let mut bad = ws.clone();
            match outside {
                "repo_root" => bad.repo_root = "/usr/share".into(),
                "state_dir" => bad.state_dir = "/usr/share".into(),
                _ => bad.db_path = "/usr/share/example.db".into(),
            }
            let (port, first_bytes) = tls_listener(false);
            subscribe(&ws, &conn, port, "x");
            send(&bad);
            assert_eq!(*first_bytes.lock().unwrap(), [0x16], "{outside}: must use TLS, not plain HTTP");
            conn.execute("DELETE FROM push_subscriptions", []).unwrap();
        }
    });
}

#[test]
fn plain_http_in_tests_never_follows_a_redirect() {
    let (_tmp, ws, conn) = workspace();
    let (receiver, other) = (Receiver::start(), Receiver::start());
    subscribe(&ws, &conn, receiver.port, &format!("redirect-{}", other.port));
    let ran = cli(&ws, true, &["--json", "ask", "test-push"]);
    println!("REDIRECT first={:?} followed={:?}", receiver.paths().len(), other.paths());
    assert_eq!((receiver.paths().len(), other.paths()), (1, Vec::<String>::new()), "a redirect must not be followed");
    assert_eq!(serde_json::from_str::<serde_json::Value>(&ran.out).unwrap()["failed"], 1);
    let last_err: Option<String> = conn
        .query_row("SELECT last_error FROM push_subscriptions LIMIT 1", [], |r| r.get(0))
        .unwrap();
    assert_eq!(last_err.as_deref(), Some("HTTP 302 (redirect not followed)"));
}

struct FakeGithubEnv {
    port: u16,
    path_env: String,
    hits: Arc<Mutex<Vec<(String, String)>>>,
    shutdown: Arc<(Mutex<bool>, std::sync::Condvar)>,
}

impl FakeGithubEnv {
    fn setup(tmp: &TempDir, ws: &Workspace) -> Self {
        let cfg_path = ws.repo_root.join("peerswarm.toml");
        let cfg = std::fs::read_to_string(&cfg_path).unwrap();
        let updated = cfg.replace(
            "[github]\nenabled = false",
            "[github]\nenabled = true\nrepo = \"example/repo\"",
        );
        assert!(
            updated.contains("repo = \"example/repo\""),
            "config did not match expected [github] block"
        );
        std::fs::write(&cfg_path, updated).unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let hits: Arc<Mutex<Vec<(String, String)>>> = Arc::default();
        let shutdown = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
        let (hits_srv, shutdown_srv) = (Arc::clone(&hits), Arc::clone(&shutdown));
        thread::spawn(move || {
            for mut stream in listener.incoming().flatten() {
                let (hits_c, shutdown_c) = (Arc::clone(&hits_srv), Arc::clone(&shutdown_srv));
                thread::spawn(move || {
                    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                    let (mut data, mut buf) = (Vec::new(), [0u8; 4096]);
                    let (head, body) = loop {
                        let Ok(n) = stream.read(&mut buf) else { return };
                        if n == 0 {
                            return;
                        }
                        data.extend_from_slice(&buf[..n]);
                        let Some(end) = data.windows(4).position(|w| w == b"\r\n\r\n") else {
                            continue;
                        };
                        let head = String::from_utf8_lossy(&data[..end]).to_string();
                        let size = head
                            .lines()
                            .find_map(|l| {
                                l.to_ascii_lowercase()
                                    .strip_prefix("content-length: ")
                                    .and_then(|v| v.trim().parse::<usize>().ok())
                            })
                            .unwrap_or(0);
                        if data.len() >= end + 4 + size {
                            let body =
                                String::from_utf8_lossy(&data[end + 4..end + 4 + size]).to_string();
                            break (head, body);
                        }
                    };
                    let path = head.split(' ').nth(1).unwrap_or("/").to_string();
                    hits_c.lock().unwrap().push((path.clone(), body));
                    match path.as_str() {
                        "/slow" => {
                            thread::sleep(Duration::from_millis(350));
                            let resp =
                                "https://github.com/example/repo/issues/42#issuecomment-1\n";
                            let _ = write!(
                                stream,
                                "HTTP/1.1 201 Created\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp}",
                                resp.len()
                            );
                        }
                        "/fail" => {
                            thread::sleep(Duration::from_millis(100));
                            let resp = "fake github 500 error\n";
                            let _ = write!(
                                stream,
                                "HTTP/1.1 500 Internal Server Error\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp}",
                                resp.len()
                            );
                        }
                        "/hang" => {
                            let (lock, cv) = &*shutdown_c;
                            let mut done = lock.lock().unwrap();
                            while !*done {
                                done = cv.wait(done).unwrap();
                            }
                        }
                        _ => {
                            let _ = write!(
                                stream,
                                "HTTP/1.1 201 Created\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                            );
                        }
                    }
                });
            }
        });

        let bin_dir = tmp.path().join("fake-gh-bin");
        std::fs::create_dir_all(&bin_dir).unwrap();
        let gh_bin = bin_dir.join("gh");
        let gh_script = r#"#!/usr/bin/env python3
import json, os, sys, urllib.error, urllib.request
port = os.environ["PEERSWARM_TEST_GH_PORT"]
route = os.environ["PEERSWARM_TEST_GH_ROUTE"]
if route == "slow":
    # Writing to stderr before posting would fail with SIGPIPE if the parent exited early.
    print("notice: fake gh posting comment", file=sys.stderr, flush=True)
req = urllib.request.Request(
    f"http://127.0.0.1:{port}/{route}",
    data=json.dumps(sys.argv[1:]).encode("utf-8"),
    headers={"Content-Type": "application/json"},
    method="POST",
)
try:
    with urllib.request.urlopen(req, timeout=10) as r:
        sys.stdout.write(r.read().decode("utf-8", "replace"))
except urllib.error.HTTPError as e:
    sys.stderr.write(e.read().decode("utf-8", "replace"))
    sys.exit(1)
except Exception as e:
    sys.stderr.write(str(e) + "\n")
    sys.exit(1)
"#;
        std::fs::write(&gh_bin, gh_script).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&gh_bin, std::fs::Permissions::from_mode(0o755)).unwrap();
        }

        let path_env = format!(
            "{}:{}",
            bin_dir.display(),
            std::env::var("PATH").unwrap_or_default()
        );
        Self {
            port,
            path_env,
            hits,
            shutdown,
        }
    }

    fn run_ask(&self, ws: &Workspace, plain_push: bool, route: &str, extra_args: &[&str]) -> Ran {
        let mut cmd = cli_cmd(&ws.repo_root, plain_push);
        cmd.env("PATH", &self.path_env)
            .env("PEERSWARM_TEST_GH_PORT", self.port.to_string())
            .env("PEERSWARM_TEST_GH_ROUTE", route)
            .args(["--json", "ask", "create", "--from", "claude"])
            .args(extra_args);
        finish(cmd)
    }

    fn unblock_hang(&self) {
        let (lock, cv) = &*self.shutdown;
        *lock.lock().unwrap() = true;
        cv.notify_all();
    }
}

fn gh_ask_log_lines(ws: &Workspace) -> Vec<String> {
    std::fs::read_to_string(&ws.swarm_log_path)
        .unwrap_or_default()
        .lines()
        .filter(|l| l.contains("[gh-ask]"))
        .map(str::to_string)
        .collect()
}

/// Item #162: `ask create` mirrors onto GitHub from a background thread; wait cleanly with a short
/// bounded timeout before CLI exit so normal comments land (and errors log) before exit without
/// hanging forever on an unresponsive receiver or double-posting.
#[test]
fn ask_create_waits_for_github_comment_before_exit_and_bounds_slow_receiver() {
    let (tmp, ws, conn) = workspace();
    let gh = FakeGithubEnv::setup(&tmp, &ws);

    // 1. Slow receiver (350ms + stderr notice): comment must be delivered BEFORE `ask create` exits.
    let slow = gh.run_ask(
        &ws,
        false,
        "slow",
        &["--no-push", "--gh-issue", "42", "--subject", "Slow GH test", "--body", "Body 42"],
    );
    assert_eq!(slow.code, Some(0), "slow stderr: {}", slow.err);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&slow.out).unwrap()["gh_issue_number"],
        42
    );
    assert!(
        slow.took >= Duration::from_millis(300) && slow.took < Duration::from_millis(2500),
        "expected bounded wait for slow GH comment, took {:?}",
        slow.took
    );
    {
        let got = gh.hits.lock().unwrap();
        assert_eq!(got.len(), 1, "expected exactly 1 GH comment delivered before exit: {got:?}");
        assert_eq!(got[0].0, "/slow");
        let args: Vec<String> = serde_json::from_str(&got[0].1).unwrap();
        assert_eq!(&args[..5], ["issue", "comment", "42", "-R", "example/repo"]);
        assert_eq!(args[5], "--body");
        assert!(args[6].contains("Slow GH test") && args[6].contains("Body 42"), "{:?}", args[6]);
    }
    assert!(
        gh_ask_log_lines(&ws).is_empty(),
        "successful comment should not warn: {:?}",
        gh_ask_log_lines(&ws)
    );

    // 2. Failing receiver (HTTP 500): `ask create` still succeeds and logs `[gh-ask]` WARN before exit.
    let failed = gh.run_ask(
        &ws,
        false,
        "fail",
        &["--no-push", "--gh-issue", "43", "--subject", "Fail GH test", "--body", "Body 43"],
    );
    assert_eq!(failed.code, Some(0), "fail stderr: {}", failed.err);
    assert_eq!(gh.hits.lock().unwrap().len(), 2, "failed comment must not retry");
    let logs = gh_ask_log_lines(&ws);
    assert_eq!(logs.len(), 1, "expected 1 gh-ask warning before exit: {logs:?}");
    assert!(
        logs[0].contains("#43") && logs[0].contains("fake github 500 error"),
        "unexpected warning: {}",
        logs[0]
    );

    // 3. Unresponsive receiver (/hang): bounded wait (~2.75-3s), exit 0, valid JSON, no retry/double-post.
    let hung = gh.run_ask(
        &ws,
        false,
        "hang",
        &["--no-push", "--gh-issue", "44", "--subject", "Hang GH test", "--body", "Body 44"],
    );
    gh.unblock_hang();
    assert_eq!(hung.code, Some(0), "hang stderr: {}", hung.err);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&hung.out).unwrap()["subject"],
        "Hang GH test"
    );
    assert!(
        hung.took > Duration::from_millis(2500) && hung.took < MOST,
        "hung GH receiver must be bounded by exit wait, took {:?}",
        hung.took
    );
    assert_eq!(
        gh.hits.lock().unwrap().iter().filter(|(p, _)| p == "/hang").count(),
        1,
        "hung comment must be attempted once and never double-posted"
    );
    let logs = gh_ask_log_lines(&ws);
    assert_eq!(logs.len(), 2, "expected timeout warning logged: {logs:?}");
    assert!(
        logs[1].contains("#44") && logs[1].contains("stopped waiting before exit (not retried)"),
        "unexpected timeout warning: {}",
        logs[1]
    );

    // 4. `--no-gh`: skips GitHub mirroring completely and exits quickly.
    let no_gh = gh.run_ask(
        &ws,
        false,
        "hang",
        &[
            "--no-push",
            "--no-gh",
            "--gh-issue",
            "45",
            "--subject",
            "No GH test",
            "--body",
            "Body 45",
        ],
    );
    assert_eq!(no_gh.code, Some(0), "no-gh stderr: {}", no_gh.err);
    assert!(no_gh.took < Duration::from_millis(2500), "no-gh should not wait: {:?}", no_gh.took);
    assert_eq!(gh.hits.lock().unwrap().len(), 3);
    assert_eq!(count(&conn, "SELECT COUNT(*) FROM operator_asks"), 4);
}

/// OCR Review #814: waiting on push alerts and GitHub comments must run concurrently so a hanging
/// Web Push receiver never starves an in-flight `gh issue comment` and both share one `EXIT_WAIT`
/// wall-clock bound instead of doubling exit latency.
#[test]
fn ask_create_hanging_push_does_not_starve_github_comment_or_double_wait() {
    let (tmp, ws, conn) = workspace();
    let gh = FakeGithubEnv::setup(&tmp, &ws);
    let push_receiver = Receiver::start();
    subscribe(&ws, &conn, push_receiver.port, "hang");

    // 1. Web Push hangs while GitHub receiver answers after 350ms (+ stderr notice):
    //    GH comment must land cleanly before exit with zero `[gh-ask]` warnings, and total exit stays bounded.
    let ran = gh.run_ask(
        &ws,
        true,
        "slow",
        &["--gh-issue", "51", "--subject", "Push hang GH ok", "--body", "Body 51"],
    );
    assert_eq!(ran.code, Some(0), "stderr: {}", ran.err);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&ran.out).unwrap()["gh_issue_number"],
        51
    );
    assert!(
        ran.took > Duration::from_millis(2500) && ran.took < MOST,
        "total exit must stay bounded to one EXIT_WAIT, took {:?}",
        ran.took
    );
    {
        let got = gh.hits.lock().unwrap();
        assert_eq!(got.len(), 1, "GH comment must succeed before exit despite hanging push: {got:?}");
        assert_eq!(got[0].0, "/slow");
        let args: Vec<String> = serde_json::from_str(&got[0].1).unwrap();
        assert_eq!(&args[..5], ["issue", "comment", "51", "-R", "example/repo"]);
        assert!(args[6].contains("Push hang GH ok"), "{:?}", args[6]);
    }
    assert!(
        gh_ask_log_lines(&ws).is_empty(),
        "working GH comment must not warn when push hangs: {:?}",
        gh_ask_log_lines(&ws)
    );
    assert_eq!(push_receiver.paths(), ["hang"]);
    let plog = push_log(&ws);
    assert_eq!(plog.len(), 1, "{plog:?}");
    assert!(
        plog[0].contains("Web Push ask #1: accepted=0/1 expired=0 failed=0 unknown=1"),
        "{}",
        plog[0]
    );

    // 2. Both Web Push and GitHub hang: both time out and log concurrently inside ONE EXIT_WAIT (~2.75-3s, not 6s).
    let both = gh.run_ask(
        &ws,
        true,
        "hang",
        &["--gh-issue", "52", "--subject", "Both hang", "--body", "Body 52"],
    );
    gh.unblock_hang();
    assert_eq!(both.code, Some(0), "stderr: {}", both.err);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&both.out).unwrap()["gh_issue_number"],
        52
    );
    assert!(
        both.took > Duration::from_millis(2500) && both.took < MOST,
        "both hanging must share one concurrent EXIT_WAIT (not ~6s), took {:?}",
        both.took
    );
    assert_eq!(
        gh.hits.lock().unwrap().iter().filter(|(p, _)| p == "/hang").count(),
        1,
        "hung GH comment must not be retried"
    );
    let glogs = gh_ask_log_lines(&ws);
    assert_eq!(glogs.len(), 1, "expected GH timeout warning logged alongside push timeout: {glogs:?}");
    assert!(
        glogs[0].contains("#52") && glogs[0].contains("stopped waiting before exit (not retried)"),
        "{}",
        glogs[0]
    );
    let plog = push_log(&ws);
    assert_eq!(plog.len(), 2, "{plog:?}");
    assert!(
        plog[1].contains("Web Push ask #2: accepted=0/1 expired=0 failed=0 unknown=1"),
        "{}",
        plog[1]
    );
}
