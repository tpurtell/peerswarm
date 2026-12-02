//! Item #123 step 1: raw job files (`job-*.sh/.log/.exit/.exit.tmp`, anything in `remote-units/`) are never served by
//! `/api/artifact` or read for artifact summaries, `/api/job-log` redacts before it cuts, and a new failure alert
//! carries no raw log path. Every secret here is made up, and no test runs ssh or journalctl.
use super::*;
use peerswarm::{jobs, push, server, sessions, summarizer};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

const DAY: &str = "data/2026/12/02";
const RAW_BODY: &str = "FAKE_TOKEN_123 raw job file body";

fn workspace() -> (TempDir, Workspace, rusqlite::Connection) {
    let (tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let conn = open_workspace_db(&ws).unwrap();
    (tmp, ws, conn)
}

fn write(ws: &Workspace, rel: &str, body: &str) -> PathBuf {
    let p = ws.work_dir.join(rel);
    std::fs::create_dir_all(p.parent().unwrap()).unwrap();
    std::fs::write(&p, body).unwrap();
    p
}

struct Live {
    addr: SocketAddr,
    token: String,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl Live {
    fn start(ws: &Workspace) -> Live {
        let token = push::ensure_operator_keys(ws).unwrap().operator_token;
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let (ws_bg, stop_bg) = (ws.clone(), Arc::clone(&stop));
        let handle = thread::spawn(move || {
            let _ = server::serve_listener(listener, ws_bg, stop_bg, Arc::new(AtomicU64::new(1)));
        });
        Live { addr, token, stop, handle: Some(handle) }
    }

    /// (status line and headers, body)
    fn get(&self, path_q: &str) -> (String, String) {
        let mut s = TcpStream::connect(self.addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        let req = format!("GET {path_q} HTTP/1.1\r\nHost: localhost\r\nX-Operator-Token: {}\r\n\r\n", self.token);
        s.write_all(req.as_bytes()).unwrap();
        let mut buf = Vec::new();
        let _ = s.read_to_end(&mut buf);
        let text = String::from_utf8_lossy(&buf).to_string();
        let (h, b) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));
        (h.to_string(), b.to_string())
    }
}

impl Drop for Live {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        let _ = TcpStream::connect(self.addr);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

#[test]
fn test_item123_classifier_matches_raw_job_files_only() {
    for raw in [
        "job-foo.log",
        "job-foo.sh",
        "job-foo.exit",
        "job-foo.exit.tmp",
        "JOB-FOO.LOG",
        "Job-Foo.Exit.Tmp",
        "data/2026/12/02/job-gate-20261202-101010.log",
        "data\\2026\\12\\02\\job-foo.sh",
        "data/2026/12/02/remote-units/unit.service",
        "data/Remote-Units/peerswarm-x.exit",
        "remote-units/anything.txt",
    ] {
        assert!(jobs::is_raw_job_file_rel(raw), "{raw} is a raw job file");
    }
    for normal in [
        "data/2026/12/02/job-audit.md",
        "data/2026/12/02/my-job-report.md",
        "data/2026/12/02/job-summary.json",
        "data/2026/12/02/job-notes.txt",
        "data/2026/12/02/myjob-foo.log",
        "data/2026/12/02/build.log",
        "data/2026/12/02/job-foo.log.md",
        "data/2026/12/02/remote-units-notes.md",
        "data/2026/12/02/operator-uploads/abc123.png",
    ] {
        assert!(!jobs::is_raw_job_file_rel(normal), "{normal} is a normal report");
    }
}

#[test]
fn test_item123_artifact_api_and_summaries_refuse_raw_job_files() {
    let (_tmp, ws, conn) = workspace();
    let raw_rels = [
        format!("{DAY}/job-foo.log"),
        format!("{DAY}/job-foo.sh"),
        format!("{DAY}/job-foo.exit"),
        format!("{DAY}/job-foo.exit.tmp"),
        format!("{DAY}/JOB-FOO.LOG"),
        format!("{DAY}/remote-units/unit.service"),
    ];
    for rel in &raw_rels {
        write(&ws, rel, RAW_BODY);
    }
    let normal_rels = [
        format!("{DAY}/job-audit.md"),
        format!("{DAY}/my-job-report.md"),
        format!("{DAY}/job-summary.json"),
        format!("{DAY}/job-notes.txt"),
    ];
    for rel in &normal_rels {
        write(&ws, rel, if rel.ends_with(".json") { "{\"ok\":\"normal report\"}" } else { "normal report" });
    }
    // A benign name that links to a raw log, and a `work/data/remote-units` folder that is itself a link.
    std::os::unix::fs::symlink(ws.work_dir.join(&raw_rels[0]), ws.work_dir.join(format!("{DAY}/report.md"))).unwrap();
    let units_real = write(&ws, &format!("{DAY}/units-real/peerswarm-x.service"), RAW_BODY);
    std::os::unix::fs::symlink(units_real.parent().unwrap(), ws.data_dir.join("remote-units")).unwrap();

    let mut refused: Vec<String> = raw_rels.to_vec();
    refused.push(format!("{DAY}/report.md"));
    refused.push(format!("{DAY}/units-real/peerswarm-x.service"));
    refused.push("2026/12/02/job-foo.log".to_string()); // relative to work/data
    for rel in &refused {
        assert!(summarizer::resolve_safe_artifact_path(&ws, rel).is_none(), "resolver must refuse {rel}");
        assert!(
            matches!(
                summarizer::lookup_or_request_summary(&ws, &conn, "artifact", rel).unwrap(),
                summarizer::SummaryLookupOutcome::NotFound(_)
            ),
            "artifact summary must refuse {rel}"
        );
    }
    for rel in &normal_rels {
        assert!(summarizer::resolve_safe_artifact_path(&ws, rel).is_some(), "resolver must allow {rel}");
        assert!(
            !matches!(
                summarizer::lookup_or_request_summary(&ws, &conn, "artifact", rel).unwrap(),
                summarizer::SummaryLookupOutcome::NotFound(_)
            ),
            "artifact summary must allow {rel}"
        );
    }

    let live = Live::start(&ws);
    let mut requests: Vec<String> = refused.iter().map(|r| format!("/api/artifact?path={r}")).collect();
    requests.push(format!("/api/artifact?path={}", format!("{DAY}/job%2Dfoo%2Elog").replace('/', "%2F")));
    requests.push(format!("/api/artifact?path={DAY}/job-foo.log&raw=1"));
    for q in &requests {
        let (h, b) = live.get(q);
        assert!(h.starts_with("HTTP/1.1 403 Forbidden"), "{q} must be refused, got: {h}");
        assert!(b.contains("open the job page instead"), "{q}: {b}");
        assert!(!b.contains("FAKE_TOKEN_123"), "{q} leaked the file");
    }
    for rel in &normal_rels {
        let (h, b) = live.get(&format!("/api/artifact?path={rel}"));
        assert!(h.starts_with("HTTP/1.1 200 OK"), "{rel} must be served, got: {h}");
        assert!(b.contains("normal report"), "{rel}: {b}");
    }
}

/// 300 plain lines, a made-up 10-line PEM key, its END line, then 5 plain lines.
fn log_with_key() -> String {
    let mut s = String::new();
    for i in 0..300 {
        s.push_str(&format!("step {i} ok\n"));
    }
    s.push_str(&["-----BEGIN ", "PRIVATE KEY-----\n"].concat());
    for i in 0..10 {
        s.push_str(&format!("FAKE_PEM_BODY_LINE_{i:02} not a real key\n"));
    }
    s.push_str(&["-----END ", "PRIVATE KEY-----\n"].concat());
    for i in 1..=5 {
        s.push_str(&format!("after {i}\n"));
    }
    s
}

fn insert_job(conn: &rusqlite::Connection, name: &str, log_rel: &str, status: &str, notify_master: bool) -> i64 {
    conn.execute(
        "INSERT INTO jobs (name, peer_id, unit_name, host, workdir, command, log_path, exit_file, status, started_at,
                           exec_mode, notify_master)
         VALUES (?1, 'claude', ?2, 'local', '/tmp', 'echo ok', ?3, '', ?4, '2026-12-02T10:00:00Z', 'local', ?5)",
        rusqlite::params![name, format!("peerswarm-{name}.service"), log_rel, status, notify_master as i64],
    )
    .unwrap();
    conn.last_insert_rowid()
}

#[test]
fn test_item123_job_log_api_redacts_before_cutting() {
    let (_tmp, ws, conn) = workspace();
    let log_rel = format!("{DAY}/job-pem-20261202-100000.log");
    let text = log_with_key();
    write(&ws, &log_rel, &text);
    let id = insert_job(&conn, "pem", &log_rel, "succeeded", false);

    // The old order (cut to 10 lines, then redact) leaves key lines: the END line is in, the BEGIN line isn't.
    let all: Vec<&str> = text.lines().collect();
    let old = sessions::redact_secrets_for_workspace(&ws, &all[all.len() - 10..].join("\n"));
    assert!(old.contains("FAKE_PEM_BODY_LINE_09"), "the fixture must straddle the cut");

    // The API reader returns the overlap too, unredacted; the CLI reader is unchanged.
    let job = jobs::get_job(&conn, id).unwrap();
    let fetched = jobs::read_job_logs_for_api(&ws, &job, 10).unwrap();
    assert_eq!(fetched.lines().count(), 10 + jobs::API_JOB_LOG_OVERLAP_LINES);
    assert_eq!(fetched, all[all.len() - 138..].join("\n"));
    assert_eq!(jobs::read_job_logs(&ws, &conn, &id.to_string(), 10).unwrap(), all[all.len() - 10..].join("\n"));

    let live = Live::start(&ws);
    let (h, b) = live.get(&format!("/api/job-log?id={id}&lines=10"));
    assert!(h.starts_with("HTTP/1.1 200 OK"), "{h}");
    let v: serde_json::Value = serde_json::from_str(&b).unwrap();
    let content = v["content"].as_str().unwrap();
    assert!(!content.contains("FAKE_PEM_BODY"), "key lines leaked: {content}");
    assert!(!content.contains("PRIVATE KEY-----"), "{content}");
    let lines: Vec<&str> = content.lines().collect();
    assert_eq!(lines.len(), 10, "{content}");
    assert_eq!(lines[4], "[REDACTED:private_key]");
    assert_eq!(&lines[5..], &["after 1", "after 2", "after 3", "after 4", "after 5"]);

    // A clean, short log comes back whole.
    let short_rel = format!("{DAY}/job-short-20261202-100000.log");
    write(&ws, &short_rel, "one\ntwo\nthree\n");
    let short = insert_job(&conn, "short", &short_rel, "succeeded", false);
    let (_, b) = live.get(&format!("/api/job-log?id={short}&lines=50"));
    let v: serde_json::Value = serde_json::from_str(&b).unwrap();
    assert_eq!(v["content"].as_str().unwrap(), "one\ntwo\nthree");
}

#[test]
fn test_item123_job_log_api_reads_at_most_the_cap_and_drops_the_cut_line() {
    let (_tmp, ws, conn) = workspace();
    let log_rel = format!("{DAY}/job-big-20261202-100000.log");
    let cap = jobs::API_JOB_LOG_MAX_READ_BYTES;
    let mut text = "x".repeat(cap / 2);
    text.push('\n');
    text.push_str("FAKE_TOKEN_123_cut_line_start ");
    text.push_str(&"y".repeat(cap));
    text.push('\n');
    text.push_str("last line\n");
    write(&ws, &log_rel, &text);
    let id = insert_job(&conn, "big", &log_rel, "succeeded", false);
    let job = jobs::get_job(&conn, id).unwrap();
    // The read starts inside the long line, so that line is left out, not shown from its middle.
    assert_eq!(jobs::read_job_logs_for_api(&ws, &job, 10).unwrap(), "last line");
}

#[test]
fn test_item123_failure_alerts_carry_no_raw_log_path() {
    let (_tmp, ws, conn) = workspace();
    let log_rel = format!("{DAY}/job-fails-20261202-100000.log");
    write(&ws, &log_rel, "boom\n");
    let id = insert_job(&conn, "fails", &log_rel, "running", true);
    jobs::mark_job_finished(&ws, &conn, id, 3).unwrap();

    let rows: Vec<(String, String, String, Option<String>)> = conn
        .prepare("SELECT to_peer, subject, body, artifact_path FROM messages WHERE kind = 'alert' ORDER BY id")
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    let peers: Vec<&str> = rows.iter().map(|r| r.0.as_str()).collect();
    assert_eq!(peers, ["claude", "agy"], "the owner's alert, then the lead's");
    for (to, subject, body, artifact) in &rows {
        assert_eq!(artifact.as_deref(), None, "alert to {to} must not carry the raw log path");
        assert!(subject.starts_with(&format!("Durable job #{id} 'fails' FAILED")), "{subject}");
        assert!(body.starts_with(&format!("Detached job #{id} ")), "{body}");
    }
    let asks: i64 = conn
        .query_row("SELECT COUNT(*) FROM operator_asks WHERE artifact_path LIKE '%job-%'", [], |r| r.get(0))
        .unwrap();
    assert_eq!(asks, 0);
}
