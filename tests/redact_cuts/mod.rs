//! Item #160: text that's cut before it's saved has its secrets removed first. Every secret here is made up, and the
//! only model is a fake one on this machine's loopback.
use super::*;
use peerswarm::{auth, github, push, sessions, summarizer, usage};
use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};

/// The random part of a made-up secret. These letters aren't in any other text here.
fn random(n: usize) -> String {
    auth::sha256_hex(format!("fake-{n}").as_bytes()).chars().take(36)
        .map(|c| b"QZXJKVWYqzxjkvwy"[c.to_digit(16).unwrap() as usize] as char).collect()
}

/// True if `text` has 5 characters in a row from the secret's random part. Never prints the secret.
fn leaks(text: &str, secret: &str) -> bool {
    let body = secret.strip_prefix("ghp_").unwrap_or(secret).as_bytes();
    body.windows(5).any(|w| text.as_bytes().windows(5).any(|t| t == w))
}

/// A workspace, with a token that a pattern finds, and a value that's only found because it's in the key file.
fn workspace() -> (TempDir, Workspace, rusqlite::Connection, [String; 2]) {
    let (tmp, root) = setup_temp_repo();
    let mut ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let secrets = [format!("ghp_{}", random(1)), random(2)];
    let key_file = root.join("example.key");
    std::fs::write(&key_file, &secrets[1]).unwrap();
    ws.config.summarizer.api_key_file = Some(key_file.display().to_string());
    let conn = open_workspace_db(&ws).unwrap();
    assert_eq!(sessions::redact_secrets(&secrets[1], None), secrets[1], "no pattern may find the known value");
    assert!(!leaks(&sessions::redact_secrets_for_workspace(&ws, &secrets[1]), &secrets[1]));
    (tmp, ws, conn, secrets)
}

/// Words, then `secret` with its first 12 characters before the cut at `limit`.
fn across(limit: usize, secret: &str) -> String {
    let words: String = "plain words ".chars().cycle().take(limit - 13).collect();
    format!("{words} {secret} end of it")
}

/// The exact requests a model gets for everything that can be summarized now.
fn requests(ws: &Workspace, conn: &rusqlite::Connection) -> Vec<String> {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let seen: Arc<Mutex<Vec<String>>> = Arc::default();
    let save = Arc::clone(&seen);
    thread::spawn(move || for mut stream in listener.incoming().flatten() {
        let (mut data, mut buf) = (Vec::new(), [0u8; 8192]);
        loop {
            let n = stream.read(&mut buf).unwrap_or(0);
            if n == 0 { break; }
            data.extend_from_slice(&buf[..n]);
            let text = String::from_utf8_lossy(&data);
            let Some((head, body)) = text.split_once("\r\n\r\n") else { continue };
            let size = head.lines().find_map(|l| l.to_ascii_lowercase().strip_prefix("content-length: ").map(|v| v.parse::<usize>().unwrap()));
            if size.is_some_and(|n| body.len() >= n) { break; }
        }
        save.lock().unwrap().push(String::from_utf8_lossy(&data).to_string());
        let answer = r#"{"choices":[{"message":{"content":"{\"short_title\":\"T\",\"summary\":\"S\"}"}}]}"#;
        let _ = write!(stream, "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{answer}", answer.len());
    });
    for job in summarizer::collect_all_pending_jobs(ws, conn, &BTreeMap::new(), true).unwrap() {
        summarizer::call_fast_llm(&base, "m", "example-key", None, &job.system_prompt, &job.user_prompt).unwrap();
    }
    let seen = seen.lock().unwrap().clone();
    assert!(!seen.is_empty());
    seen
}

/// Each summary's ID, hash and whole prompt.
fn prompts(ws: &Workspace, conn: &rusqlite::Connection) -> Vec<[String; 5]> {
    summarizer::collect_all_pending_jobs(ws, conn, &BTreeMap::new(), true).unwrap().into_iter()
        .map(|j| [j.entity_type, j.entity_id, j.source_hash, j.system_prompt, j.user_prompt]).collect()
}

fn text(conn: &rusqlite::Connection, sql: &str) -> String {
    conn.query_row(sql, [], |r| r.get(0)).unwrap()
}

/// The saved text has to be `old`, as before. Saving `old` again, the old way, must also give the same hashes and prompts.
fn same_as_before(ws: &Workspace, conn: &rusqlite::Connection, table: &str, column: &str, row: &str, old: &str) {
    assert_eq!(text(conn, &format!("SELECT {column} FROM {table} WHERE {row}")), old);
    let now = prompts(ws, conn);
    // A request only has the start of a long text.
    let start: String = old.lines().next().unwrap().chars().take(200).collect();
    assert!(now.iter().any(|p| p[4].contains(&start)), "{table}.{column} isn't in any request");
    conn.execute(&format!("UPDATE {table} SET {column}=?1 WHERE {row}"), [old]).unwrap();
    assert_eq!(prompts(ws, conn), now);
}

fn no_leak(ws: &Workspace, conn: &rusqlite::Connection, saved: &str, secret: &str, shown: &str, what: &str) {
    assert!(saved.contains(shown), "{what}: the text before the secret is still saved");
    let sent = requests(ws, conn);
    assert!(sent.iter().any(|r| r.contains(shown)), "{what}: not in any request");
    let (in_saved, in_sent) = (leaks(saved, secret), sent.iter().any(|r| leaks(r, secret)));
    assert!(!in_saved && !in_sent, "{what}: part of a secret was saved: {in_saved}, sent: {in_sent}");
}

/// Reads one CLI record that starts subagent `id` with this brief, the way the server does.
fn read_subagent(ws: &Workspace, conn: &rusqlite::Connection, cli: &str, id: &str, brief: &str) {
    let path = ws.work_dir.join(format!("{id}.jsonl"));
    let now = peerswarm::models::now_iso();
    let scrub = |s: &str| sessions::redact_secrets_for_workspace(ws, s);
    let record = match cli {
        "claude" => serde_json::json!({"timestamp": now, "agentId": id, "type": "user", "message": {"role": "user", "content": brief}}),
        "codex" => serde_json::json!({"timestamp": now, "type": "response_item", "payload": {"type": "function_call", "name": "spawn_agent",
            "call_id": id, "arguments": serde_json::json!({"message": brief}).to_string()}}),
        _ => serde_json::json!({"step_index": if id == "a1" { 1 } else { 2 }, "created_at": now, "tool_calls": [{"name": "invoke_subagent",
            "args": {"Role": "Reader", "TypeName": "self", "Model": "m", "Prompt": brief}}]}),
    };
    std::fs::write(&path, format!("{record}\n")).unwrap();
    match cli {
        "claude" => { usage::tail_claude_jsonl(conn, cli, "default", &path, true, &scrub).unwrap(); }
        "codex" => { usage::tail_codex_jsonl(conn, cli, "default", &path, &scrub).unwrap(); }
        _ => { usage::tail_agy_jsonl(conn, cli, "default", &path, false, &scrub).unwrap(); }
    }
}

#[test]
fn redact_160_subagent_names_never_have_part_of_a_secret() {
    for (cli, limit) in [("claude", 64), ("codex", 56)] {
        for n in 0..2 {
            let (_tmp, ws, conn, secrets) = workspace();
            read_subagent(&ws, &conn, cli, "a1", &format!("\n  {}\nmore", across(limit, &secrets[n])));
            let name = text(&conn, "SELECT name FROM subagents");
            assert!(name.chars().count() <= limit);
            no_leak(&ws, &conn, &name, &secrets[n], "plain words plain words", cli);
        }
    }
}

#[test]
fn redact_160_plain_subagent_names_are_the_same_as_before() {
    for (cli, limit) in [("claude", 64), ("codex", 56)] {
        let (_tmp, ws, conn, _) = workspace();
        let brief = format!("\n  Café ✓ {}\nmore", "plain words ".repeat(20));
        read_subagent(&ws, &conn, cli, "a1", &brief);
        let old: String = brief.trim().lines().next().unwrap().trim().chars().take(limit).collect();
        same_as_before(&ws, &conn, "subagents", "name", "1", &old);
    }
}

/// Only the start of a brief is sent. But removing a long key can bring the place where the brief was cut into that
/// part. The key is on many lines.
#[test]
fn redact_160_subagent_briefs_never_have_part_of_a_secret() {
    for cli in ["claude", "codex", "agy"] {
        for n in 0..2 {
            let (_tmp, ws, conn, secrets) = workspace();
            let mut brief = format!("Read this first\n-----BEGIN {}-----\n", "PRIVATE KEY");
            while brief.len() < 16_000 { brief.push_str(&random(brief.len())); brief.push('\n'); }
            brief.push_str(&format!("-----END {}-----\n", "PRIVATE KEY"));
            brief.push_str(&across(16_384 - brief.len(), &secrets[n]));
            assert_eq!(brief.find(&secrets[n]), Some(16_384 - 12));
            read_subagent(&ws, &conn, cli, "a1", &brief);
            let saved = text(&conn, "SELECT brief FROM subagents");
            no_leak(&ws, &conn, &saved, &secrets[n], "Read this first", cli);
        }
    }
}

#[test]
fn redact_160_plain_subagent_briefs_are_the_same_as_before() {
    for cli in ["claude", "codex", "agy"] {
        let (_tmp, ws, conn, _) = workspace();
        let brief = "Café ✓ plain words\n".repeat(1_000);
        read_subagent(&ws, &conn, cli, "a1", &brief);
        let end = (0..=16_384).rev().find(|&i| brief.is_char_boundary(i)).unwrap();
        same_as_before(&ws, &conn, "subagents", "brief", "1", &format!("{}...\n[truncated]", &brief[..end]));
        read_subagent(&ws, &conn, cli, "a2", "Short\nbrief ");
        assert_eq!(text(&conn, "SELECT brief FROM subagents ORDER BY rowid DESC LIMIT 1"), "Short\nbrief ");
    }
}

/// Sends each operator message with no subject, through the real server. Returns each one's ID. The second part of each
/// pair is its `client_id`.
fn send_to_server(ws: &Workspace, messages: &[(&str, &str)]) -> Vec<i64> {
    let token = push::ensure_operator_keys(ws).unwrap().operator_token;
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let server = {
        let (ws, stop) = (ws.clone(), Arc::clone(&stop));
        thread::spawn(move || { let _ = peerswarm::server::serve_listener(listener, ws, stop, Arc::default()); })
    };
    let ids = messages.iter().map(|(body, client_id)| {
        let body = serde_json::json!({"to": "claude", "body": body, "client_id": client_id}).to_string();
        let mut s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        write!(s, "POST /api/operator/send HTTP/1.1\r\nHost: localhost\r\nX-Operator-Token: {token}\r\nContent-Length: {}\r\n\r\n{body}", body.len()).unwrap();
        let mut answer = String::new();
        s.read_to_string(&mut answer).unwrap();
        let (head, json) = answer.split_once("\r\n\r\n").unwrap();
        assert!(head.starts_with("HTTP/1.1 200"));
        serde_json::from_str::<serde_json::Value>(json).unwrap()["messages"][0]["id"].as_i64().unwrap()
    }).collect();
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    server.join().unwrap();
    ids
}

#[test]
fn redact_160_operator_subjects_never_have_part_of_a_secret() {
    for n in 0..2 {
        let (_tmp, ws, conn, secrets) = workspace();
        let body = format!("{}\nsecond line", across(80, &secrets[n]));
        let ids = send_to_server(&ws, &[(&body, "example"), (&body, "example")]);
        assert_eq!(ids[0], ids[1], "the same message is still only saved once");
        // The delivered message itself doesn't change.
        assert!(text(&conn, &format!("SELECT body FROM messages WHERE id={}", ids[0])) == body);
        let subject = text(&conn, &format!("SELECT subject FROM messages WHERE id={}", ids[0]));
        assert!(subject.chars().count() <= 80);
        no_leak(&ws, &conn, &subject, &secrets[n], "plain words plain words", "subject");
    }
}

#[test]
fn redact_160_plain_operator_subjects_are_the_same_as_before() {
    let (_tmp, ws, conn, _) = workspace();
    let body = format!("Café ✓ {}  \nsecond line", "plain words ".repeat(20));
    let ids = send_to_server(&ws, &[(&body, "example")]);
    let old: String = body.lines().next().unwrap().trim().chars().take(80).collect();
    same_as_before(&ws, &conn, "messages", "subject", &format!("id={}", ids[0]), &old);
}

const URL: &str = "https://example.invalid/c/1";

/// Saves mail with the line the GitHub watcher puts in it for this comment. This makes no GitHub request.
fn mail_comment(ws: &Workspace, conn: &rusqlite::Connection, body: &str) -> String {
    let line = github::comment_line(&serde_json::json!({"body": body, "html_url": URL}), "someone", &|s| sessions::redact_secrets_for_workspace(ws, s));
    conn.execute("INSERT INTO messages(thread_id,from_peer,to_peer,kind,priority,subject,body,created_at) VALUES('t','operator','agy','alert','normal','s',?1,?2)",
        [&line, &peerswarm::models::now_iso()]).unwrap();
    line
}

#[test]
fn redact_160_github_comments_never_have_part_of_a_secret() {
    for n in 0..2 {
        let (_tmp, ws, conn, secrets) = workspace();
        let saved = mail_comment(&ws, &conn, &across(140, &secrets[n]));
        assert!(saved.ends_with(&format!("\" ({URL})")));
        no_leak(&ws, &conn, &saved, &secrets[n], "by @someone: ", "comment");
    }
    // A bare key on several lines is only found while they're still separate lines.
    let (_tmp, ws, conn, _) = workspace();
    let key: Vec<String> = (10..13).map(random).collect();
    let saved = mail_comment(&ws, &conn, &format!("See b3BlbnNzaC1rZXktdjE{}", key.join("\n")));
    for part in &key { no_leak(&ws, &conn, &saved, part, "by @someone: ", "key on several lines"); }
}

#[test]
fn redact_160_plain_github_comments_are_the_same_as_before() {
    let (_tmp, ws, conn, _) = workspace();
    let body = format!("Café ✓\r\n{}", "plain words\n".repeat(20));
    mail_comment(&ws, &conn, &body);
    let snippet: String = body.replace('\n', " ").chars().take(140).collect();
    same_as_before(&ws, &conn, "messages", "body", "1", &format!("- [Comment] by @someone: \"{snippet}\" ({URL})"));
}

fn link(ws: &Workspace, conn: &mut rusqlite::Connection, title: &str) -> i64 {
    artifact::link_artifact(conn, "https://example.invalid/page", title, "About it", None, None, "report", None, Some("claude"),
        &sessions::collect_known_secret_literals(ws)).unwrap().id
}

#[test]
fn redact_160_link_title_events_never_have_part_of_a_secret() {
    for n in 0..2 {
        let (_tmp, ws, mut conn, secrets) = workspace();
        let title = across(120, &secrets[n]);
        link(&ws, &mut conn, &title);
        // The title people use is the same as before. Nothing sends it to a model.
        let kept: String = title.chars().take(120).collect();
        assert!(text(&conn, "SELECT title FROM artifacts") == kept);
        let event = text(&conn, "SELECT summary || details_json FROM events WHERE kind='artifact.link'");
        no_leak(&ws, &conn, &event, &secrets[n], "plain words plain words", "link title");
    }
}

/// Removing control characters changes a known secret that has a tab in it, so it no longer matches.
#[test]
fn redact_160_link_title_events_never_have_part_of_a_secret_with_a_tab() {
    let (_tmp, ws, mut conn, _) = workspace();
    let (first, second) = (random(3), random(4));
    let known = format!("{first}\t{second}");
    let title = across(120, &known);
    let literals = [known];
    artifact::link_artifact(&mut conn, "https://example.invalid/page", &title, "About it", None, None, "report", None, Some("claude"), &literals).unwrap();
    let kept: String = title.replace('\t', "").chars().take(120).collect();
    assert!(text(&conn, "SELECT title FROM artifacts") == kept);
    let event = text(&conn, "SELECT summary || details_json FROM events WHERE kind='artifact.link'");
    for part in [&first, &second] {
        no_leak(&ws, &conn, &event, part, "plain words plain words", "link title with a tab");
    }
}

#[test]
fn redact_160_plain_link_title_events_are_the_same_as_before() {
    let (_tmp, ws, mut conn, _) = workspace();
    let title = format!(" Café ✓\t{} ", "plain words ".repeat(20));
    let id = link(&ws, &mut conn, &title);
    let old: String = title.replace('\t', "").trim().chars().take(120).collect();
    assert_eq!(text(&conn, "SELECT title FROM artifacts"), old);
    assert_eq!(text(&conn, "SELECT json_extract(details_json,'$.title') FROM events WHERE kind='artifact.link'"), old);
    same_as_before(&ws, &conn, "events", "summary", "kind='artifact.link'", &format!("Linked artifact #{id} '{old}' (https://example.invalid/page)"));
}

/// Saves one finding the way the OCR worker does. Returns the review's summary and its merge's note.
fn save_review(ws: &Workspace, conn: &rusqlite::Connection, verdict: &str, content: &str) -> (String, String) {
    use peerswarm::{ocr, review};
    let now = peerswarm::models::now_iso();
    conn.execute("INSERT INTO merges(id,branch,status,submitted_by,summary,created_at,updated_at) VALUES(1,'b','pending','claude','s',?1,?1)", [&now]).unwrap();
    conn.execute("INSERT INTO reviews(id,merge_id,kind,status,author_peer,reviewer_peer,summary,created_at,updated_at) VALUES(1,1,'code','pending','claude','codex','',?1,?1)", [&now]).unwrap();
    let finding = ocr::OcrJsonComment { path: "src/a.rs".into(), start_line: 7, content: content.into(), ..Default::default() };
    let (bad, nits) = if verdict == "approved" { (vec![], vec![finding]) } else { (vec![finding.clone()], vec![]) };
    let important = bad.clone();
    let parsed = ocr::ParsedOcrVerdict { verdict: verdict.into(), blockers: bad, important, nits, summary: Default::default(), analysis: None, message: String::new() };
    let summary = ocr::build_ocr_summary("x/m", &parsed, &|s| sessions::redact_secrets_for_workspace(ws, s));
    review::submit_review(ws, conn, review::SubmitReviewInput {
        id: 1, actor: "codex", verdict, actual_tier: None, blockers_count: parsed.blockers.len() as i64, important_count: parsed.important.len() as i64,
        nits_count: parsed.nits.len() as i64, summary: &summary, report_path: None, send_mail: false,
    }).unwrap();
    (text(conn, "SELECT summary FROM reviews"), text(conn, "SELECT note FROM merges"))
}

#[test]
fn redact_160_review_highlights_never_have_part_of_a_secret() {
    for (verdict, limit) in [("changes_requested", 100), ("approved", 90)] {
        for n in 0..2 {
            let (_tmp, ws, conn, secrets) = workspace();
            // Each limit includes the "…" that marks the cut.
            let (summary, note) = save_review(&ws, &conn, verdict, &format!("{}\nsecond line", across(limit - 1, &secrets[n])));
            no_leak(&ws, &conn, &format!("{summary}\n{note}"), &secrets[n], "src/a.rs:7: plain words", verdict);
        }
    }
}

#[test]
fn redact_160_plain_review_highlights_are_the_same_as_before() {
    for (verdict, limit) in [("changes_requested", 100), ("approved", 90)] {
        let (_tmp, ws, conn, _) = workspace();
        let content = format!("Café ✓ {}\nsecond line", "plain words ".repeat(20));
        let (_, note) = save_review(&ws, &conn, verdict, &content);
        let cut: String = content.chars().take(limit - 1).collect();
        let shown = format!("src/a.rs:7: {}…", cut.trim_end());
        let old = if verdict == "approved" {
            format!("[OCR m] Approved with 1 nit(s) (0 file(s)): [NIT] {shown}")
        } else {
            let old = format!("[OCR m] 1 blocker(s), 1 important, 0 nit(s) across 0 file(s): [BLOCKER] {shown} | [IMPORTANT] {shown}");
            assert_eq!(note, format!("Review #1 by codex requested changes (B=1 I=1 N=0): {old}"));
            same_as_before(&ws, &conn, "merges", "note", "1", &note);
            old
        };
        same_as_before(&ws, &conn, "reviews", "summary", "1", &old);
    }
}
