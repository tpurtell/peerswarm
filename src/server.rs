use crate::accounts;
use crate::artifact;
use crate::config::Workspace;
use crate::db;
use crate::github;
use crate::jobs;
use crate::mail;
use crate::merge;
use crate::models::{now_iso, GpuSnapshotRecord, PaneSnapshotRecord};
use crate::operator;
use crate::pm;
use crate::push;
use crate::resource;
use crate::review;
use crate::summarizer;
use crate::tmux;
use crate::usage;
use anyhow::{Context, Result};
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use rusqlite::{params, Connection};
use serde::Serialize;
use std::collections::hash_map::DefaultHasher;
use std::collections::BTreeMap;
use std::hash::{Hash, Hasher};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

const DASHBOARD_HTML: &str = include_str!("dashboard.html");
const SW_JS: &str = include_str!("sw.js");
const ICON_180_PNG: &[u8] = include_bytes!("../assets/icon-180.png");
const ICON_192_PNG: &[u8] = include_bytes!("../assets/icon-192.png");
const ICON_512_PNG: &[u8] = include_bytes!("../assets/icon-512.png");

#[derive(Debug, Clone)]
pub struct ServeOptions {
    pub bind: String,
    pub port: u16,
    pub enable_usage_probe: bool,
    pub enable_auto_failover: bool,
    pub enable_watchdog: bool,
    pub enable_gh_watch: bool,
}

#[derive(Debug, Clone, Serialize)]
struct TokenBucket {
    bucket: String,
    peer_id: String,
    total_tokens: i64,
    subagent_tokens: i64,
}

#[derive(Debug, Clone, Serialize)]
struct MilestoneWithCounts {
    #[serde(flatten)]
    milestone: crate::models::Milestone,
    open_count: i64,
    in_progress_count: i64,
    review_count: i64,
    blocked_count: i64,
    done_count: i64,
}

#[derive(Debug, Clone, Serialize)]
struct ReplayEvent {
    ts: String,
    category: String,
    actor: String,
    target: Option<String>,
    kind: String,
    label: String,
    value: Option<f64>,
    meta: Option<serde_json::Value>,
}

/// Start the persistent background collector + read-only LAN HTTP/SSE dashboard server.
pub fn run_server(ws: Workspace, opts: ServeOptions) -> Result<()> {
    // Ensure DB & tables exist up front
    {
        let _conn = db::open_workspace_db(&ws)?;
    }

    let addr = format!("{}:{}", opts.bind, opts.port);
    let listener = TcpListener::bind(&addr)
        .with_context(|| format!("failed binding peerswarm dashboard on http://{addr}"))?;
    let local_addr = listener.local_addr()?;

    let stop = Arc::new(AtomicBool::new(false));
    let version = Arc::new(AtomicU64::new(1));

    // Spawn background collector thread
    let collector_ws = ws.clone();
    let collector_stop = Arc::clone(&stop);
    let collector_ver = Arc::clone(&version);
    let collector_opts = opts.clone();
    let _collector = thread::spawn(move || {
        collector_loop(collector_ws, collector_opts, collector_stop, collector_ver);
    });

    // Spawn non-blocking fast-LLM summarizer thread (DeepSeek / OpenAI-compatible) if configured
    summarizer::spawn_summarizer_thread(ws.clone(), Arc::clone(&stop), Arc::clone(&version));

    let host = hostname_string();
    let start_msg = format!(
        "PeerSwarm Mission Control (read-only) listening on http://{local_addr} (LAN: http://{host}:{}) | project={} master={} usage_probe={} auto_failover={} watchdog={} gh_watch={} ext_gpu_db={}",
        local_addr.port(),
        ws.config.project.name,
        ws.config.project.master,
        opts.enable_usage_probe,
        opts.enable_auto_failover,
        opts.enable_watchdog,
        opts.enable_gh_watch && !ws.config.github.watch_repos.is_empty(),
        ws.config.telemetry.external_gpu_db.as_deref().unwrap_or("nvidia-smi")
    );
    eprintln!("{start_msg}");
    db::append_swarm_log(&ws, "INFO", "serve", &start_msg);

    serve_listener(listener, ws, stop, version)
}

/// Reusable listener loop (also callable from integration tests on an ephemeral port).
pub fn serve_listener(
    listener: TcpListener,
    ws: Workspace,
    stop: Arc<AtomicBool>,
    version: Arc<AtomicU64>,
) -> Result<()> {
    listener.set_nonblocking(true)?;
    let ws = Arc::new(ws);

    while !stop.load(Ordering::Relaxed) {
        match listener.accept() {
            Ok((stream, _peer_addr)) => {
                let _ = stream.set_nonblocking(false);
                let ws_c = Arc::clone(&ws);
                let stop_c = Arc::clone(&stop);
                let ver_c = Arc::clone(&version);
                thread::spawn(move || {
                    let _ = handle_connection(stream, ws_c, stop_c, ver_c);
                });
            }
            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(50));
            }
            Err(e) => {
                eprintln!("peerswarm serve: accept error: {e}");
                thread::sleep(Duration::from_millis(200));
            }
        }
    }
    Ok(())
}

/// Run one full collector pass (panes, status-bar usage, JSONL tokens/subagents, durable jobs,
/// optional GPU & `/usage`, auto-failover, and watchdog auto-recovery).
pub fn collect_once(
    ws: &Workspace,
    conn: &mut Connection,
    sample_gpus: bool,
    probe_usage: bool,
    run_failover: bool,
    run_watchdog: bool,
) {
    // 1. Reap dead resource leases, refresh local durable jobs, and automatically reconcile any
    //    orphaned fenced remote jobs within a strict 5s tick budget.
    let _ = resource::reap_dead_tickets(conn);
    let _ = jobs::refresh_running_jobs(ws, conn, false);
    let _ = jobs::reconcile_fenced_remote_jobs(ws, conn, Duration::from_secs(5));

    // 2. Watchdog auto-recovery for unexpectedly exited peers (skips intentionally stopped peers)
    if run_watchdog {
        match tmux::check_and_recover_crashed_peers(ws, conn) {
            Ok(restarted) => {
                for p in restarted {
                    db::append_swarm_log(
                        ws,
                        "WARN",
                        "watchdog",
                        &format!("Auto-restarted unexpectedly exited peer '{p}'"),
                    );
                }
            }
            Err(err) => {
                db::append_swarm_log(ws, "ERROR", "watchdog", &format!("recovery check failed: {err}"));
            }
        }
    }

    // 3. Probe peer health + capture live ANSI panes + passive status-bar scrape
    for (peer_id, peer_cfg) in &ws.config.peers {
        let Ok(health) = tmux::probe_peer_health(ws, conn, peer_id) else {
            continue;
        };
        if health.pane_alive {
            if let Ok((ansi, plain, w, h)) = tmux::capture_pane_ansi(&health.tmux_target, 140) {
                let hash = hash_str(&ansi);
                let _ = conn.execute(
                    "INSERT INTO pane_snapshots (peer_id, ansi_content, plain_content, width, height, content_hash, updated_at)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                     ON CONFLICT(peer_id) DO UPDATE SET
                       ansi_content = excluded.ansi_content,
                       plain_content = excluded.plain_content,
                       width = excluded.width,
                       height = excluded.height,
                       content_hash = excluded.content_hash,
                       updated_at = excluded.updated_at",
                    params![peer_id, ansi, plain, w, h, hash, now_iso()],
                );
                if let Some(bar) = usage::parse_status_bar_usage(&peer_cfg.cli, &plain, Utc::now()) {
                    if let Ok(acc_id) = accounts::active_account_id(conn, peer_id) {
                        let _ = usage::record_usage_snapshot(conn, peer_id, &acc_id, &bar);
                    }
                }
                if peer_cfg.cli == "agy" {
                    let _ = usage::sync_agy_pane_subagents(conn, peer_id, &plain);
                }
            }
        }
        // Catch-up nudge: if a peer was busy or in a subagent view when mail arrived, and has
        // since returned to idle with unread mail and no active `peerswarm wait`, wake it cleanly.
        if ws.config.health.auto_nudge_on_mail
            && health.pane_alive
            && health.status == "idle"
            && !health.waiter_alive
            && health.breaker_state != "open"
            && health.unacked_count > 0
            && health.oldest_unacked_age_secs.unwrap_or(0) >= 15
        {
            if let Ok(outcome) = tmux::maybe_nudge_peer(ws, conn, peer_id, None, false) {
                if outcome.nudged {
                    db::append_swarm_log(
                        ws,
                        "INFO",
                        "nudge",
                        &format!(
                            "Auto-nudged idle peer '{}' ({} unread message(s))",
                            peer_id, health.unacked_count
                        ),
                    );
                }
            }
        }
    }

    // 4. Incremental JSONL token + subagent tailing (<5ms) + Codex JSONL rate limits
    let _ = usage::sync_token_usage(ws, conn);

    // 5. Fleet GPU sampling (external gpu-powerd-webui DB if configured, else local nvidia-smi) + idle alert
    if sample_gpus {
        let _ = usage::sample_gpus(ws, conn);
        let _ = usage::evaluate_gpu_idle_alert(ws, conn);
    }

    // 6. Idle-gated `/usage` probe
    if probe_usage {
        for peer_id in ws.config.peers.keys() {
            match usage::probe_peer_usage(ws, conn, peer_id, false) {
                Ok(Some(snap)) => {
                    db::append_swarm_log(
                        ws,
                        "INFO",
                        "usage-probe",
                        &format!(
                            "Probed {peer_id}: weekly={} 5h={} source={}",
                            usage::fmt_opt_pct(snap.weekly_remaining_pct),
                            usage::fmt_opt_pct(snap.five_hour_remaining_pct),
                            snap.source
                        ),
                    );
                }
                Ok(None) => {}
                Err(err) => {
                    db::append_swarm_log(ws, "WARN", "usage-probe", &format!("Probe failed for {peer_id}: {err}"));
                }
            }
        }
    }

    // 7. Automatic bidirectional multi-account failover
    if run_failover {
        match accounts::evaluate_auto_failover(ws, conn) {
            Ok(events) => {
                for ev in events {
                    db::append_swarm_log(
                        ws,
                        "WARN",
                        "failover",
                        &format!(
                            "Switched {} account {} -> {} ({})",
                            ev.peer_id, ev.from_account, ev.to_account, ev.reason
                        ),
                    );
                }
            }
            Err(err) => {
                db::append_swarm_log(ws, "ERROR", "failover", &format!("auto-failover failed: {err}"));
            }
        }
    }
}

fn collector_loop(
    ws: Workspace,
    opts: ServeOptions,
    stop: Arc<AtomicBool>,
    version: Arc<AtomicU64>,
) {
    let poll_every = Duration::from_secs(ws.config.dashboard.poll_interval_secs.max(1));
    let gpu_every = Duration::from_secs(ws.config.dashboard.gpu_poll_interval_secs.max(5));
    let usage_every = Duration::from_secs(ws.config.dashboard.usage_probe_interval_secs.max(60));
    let gh_watch_every = Duration::from_secs(ws.config.github.watch_interval_secs.max(60));

    let mut last_gpu = Instant::now() - gpu_every;
    let mut last_usage = Instant::now() - usage_every + Duration::from_secs(20);
    let mut last_gh_watch = Instant::now() - gh_watch_every;
    let mut last_mirrored_event_id: i64 = db::open_workspace_db(&ws)
        .ok()
        .and_then(|c| {
            c.query_row("SELECT COALESCE(MAX(id), 0) FROM events", [], |r| r.get(0))
                .ok()
        })
        .unwrap_or(0);
    let mut first_pass = true;

    while !stop.load(Ordering::Relaxed) {
        let do_gpu = first_pass || last_gpu.elapsed() >= gpu_every;
        let do_usage = opts.enable_usage_probe && last_usage.elapsed() >= usage_every;
        let do_gh_watch = opts.enable_gh_watch
            && !ws.config.github.watch_repos.is_empty()
            && (first_pass || last_gh_watch.elapsed() >= gh_watch_every);

        if let Ok(mut conn) = db::open_workspace_db(&ws) {
            collect_once(
                &ws,
                &mut conn,
                do_gpu,
                do_usage,
                opts.enable_auto_failover,
                opts.enable_watchdog,
            );
            if do_gh_watch {
                if let Err(err) = github::poll_watched_repos(&ws, &conn) {
                    db::append_swarm_log(&ws, "WARN", "gh-watch", &format!("poll failed: {err}"));
                }
                last_gh_watch = Instant::now();
            }
            // Mirror newly recorded SQLite events into swarm.log for unified log tailing
            if let Ok(mut stmt) = conn.prepare(
                "SELECT id, kind, actor, summary FROM events WHERE id > ?1 ORDER BY id ASC LIMIT 100",
            ) {
                if let Ok(rows) = stmt.query_map(params![last_mirrored_event_id], |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, String>(3)?,
                    ))
                }) {
                    for r in rows.flatten() {
                        last_mirrored_event_id = r.0;
                        db::append_swarm_log(&ws, "EVENT", &r.1, &format!("[{}] {}", r.2, r.3));
                    }
                }
            }
            if do_gpu {
                last_gpu = Instant::now();
            }
            if do_usage {
                last_usage = Instant::now();
            }
            first_pass = false;
            version.fetch_add(1, Ordering::Relaxed);
        }

        let sleep_until = Instant::now() + poll_every;
        while Instant::now() < sleep_until && !stop.load(Ordering::Relaxed) {
            thread::sleep(Duration::from_millis(250));
        }
    }
}

fn handle_connection(
    mut stream: TcpStream,
    ws: Arc<Workspace>,
    stop: Arc<AtomicBool>,
    version: Arc<AtomicU64>,
) -> Result<()> {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
    let mut reader = BufReader::new(stream.try_clone()?);
    let mut req_line = String::new();
    if reader.read_line(&mut req_line)? == 0 {
        return Ok(());
    }
    // Parse request headers (Content-Length, X-Operator-Token, User-Agent)
    let mut content_length: usize = 0;
    let mut operator_token_hdr = String::new();
    let mut user_agent_hdr = String::new();
    let mut hdr = String::new();
    loop {
        hdr.clear();
        let n = reader.read_line(&mut hdr)?;
        if n == 0 || hdr == "\r\n" || hdr == "\n" {
            break;
        }
        if let Some((k, v)) = hdr.split_once(':') {
            let kl = k.trim().to_ascii_lowercase();
            let vt = v.trim();
            match kl.as_str() {
                "content-length" => {
                    content_length = vt.parse::<usize>().unwrap_or(0);
                }
                "x-operator-token" => {
                    operator_token_hdr = vt.to_string();
                }
                "user-agent" => {
                    user_agent_hdr = vt.to_string();
                }
                _ => {}
            }
        }
    }

    let parts: Vec<&str> = req_line.split_whitespace().collect();
    if parts.len() < 2 {
        return write_response(&mut stream, 400, "Bad Request", "text/plain", b"Bad Request");
    }
    let method = parts[0];
    let raw_target = parts[1];

    let (path, query) = raw_target
        .split_once('?')
        .map(|(p, q)| (p, Some(q)))
        .unwrap_or((raw_target, None));

    // Scoped POST endpoints for authenticated Operator Inbox replies & Web Push subscriptions.
    // All other endpoints remain strictly read-only (405 Method Not Allowed on POST/PUT/DELETE).
    if method == "POST" {
        let is_operator_post = matches!(
            path,
            "/api/operator/reply"
                | "/api/operator/dismiss"
                | "/api/operator/send"
                | "/api/push/subscribe"
                | "/api/push/unsubscribe"
                | "/api/push/test"
        );
        if !is_operator_post {
            return write_response(
                &mut stream,
                405,
                "Method Not Allowed",
                "application/json",
                br#"{"error":"read-only dashboard: only GET/HEAD allowed on this endpoint"}"#,
            );
        }
        if content_length > 64 * 1024 {
            return write_json_error(&mut stream, 413, "request body too large (max 64 KiB)");
        }
        let mut body_buf = vec![0u8; content_length];
        if content_length > 0 {
            reader.read_exact(&mut body_buf)?;
        }
        let Ok(keys) = push::ensure_operator_keys(&ws) else {
            return write_json_error(&mut stream, 500, "failed loading operator keys");
        };
        if operator_token_hdr.is_empty() || operator_token_hdr != keys.operator_token {
            return write_json_error(
                &mut stream,
                401,
                "invalid or missing X-Operator-Token (run `peerswarm ask token` on host)",
            );
        }
        return handle_operator_post(
            &mut stream,
            &ws,
            &version,
            path,
            &body_buf,
            &user_agent_hdr,
        );
    }

    if method != "GET" && method != "HEAD" {
        return write_response(
            &mut stream,
            405,
            "Method Not Allowed",
            "application/json",
            br#"{"error":"read-only dashboard: only GET/HEAD allowed"}"#,
        );
    }

    match path {
        "/" | "/index.html" => {
            write_response(
                &mut stream,
                200,
                "OK",
                "text/html; charset=utf-8",
                DASHBOARD_HTML.as_bytes(),
            )
        }
        "/manifest.webmanifest" => {
            let manifest = serde_json::json!({
                "name": format!("PeerSwarm · {}", ws.config.project.name),
                "short_name": "PeerSwarm",
                "description": "Multi-vendor AI swarm Mission Control & Operator Inbox",
                "start_url": "/",
                "scope": "/",
                "display": "standalone",
                "background_color": "#070b16",
                "theme_color": "#070b16",
                "icons": [
                    { "src": "/icon-192.png", "sizes": "192x192", "type": "image/png", "purpose": "any maskable" },
                    { "src": "/icon-512.png", "sizes": "512x512", "type": "image/png", "purpose": "any maskable" }
                ]
            })
            .to_string();
            write_response(
                &mut stream,
                200,
                "OK",
                "application/manifest+json; charset=utf-8",
                manifest.as_bytes(),
            )
        }
        "/sw.js" => write_response(
            &mut stream,
            200,
            "OK",
            "application/javascript; charset=utf-8",
            SW_JS.as_bytes(),
        ),
        "/icon-180.png" => write_response(&mut stream, 200, "OK", "image/png", ICON_180_PNG),
        "/icon-192.png" => write_response(&mut stream, 200, "OK", "image/png", ICON_192_PNG),
        "/icon-512.png" => write_response(&mut stream, 200, "OK", "image/png", ICON_512_PNG),
        "/api/operator/asks" => match build_operator_asks_json(&ws) {
            Ok(body) => write_response(&mut stream, 200, "OK", "application/json", body.as_bytes()),
            Err(e) => write_json_error(&mut stream, 500, &e.to_string()),
        },
        "/api/snapshot" => match build_snapshot_json(&ws) {
            Ok(body) => write_response(&mut stream, 200, "OK", "application/json", body.as_bytes()),
            Err(e) => write_json_error(&mut stream, 500, &e.to_string()),
        },
        "/api/panes" => match build_panes_json(&ws) {
            Ok(body) => write_response(&mut stream, 200, "OK", "application/json", body.as_bytes()),
            Err(e) => write_json_error(&mut stream, 500, &e.to_string()),
        },
        "/api/budget" => match build_budget_json(&ws) {
            Ok(body) => write_response(&mut stream, 200, "OK", "application/json", body.as_bytes()),
            Err(e) => write_json_error(&mut stream, 500, &e.to_string()),
        },
        "/api/replay" => {
            let hours = parse_query_param(query, "hours")
                .and_then(|v| v.parse::<f64>().ok())
                .unwrap_or(6.0)
                .clamp(0.25, 168.0);
            match build_replay_json(&ws, hours) {
                Ok(body) => {
                    write_response(&mut stream, 200, "OK", "application/json", body.as_bytes())
                }
                Err(e) => write_json_error(&mut stream, 500, &e.to_string()),
            }
        }
        "/api/artifact" => {
            let Some(rel) = parse_query_param(query, "path") else {
                return write_json_error(&mut stream, 400, "missing ?path= parameter");
            };
            serve_artifact(&mut stream, &ws, &rel)
        }
        "/api/job-log" => {
            let Some(id_s) = parse_query_param(query, "id") else {
                return write_json_error(&mut stream, 400, "missing ?id= parameter");
            };
            let lines = parse_query_param(query, "lines")
                .and_then(|v| v.parse::<usize>().ok())
                .unwrap_or(200)
                .clamp(10, 2000);
            serve_job_log(&mut stream, &ws, &id_s, lines)
        }
        "/api/stream" => handle_sse_stream(&mut stream, &ws, &stop, &version),
        _ => write_response(&mut stream, 404, "Not Found", "text/plain", b"Not Found"),
    }
}

fn handle_sse_stream(
    stream: &mut TcpStream,
    ws: &Workspace,
    stop: &Arc<AtomicBool>,
    version: &Arc<AtomicU64>,
) -> Result<()> {
    let _ = stream.set_write_timeout(Some(Duration::from_secs(10)));
    let headers = concat!(
        "HTTP/1.1 200 OK\r\n",
        "Content-Type: text/event-stream\r\n",
        "Cache-Control: no-cache\r\n",
        "Connection: keep-alive\r\n",
        "Access-Control-Allow-Origin: *\r\n\r\n"
    );
    stream.write_all(headers.as_bytes())?;
    stream.flush()?;

    let mut last_ver = 0u64;
    let mut last_pane_hash = String::new();
    let mut ticks = 0u64;

    while !stop.load(Ordering::Relaxed) {
        let cur_ver = version.load(Ordering::Relaxed);
        if cur_ver != last_ver || ticks == 0 {
            last_ver = cur_ver;
            if let Ok(snap) = build_snapshot_json(ws) {
                let frame = format!("event: snapshot\ndata: {snap}\n\n");
                if stream.write_all(frame.as_bytes()).is_err() || stream.flush().is_err() {
                    break;
                }
            }
            if let Ok(panes) = build_panes_json(ws) {
                let h = hash_str(&panes);
                if h != last_pane_hash {
                    last_pane_hash = h;
                    let frame = format!("event: panes\ndata: {panes}\n\n");
                    if stream.write_all(frame.as_bytes()).is_err() || stream.flush().is_err() {
                        break;
                    }
                }
            }
        } else if ticks % 5 == 0 {
            if stream.write_all(b": keepalive\n\n").is_err() || stream.flush().is_err() {
                break;
            }
        }
        ticks += 1;
        thread::sleep(Duration::from_millis(1200));
    }
    Ok(())
}

fn serve_artifact(stream: &mut TcpStream, ws: &Workspace, rel_raw: &str) -> Result<()> {
    let rel = url_decode(rel_raw);
    if rel.contains("..") || rel.starts_with('/') {
        return write_json_error(stream, 403, "path outside artifacts directory forbidden");
    }
    let candidate = if rel.starts_with("data/") {
        ws.work_dir.join(&rel)
    } else {
        ws.data_dir.join(&rel)
    };
    let Ok(base) = ws.data_dir.canonicalize() else {
        return write_json_error(stream, 404, "artifacts directory not initialized");
    };
    let Ok(resolved) = candidate.canonicalize() else {
        return write_json_error(stream, 404, "artifact not found");
    };
    if !resolved.starts_with(&base) || !resolved.is_file() {
        return write_json_error(stream, 403, "path outside artifacts directory forbidden");
    }
    let bytes = std::fs::read(&resolved)?;
    let max_bytes = 512 * 1024;
    let truncated = bytes.len() > max_bytes;
    let preview = String::from_utf8_lossy(&bytes[..bytes.len().min(max_bytes)]).to_string();
    let payload = serde_json::json!({
        "rel_path": rel,
        "size_bytes": bytes.len(),
        "truncated": truncated,
        "content": preview,
    })
    .to_string();
    write_response(stream, 200, "OK", "application/json", payload.as_bytes())
}

fn serve_job_log(stream: &mut TcpStream, ws: &Workspace, id_s: &str, lines: usize) -> Result<()> {
    let conn = db::open_workspace_db(ws)?;
    let job = match jobs::resolve_job(&conn, id_s) {
        Ok(j) => j,
        Err(e) => return write_json_error(stream, 404, &e.to_string()),
    };
    let content = jobs::read_job_logs(ws, &conn, &job.id.to_string(), lines)
        .unwrap_or_else(|e| format!("(failed reading log: {e})"));
    let payload = serde_json::json!({
        "id": job.id,
        "name": job.name,
        "unit_name": job.unit_name,
        "host": job.host,
        "status": job.status,
        "exit_code": job.exit_code,
        "log_path": job.log_path,
        "content": content,
    })
    .to_string();
    write_response(stream, 200, "OK", "application/json", payload.as_bytes())
}

pub fn build_snapshot_json(ws: &Workspace) -> Result<String> {
    let mut conn = db::open_workspace_db(ws)?;
    let peers = cached_peer_health(ws, &conn)?;
    let budget = usage::compute_budget_report(ws, &conn)?;
    let milestones = load_milestones_with_counts(&conn)?;
    let items = pm::list_items(
        &conn,
        &pm::ItemFilter {
            include_closed: true,
            ..Default::default()
        },
    )?;
    let deps = load_all_deps(&conn)?;
    let merges = merge::list_merges(&conn, Some("all"))?;
    let reviews = review::list_reviews(
        &conn,
        &review::ReviewFilter {
            include_closed: true,
            limit: 60,
            ..Default::default()
        },
    )?;
    let resources = resource::resource_status(ws, &mut conn)?;
    let recent_mail = mail::list_all_mail(&conn, None, None, 80)?;
    let artifacts = artifact::list_artifacts(&conn, None, 40)?;
    let events = db::recent_events(&conn, 100)?;
    let all_jobs = jobs::list_jobs_raw(&conn, true, None, None)?;
    let all_subagents = usage::list_subagents(&conn, None, 80)?;
    let token_series = load_token_series(&conn, 12)?;
    let gpu_series = load_gpu_series(&conn, 120)?;
    let host_telemetry = usage::read_external_host_telemetry(ws);

    let mut tier_map: BTreeMap<String, &crate::config::TierModels> = BTreeMap::new();
    for (id, p) in &ws.config.peers {
        tier_map.insert(id.clone(), &p.tiers);
    }

    let operator_asks = operator::list_asks(&conn, None, 40).unwrap_or_default();
    let open_operator_asks = operator_asks.iter().filter(|a| a.status == "open").count();
    let vapid_public_key = push::ensure_operator_keys(ws)
        .map(|k| k.vapid_public_key)
        .unwrap_or_default();
    let push_subscription_count = push::list_subscriptions(&conn).map(|v| v.len()).unwrap_or(0);
    let summaries = summarizer::load_summary_map(&conn).unwrap_or_default();

    let payload = serde_json::json!({
        "server_time": now_iso(),
        "hostname": hostname_string(),
        "project": ws.config.project.name,
        "master": ws.config.project.master,
        "integration_branch": ws.config.project.integration_branch,
        "github_repo": ws.config.github.repo,
        "peers": peers,
        "tiers": tier_map,
        "budget": budget,
        "milestones": milestones,
        "items": items,
        "item_deps": deps,
        "merges": merges,
        "reviews": reviews,
        "resources": resources,
        "jobs": all_jobs,
        "subagents": all_subagents,
        "mail": recent_mail,
        "artifacts": artifacts,
        "events": events,
        "token_series": token_series,
        "gpu_series": gpu_series,
        "host_telemetry": host_telemetry,
        "operator_asks": operator_asks,
        "open_operator_asks": open_operator_asks,
        "vapid_public_key": vapid_public_key,
        "push_subscription_count": push_subscription_count,
        "summaries": summaries,
    });
    Ok(serde_json::to_string(&payload)?)
}

fn build_operator_asks_json(ws: &Workspace) -> Result<String> {
    let conn = db::open_workspace_db(ws)?;
    let asks = operator::list_asks(&conn, None, 60)?;
    let open_count = asks.iter().filter(|a| a.status == "open").count();
    let keys = push::ensure_operator_keys(ws)?;
    let subs = push::list_subscriptions(&conn).unwrap_or_default();
    Ok(serde_json::to_string(&serde_json::json!({
        "open_count": open_count,
        "asks": asks,
        "vapid_public_key": keys.vapid_public_key,
        "push_subscription_count": subs.len(),
        "github_repo": ws.config.github.repo,
    }))?)
}

fn handle_operator_post(
    stream: &mut TcpStream,
    ws: &Workspace,
    version: &Arc<AtomicU64>,
    path: &str,
    body_buf: &[u8],
    user_agent: &str,
) -> Result<()> {
    let v: serde_json::Value = if body_buf.is_empty() {
        serde_json::json!({})
    } else {
        match serde_json::from_slice(body_buf) {
            Ok(val) => val,
            Err(e) => return write_json_error(stream, 400, &format!("invalid JSON body: {e}")),
        }
    };
    let conn = match db::open_workspace_db(ws) {
        Ok(c) => c,
        Err(e) => return write_json_error(stream, 500, &e.to_string()),
    };

    match path {
        "/api/operator/reply" => {
            let Some(id) = v.get("id").and_then(|x| x.as_i64()) else {
                return write_json_error(stream, 400, "missing integer field 'id'");
            };
            let Some(answer) = v.get("answer").and_then(|x| x.as_str()) else {
                return write_json_error(stream, 400, "missing string field 'answer'");
            };
            let by = v.get("by").and_then(|x| x.as_str()).unwrap_or("operator-web");
            match operator::reply_ask(ws, &conn, id, answer, by) {
                Ok(res) => {
                    version.fetch_add(1, Ordering::Relaxed);
                    let body = serde_json::to_string(&res)?;
                    write_response(stream, 200, "OK", "application/json", body.as_bytes())
                }
                Err(e) => write_json_error(stream, 400, &e.to_string()),
            }
        }
        "/api/operator/dismiss" => {
            let Some(id) = v.get("id").and_then(|x| x.as_i64()) else {
                return write_json_error(stream, 400, "missing integer field 'id'");
            };
            let reason = v.get("reason").and_then(|x| x.as_str());
            match operator::dismiss_ask(&conn, id, reason, "operator-web") {
                Ok(ask) => {
                    version.fetch_add(1, Ordering::Relaxed);
                    let body = serde_json::to_string(&ask)?;
                    write_response(stream, 200, "OK", "application/json", body.as_bytes())
                }
                Err(e) => write_json_error(stream, 400, &e.to_string()),
            }
        }
        "/api/operator/send" => {
            let to = v
                .get("to")
                .and_then(|x| x.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("master");
            let subject = v
                .get("subject")
                .and_then(|x| x.as_str())
                .map(str::trim)
                .unwrap_or("");
            let body_txt = v
                .get("body")
                .and_then(|x| x.as_str())
                .map(str::trim)
                .unwrap_or("");
            if subject.is_empty() && body_txt.is_empty() {
                return write_json_error(stream, 400, "subject or body is required");
            }
            let effective_subject = if subject.is_empty() {
                let first = body_txt.lines().next().unwrap_or("Operator message").trim();
                first.chars().take(80).collect::<String>()
            } else {
                subject.to_string()
            };
            let kind = v.get("kind").and_then(|x| x.as_str()).unwrap_or("request");
            let priority = v.get("priority").and_then(|x| x.as_str()).unwrap_or("high");
            let item_id = v.get("item_id").and_then(|x| x.as_i64());
            match mail::send_mail(
                ws,
                &conn,
                mail::SendMailInput {
                    from_peer: "operator",
                    to_target: to,
                    kind,
                    priority,
                    subject: &effective_subject,
                    body: body_txt,
                    item_id,
                    tier_hint: None,
                    thread_id: None,
                    artifact_path: None,
                    allow_nudge: true,
                },
            ) {
                Ok(res) => {
                    version.fetch_add(1, Ordering::Relaxed);
                    let body = serde_json::to_string(&res)?;
                    write_response(stream, 200, "OK", "application/json", body.as_bytes())
                }
                Err(e) => write_json_error(stream, 400, &e.to_string()),
            }
        }
        "/api/push/subscribe" => {
            let Some(endpoint) = v.get("endpoint").and_then(|x| x.as_str()) else {
                return write_json_error(stream, 400, "missing 'endpoint'");
            };
            let keys_obj = v.get("keys").unwrap_or(&v);
            let Some(p256dh) = keys_obj.get("p256dh").and_then(|x| x.as_str()) else {
                return write_json_error(stream, 400, "missing 'keys.p256dh'");
            };
            let Some(auth) = keys_obj.get("auth").and_then(|x| x.as_str()) else {
                return write_json_error(stream, 400, "missing 'keys.auth'");
            };
            match push::save_subscription(&conn, endpoint, p256dh, auth, user_agent) {
                Ok(sub) => {
                    version.fetch_add(1, Ordering::Relaxed);
                    let body = serde_json::to_string(&sub)?;
                    write_response(stream, 200, "OK", "application/json", body.as_bytes())
                }
                Err(e) => write_json_error(stream, 400, &e.to_string()),
            }
        }
        "/api/push/unsubscribe" => {
            let Some(endpoint) = v.get("endpoint").and_then(|x| x.as_str()) else {
                return write_json_error(stream, 400, "missing 'endpoint'");
            };
            let removed = push::remove_subscription(&conn, endpoint).unwrap_or(0);
            version.fetch_add(1, Ordering::Relaxed);
            let body = serde_json::json!({"removed": removed}).to_string();
            write_response(stream, 200, "OK", "application/json", body.as_bytes())
        }
        "/api/push/test" => {
            let msg = v
                .get("message")
                .and_then(|x| x.as_str())
                .unwrap_or("PeerSwarm push test from Mission Control!");
            match push::send_push_to_all(
                ws,
                &conn,
                "PeerSwarm Test Push",
                msg,
                "/?inbox=1",
                "peerswarm-test",
                None,
            ) {
                Ok(rep) => {
                    let body = serde_json::to_string(&rep)?;
                    write_response(stream, 200, "OK", "application/json", body.as_bytes())
                }
                Err(e) => write_json_error(stream, 500, &e.to_string()),
            }
        }
        _ => write_json_error(stream, 404, "unknown operator endpoint"),
    }
}

pub fn build_panes_json(ws: &Workspace) -> Result<String> {
    let conn = db::open_workspace_db(ws)?;
    let mut stmt = conn.prepare(
        "SELECT peer_id, ansi_content, plain_content, width, height, content_hash, updated_at
         FROM pane_snapshots ORDER BY peer_id",
    )?;
    let rows = stmt.query_map([], |r| {
        Ok(PaneSnapshotRecord {
            peer_id: r.get(0)?,
            ansi_content: r.get(1)?,
            plain_content: r.get(2)?,
            width: r.get(3)?,
            height: r.get(4)?,
            content_hash: r.get(5)?,
            updated_at: r.get(6)?,
        })
    })?;
    let mut panes = BTreeMap::new();
    for r in rows {
        let p = r?;
        panes.insert(p.peer_id.clone(), p);
    }
    Ok(serde_json::to_string(&serde_json::json!({
        "server_time": now_iso(),
        "panes": panes,
    }))?)
}

pub fn build_budget_json(ws: &Workspace) -> Result<String> {
    let conn = db::open_workspace_db(ws)?;
    let report = usage::compute_budget_report(ws, &conn)?;
    Ok(serde_json::to_string(&report)?)
}

pub fn build_replay_json(ws: &Workspace, hours: f64) -> Result<String> {
    let conn = db::open_workspace_db(ws)?;
    let now = Utc::now();
    let start_dt = now - ChronoDuration::seconds((hours * 3600.0) as i64);
    let start_iso = start_dt.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let end_iso = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

    let mut frames: Vec<ReplayEvent> = Vec::new();

    // 1. Messages (animated flying packets!)
    {
        let mut stmt = conn.prepare(
            "SELECT id, from_peer, to_peer, kind, priority, subject, item_id, tier_hint, created_at
             FROM messages WHERE created_at >= ?1 ORDER BY id ASC LIMIT 600",
        )?;
        let rows = stmt.query_map(params![start_iso], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, String>(5)?,
                r.get::<_, Option<i64>>(6)?,
                r.get::<_, Option<String>>(7)?,
                r.get::<_, String>(8)?,
            ))
        })?;
        for r in rows {
            let (id, from, to, kind, prio, subj, item_id, tier, ts) = r?;
            frames.push(ReplayEvent {
                ts,
                category: "mail".to_string(),
                actor: from,
                target: Some(to),
                kind,
                label: subj,
                value: None,
                meta: Some(serde_json::json!({
                    "id": id,
                    "priority": prio,
                    "item_id": item_id,
                    "tier": tier,
                })),
            });
        }
    }

    // 2. Events (merges, item transitions, account switches, breaker, probes)
    {
        let mut stmt = conn.prepare(
            "SELECT id, kind, actor, summary, details_json, created_at
             FROM events WHERE created_at >= ?1 ORDER BY id ASC LIMIT 800",
        )?;
        let rows = stmt.query_map(params![start_iso], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, Option<String>>(4)?,
                r.get::<_, String>(5)?,
            ))
        })?;
        for r in rows {
            let (_id, kind, actor, summary, details, ts) = r?;
            if kind == "mail.send" {
                continue; // already covered with rich sender/recipient from messages table
            }
            let parsed_meta = details
                .as_deref()
                .and_then(|s| serde_json::from_str::<serde_json::Value>(s).ok());
            frames.push(ReplayEvent {
                ts,
                category: "event".to_string(),
                actor,
                target: None,
                kind,
                label: summary,
                value: None,
                meta: parsed_meta,
            });
        }
    }

    // 3. Token deltas (aggregated into ~1-minute buckets per peer for smooth replay density)
    {
        let mut stmt = conn.prepare(
            "SELECT substr(created_at, 1, 16) || ':00Z' AS bucket, peer_id, account_id,
                    SUM(input_tokens + cache_read_tokens + cache_write_tokens + output_tokens) AS toks,
                    SUM(CASE WHEN is_subagent = 1 THEN input_tokens + cache_read_tokens + cache_write_tokens + output_tokens ELSE 0 END) AS sub_toks
             FROM token_deltas
             WHERE created_at >= ?1
             GROUP BY bucket, peer_id, account_id
             ORDER BY bucket ASC LIMIT 800",
        )?;
        let rows = stmt.query_map(params![start_iso], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, i64>(3)?,
                r.get::<_, i64>(4)?,
            ))
        })?;
        for r in rows {
            let (ts, peer, acc, toks, sub_toks) = r?;
            frames.push(ReplayEvent {
                ts,
                category: "token".to_string(),
                actor: peer,
                target: None,
                kind: if sub_toks > 0 { "subagent_burn" } else { "burn" }.to_string(),
                label: format!("{} tokens ({})", usage::fmt_tokens(toks), acc),
                value: Some(toks as f64),
                meta: Some(serde_json::json!({
                    "account_id": acc,
                    "total_tokens": toks,
                    "subagent_tokens": sub_toks,
                })),
            });
        }
    }

    // 4. GPU snapshots (downsampled to <= 400 points)
    {
        let mut stmt = conn.prepare(
            "SELECT gpu_index, name, util_pct, mem_used_mb, mem_total_mb, temp_c, power_w, created_at
             FROM gpu_snapshots WHERE created_at >= ?1 ORDER BY id ASC LIMIT 600",
        )?;
        let rows = stmt.query_map(params![start_iso], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, f64>(2)?,
                r.get::<_, i64>(3)?,
                r.get::<_, i64>(4)?,
                r.get::<_, f64>(5)?,
                r.get::<_, f64>(6)?,
                r.get::<_, String>(7)?,
            ))
        })?;
        for r in rows {
            let (idx, name, util, used, total, temp, power, ts) = r?;
            frames.push(ReplayEvent {
                ts,
                category: "gpu".to_string(),
                actor: format!("gpu{idx}"),
                target: None,
                kind: "gpu.sample".to_string(),
                label: format!("GPU {idx}: {util:.0}%"),
                value: Some(util),
                meta: Some(serde_json::json!({
                    "gpu_index": idx,
                    "name": name,
                    "util_pct": util,
                    "mem_used_mb": used,
                    "mem_total_mb": total,
                    "temp_c": temp,
                    "power_w": power,
                })),
            });
        }
    }

    // 5. Usage snapshots
    {
        let mut stmt = conn.prepare(
            "SELECT peer_id, account_id, weekly_remaining_pct, five_hour_remaining_pct, source, created_at
             FROM usage_snapshots WHERE created_at >= ?1 ORDER BY id ASC LIMIT 400",
        )?;
        let rows = stmt.query_map(params![start_iso], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, Option<f64>>(2)?,
                r.get::<_, Option<f64>>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, String>(5)?,
            ))
        })?;
        for r in rows {
            let (peer, acc, weekly, fiveh, src, ts) = r?;
            frames.push(ReplayEvent {
                ts,
                category: "usage".to_string(),
                actor: peer,
                target: None,
                kind: src,
                label: format!("{} weekly={}", acc, usage::fmt_opt_pct(weekly)),
                value: weekly,
                meta: Some(serde_json::json!({
                    "account_id": acc,
                    "weekly_remaining_pct": weekly,
                    "five_hour_remaining_pct": fiveh,
                })),
            });
        }
    }

    // 6. Resource ticket grants/releases
    {
        let mut stmt = conn.prepare(
            "SELECT seq, resources_json, owner, state, created_at, granted_at, released_at
             FROM resource_tickets
             WHERE created_at >= ?1 OR granted_at >= ?1 OR released_at >= ?1
             ORDER BY seq ASC LIMIT 400",
        )?;
        let rows = stmt.query_map(params![start_iso], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, Option<String>>(5)?,
                r.get::<_, Option<String>>(6)?,
            ))
        })?;
        for r in rows {
            let (seq, res_json, owner, _state, _created, granted, released) = r?;
            let resources: Vec<String> = serde_json::from_str(&res_json).unwrap_or_default();
            let res_label = resources.join(",");
            if let Some(gts) = granted {
                if gts >= start_iso {
                    frames.push(ReplayEvent {
                        ts: gts,
                        category: "resource".to_string(),
                        actor: owner.clone(),
                        target: Some(res_label.clone()),
                        kind: "grant".to_string(),
                        label: format!("acquired {res_label} (#{seq})"),
                        value: None,
                        meta: Some(serde_json::json!({"seq": seq, "resources": resources})),
                    });
                }
            }
            if let Some(rts) = released {
                if rts >= start_iso {
                    frames.push(ReplayEvent {
                        ts: rts,
                        category: "resource".to_string(),
                        actor: owner,
                        target: Some(res_label.clone()),
                        kind: "release".to_string(),
                        label: format!("released {res_label} (#{seq})"),
                        value: None,
                        meta: Some(serde_json::json!({"seq": seq, "resources": resources})),
                    });
                }
            }
        }
    }

    // 7. Subagent launches
    {
        let mut stmt = conn.prepare(
            "SELECT id, peer_id, name, role, model, total_tokens, started_at
             FROM subagents WHERE started_at >= ?1 ORDER BY started_at ASC LIMIT 300",
        )?;
        let rows = stmt.query_map(params![start_iso], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, i64>(5)?,
                r.get::<_, String>(6)?,
            ))
        })?;
        for r in rows {
            let (id, peer, name, role, model, toks, ts) = r?;
            frames.push(ReplayEvent {
                ts,
                category: "subagent".to_string(),
                actor: peer,
                target: None,
                kind: role.clone(),
                label: format!("spawned subagent '{name}' ({model})"),
                value: Some(toks as f64),
                meta: Some(serde_json::json!({"id": id, "name": name, "role": role, "model": model})),
            });
        }
    }

    frames.sort_by(|a, b| a.ts.cmp(&b.ts));

    Ok(serde_json::to_string(&serde_json::json!({
        "hours": hours,
        "start_ts": start_iso,
        "end_ts": end_iso,
        "count": frames.len(),
        "frames": frames,
    }))?)
}

fn cached_peer_health(ws: &Workspace, conn: &Connection) -> Result<Vec<tmux::PeerHealth>> {
    let mut out = Vec::new();
    for (id, cfg) in &ws.config.peers {
        let Ok(r) = tmux::get_peer_record(conn, id) else {
            continue;
        };
        let (unacked, oldest): (i64, Option<String>) = conn
            .query_row(
                "SELECT COUNT(*), MIN(created_at) FROM messages WHERE to_peer = ?1 AND acked_at IS NULL",
                params![id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap_or((0, None));
        let oldest_age = oldest
            .as_deref()
            .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
            .map(|dt| (Utc::now() - dt.with_timezone(&Utc)).num_seconds().max(0));
        let child_count = r
            .pane_pid
            .map(|pid| crate::proc_util::process_tree(pid).len().saturating_sub(1))
            .unwrap_or(0);
        out.push(tmux::PeerHealth {
            id: r.id,
            vendor: cfg.vendor.clone(),
            role: r.role,
            cli: cfg.cli.clone(),
            model: cfg.model.clone(),
            active_account_id: r.active_account_id,
            desired_state: r.desired_state,
            schedule_state: r.schedule_state,
            schedule_note: r.schedule_note,
            restart_count: r.restart_count,
            last_restart_at: r.last_restart_at,
            tmux_target: r.tmux_target.unwrap_or_else(|| ws.tmux_target_for(id)),
            pane_alive: r.status != "dead",
            pane_pid: r.pane_pid,
            child_count,
            waiter_alive: r.waiter_pid.is_some(),
            status: r.status,
            breaker_state: r.breaker_state,
            breaker_reason: r.breaker_reason,
            unacked_count: unacked,
            oldest_unacked_age_secs: oldest_age,
            last_heartbeat_at: r.last_heartbeat_at,
            last_nudge_at: r.last_nudge_at,
            nudge_count: r.nudge_count,
            active_item_id: r.active_item_id,
            diagnostic: r.note,
        });
    }
    Ok(out)
}

fn load_milestones_with_counts(conn: &Connection) -> Result<Vec<MilestoneWithCounts>> {
    let milestones = pm::list_milestones(conn, true)?;
    let mut out = Vec::new();
    for m in milestones {
        let mut counts = (0i64, 0i64, 0i64, 0i64, 0i64);
        let mut stmt = conn.prepare(
            "SELECT status, COUNT(*) FROM items WHERE milestone_id = ?1 GROUP BY status",
        )?;
        let rows = stmt.query_map(params![m.id], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))?;
        for r in rows {
            let (st, cnt) = r?;
            match st.as_str() {
                "open" => counts.0 += cnt,
                "in_progress" => counts.1 += cnt,
                "review" => counts.2 += cnt,
                "blocked" => counts.3 += cnt,
                "done" => counts.4 += cnt,
                _ => {}
            }
        }
        out.push(MilestoneWithCounts {
            milestone: m,
            open_count: counts.0,
            in_progress_count: counts.1,
            review_count: counts.2,
            blocked_count: counts.3,
            done_count: counts.4,
        });
    }
    Ok(out)
}

fn load_all_deps(conn: &Connection) -> Result<Vec<(i64, i64)>> {
    let mut stmt = conn.prepare("SELECT blocker_id, blocked_id FROM item_deps")?;
    let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?;
    let mut out = Vec::new();
    for r in rows {
        out.push(r?);
    }
    Ok(out)
}

fn load_token_series(conn: &Connection, hours: i64) -> Result<Vec<TokenBucket>> {
    let since = (Utc::now() - ChronoDuration::hours(hours))
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let mut stmt = conn.prepare(
        "SELECT substr(created_at, 1, 15) || '0:00Z' AS bucket, peer_id,
                SUM(input_tokens + cache_read_tokens + cache_write_tokens + output_tokens) AS total,
                SUM(CASE WHEN is_subagent = 1 THEN input_tokens + cache_read_tokens + cache_write_tokens + output_tokens ELSE 0 END) AS sub_toks
         FROM token_deltas
         WHERE created_at >= ?1
         GROUP BY bucket, peer_id
         ORDER BY bucket ASC",
    )?;
    let rows = stmt.query_map(params![since], |r| {
        Ok(TokenBucket {
            bucket: r.get(0)?,
            peer_id: r.get(1)?,
            total_tokens: r.get(2)?,
            subagent_tokens: r.get(3)?,
        })
    })?;
    let mut out = Vec::new();
    for r in rows {
        out.push(r?);
    }
    Ok(out)
}

fn load_gpu_series(conn: &Connection, limit: i64) -> Result<Vec<GpuSnapshotRecord>> {
    let mut stmt = conn.prepare(
        "SELECT id, host, gpu_index, name, util_pct, mem_used_mb, mem_total_mb, temp_c, power_w, created_at
         FROM gpu_snapshots ORDER BY id DESC LIMIT ?1",
    )?;
    let rows = stmt.query_map(params![limit], |r| {
        Ok(GpuSnapshotRecord {
            id: r.get(0)?,
            host: r.get(1)?,
            gpu_index: r.get(2)?,
            name: r.get(3)?,
            util_pct: r.get(4)?,
            mem_used_mb: r.get(5)?,
            mem_total_mb: r.get(6)?,
            temp_c: r.get(7)?,
            power_w: r.get(8)?,
            created_at: r.get(9)?,
        })
    })?;
    let mut out = Vec::new();
    for r in rows {
        out.push(r?);
    }
    out.reverse();
    Ok(out)
}

fn write_response(
    stream: &mut TcpStream,
    status: u16,
    reason: &str,
    content_type: &str,
    body: &[u8],
) -> Result<()> {
    let header = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nCache-Control: no-store\r\nAccess-Control-Allow-Origin: *\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(header.as_bytes())?;
    stream.write_all(body)?;
    stream.flush()?;
    Ok(())
}

fn write_json_error(stream: &mut TcpStream, status: u16, msg: &str) -> Result<()> {
    let body = serde_json::json!({ "error": msg }).to_string();
    let reason = match status {
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        413 => "Payload Too Large",
        _ => "Internal Server Error",
    };
    write_response(stream, status, reason, "application/json", body.as_bytes())
}

fn parse_query_param(query: Option<&str>, key: &str) -> Option<String> {
    let q = query?;
    for pair in q.split('&') {
        if let Some((k, v)) = pair.split_once('=') {
            if k == key {
                return Some(url_decode(v));
            }
        }
    }
    None
}

fn url_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(hex) = std::str::from_utf8(&bytes[i + 1..i + 3]) {
                if let Ok(v) = u8::from_str_radix(hex, 16) {
                    out.push(v);
                    i += 3;
                    continue;
                }
            }
        } else if bytes[i] == b'+' {
            out.push(b' ');
            i += 1;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).to_string()
}

fn hash_str(s: &str) -> String {
    let mut h = DefaultHasher::new();
    s.hash(&mut h);
    format!("{:016x}", h.finish())
}

fn hostname_string() -> String {
    std::fs::read_to_string("/etc/hostname")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "localhost".to_string())
}
