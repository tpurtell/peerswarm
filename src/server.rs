use crate::accounts;
use crate::artifact;
use crate::auth;
use crate::config::Workspace;
use crate::context;
use crate::host_detail;
use crate::db;
use crate::github;
use crate::jobs;
use crate::mail;
use crate::media;
use crate::merge;
use crate::models::{now_iso, GpuSnapshotRecord, PaneSnapshotRecord};
use crate::operator;
use crate::pane_feed;
use crate::pm;
use crate::prompt_alerts;
use crate::push;
use crate::questions;
use crate::resource;
use crate::review;
use crate::schedule;
use crate::server_watch;
use crate::session_rotation;
use crate::sessions;
use crate::situations;
use crate::snapshot_hub;
use crate::summarizer;
use crate::terminal;
use crate::tmux;
use crate::usage;
use anyhow::{Context, Result};
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use flate2::write::GzEncoder;
use flate2::Compression;
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde::Serialize;
use std::collections::hash_map::DefaultHasher;
use std::collections::{BTreeMap, BTreeSet};
use std::hash::{Hash, Hasher};
use std::io::{BufRead, BufReader, Read, Seek, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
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
    /// False with `--no-summarizer`.
    pub enable_background_models: bool,
}

#[derive(Debug, Clone, Serialize)]
struct TokenBucket {
    bucket: String,
    peer_id: String,
    total_tokens: i64,
    input_tokens: i64,
    output_tokens: i64,
    subagent_tokens: i64,
    total_usd: f64,
    input_usd: f64,
    output_usd: f64,
    subagent_usd: f64,
}

#[derive(Debug, Serialize)]
struct GpuSeriesBucket {
    host: String,
    gpu_index: i64,
    created_at: String,
    util_pct: f64,
    util_peak_pct: f64,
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

static SERVER_STOP_SIGNAL: AtomicI32 = AtomicI32::new(0);

extern "C" fn handle_server_stop_signal(sig: libc::c_int) {
    SERVER_STOP_SIGNAL.store(sig, Ordering::SeqCst);
}

struct ServerStopSignalGuard {
    old_term: Option<libc::sigaction>,
    old_int: Option<libc::sigaction>,
}

impl ServerStopSignalGuard {
    fn install() -> Self {
        SERVER_STOP_SIGNAL.store(0, Ordering::SeqCst);
        let install_one = |sig: libc::c_int| -> Option<libc::sigaction> {
            unsafe {
                let mut cur: libc::sigaction = std::mem::zeroed();
                if libc::sigaction(sig, std::ptr::null(), &mut cur) != 0 {
                    return None;
                }
                if cur.sa_sigaction == libc::SIG_IGN {
                    return None;
                }
                let mut sa: libc::sigaction = std::mem::zeroed();
                sa.sa_sigaction = handle_server_stop_signal as *const () as usize;
                libc::sigemptyset(&mut sa.sa_mask);
                sa.sa_flags = 0;
                let mut old: libc::sigaction = std::mem::zeroed();
                if libc::sigaction(sig, &sa, &mut old) == 0 {
                    Some(old)
                } else {
                    None
                }
            }
        };
        Self {
            old_term: install_one(libc::SIGTERM),
            old_int: install_one(libc::SIGINT),
        }
    }
}

impl Drop for ServerStopSignalGuard {
    fn drop(&mut self) {
        unsafe {
            if let Some(old) = self.old_term.take() {
                libc::sigaction(libc::SIGTERM, &old, std::ptr::null_mut());
            }
            if let Some(old) = self.old_int.take() {
                libc::sigaction(libc::SIGINT, &old, std::ptr::null_mut());
            }
        }
    }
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

    let _sig_guard = ServerStopSignalGuard::install();
    // Only the real server reuses budget reports and GPU lookups between requests (#528; see `serve_cache`).
    crate::serve_cache::enable();
    // Compress the built-in page once, in the background (brotli-11 takes about a second); gzip-9 serves meanwhile.
    thread::spawn(precompress_static_assets);
    let stop = Arc::new(AtomicBool::new(false));
    let version = Arc::new(AtomicU64::new(1));

    let sig_stop = Arc::clone(&stop);
    let sig_bridge = thread::spawn(move || {
        while !sig_stop.load(Ordering::Relaxed) {
            if SERVER_STOP_SIGNAL.load(Ordering::Relaxed) != 0 {
                sig_stop.store(true, Ordering::SeqCst);
                break;
            }
            thread::sleep(Duration::from_millis(50));
        }
    });

    // Spawn background collector thread
    let collector_ws = ws.clone();
    let collector_stop = Arc::clone(&stop);
    let collector_ver = Arc::clone(&version);
    let collector_opts = opts.clone();
    let _collector = thread::spawn(move || {
        collector_loop(collector_ws, collector_opts, collector_stop, collector_ver);
    });

    // GitHub Inbox v2 (#1696): read-only /notifications worker; when enabled, retires legacy github_intake & poll_watched_repos.
    if ws.config.github.inbox_v2_enabled {
        let inbox_ws = ws.clone();
        let inbox_stop = Arc::clone(&stop);
        let inbox_ver = Arc::clone(&version);
        let poll_enabled = opts.enable_gh_watch;
        thread::spawn(move || {
            crate::github_inbox::run_loop(&inbox_ws, &inbox_stop, &inbox_ver, poll_enabled)
        });
    } else if ws.config.github.intake_enabled {
        let intake_ws = ws.clone();
        let intake_stop = Arc::clone(&stop);
        let poll_enabled = opts.enable_gh_watch;
        thread::spawn(move || crate::github_intake::run_loop(&intake_ws, &intake_stop, poll_enabled));
    }

    // Google Colab overflow telemetry poller + swarm-owned (`ps-j*`) orphan watchdog.
    if ws.config.colab.enabled {
        let colab_ws = ws.clone();
        let colab_stop = Arc::clone(&stop);
        let colab_ver = Arc::clone(&version);
        thread::spawn(move || crate::colab::run_poller_loop(&colab_ws, &colab_stop, &colab_ver));
    }

    // #677: the host health probe, for `[[remote_hosts]]` with `health_probe = true`. SSH calls take seconds, so it has
    // its own thread instead of a step in the collector's pass.
    if ws.config.remote_hosts.iter().any(|h| h.health_probe) {
        let hh_ws = ws.clone();
        let hh_stop = Arc::clone(&stop);
        thread::spawn(move || crate::host_health::run_loop(&hh_ws, &hh_stop));
    }

    let ocr_worker = spawn_background_models(&ws, &opts, &stop, &version);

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

    let res = serve_listener(listener, ws, Arc::clone(&stop), version);
    stop.store(true, Ordering::SeqCst);
    if let Some(worker) = ocr_worker {
        worker.wait_for_shutdown(Duration::from_secs(5));
    }
    let _ = sig_bridge.join();
    res
}

/// Start the only threads that call a model by themselves. `--no-summarizer` starts neither. Quick questions don't use
/// them.
fn spawn_background_models(
    ws: &Workspace,
    opts: &ServeOptions,
    stop: &Arc<AtomicBool>,
    version: &Arc<AtomicU64>,
) -> Option<crate::ocr::OcrWorkerHandle> {
    if !opts.enable_background_models {
        return None;
    }
    // Spawn non-blocking fast-LLM summarizer thread (DeepSeek / OpenAI-compatible) if configured
    summarizer::spawn_summarizer_thread(ws.clone(), Arc::clone(stop), Arc::clone(version));

    // Spawn background OpenCodeReview worker thread if [ocr] has configured vendor/peer models
    crate::ocr::spawn_ocr_worker_thread(ws.clone(), Arc::clone(stop), Arc::clone(version))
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
        // Sleep in poll(2) until a connection arrives (or 100 ms pass, to notice `stop`), so a new request is
        // accepted at once instead of after up to 50 ms (#528, Q8).
        if !wait_readable(&listener, 100) {
            continue;
        }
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
            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
            Err(e) => {
                eprintln!("peerswarm serve: accept error: {e}");
                thread::sleep(Duration::from_millis(200));
            }
        }
    }
    Ok(())
}

/// Wait up to `timeout_ms` for the listener to have a connection to accept. True when it has, or when poll(2) failed
/// (the caller's `accept` then reports the real state).
fn wait_readable(listener: &TcpListener, timeout_ms: i32) -> bool {
    use std::os::fd::AsRawFd;
    let mut pfd = libc::pollfd { fd: listener.as_raw_fd(), events: libc::POLLIN, revents: 0 };
    // SAFETY: one valid pollfd for the duration of the call.
    let n = unsafe { libc::poll(&mut pfd, 1, timeout_ms) };
    if n < 0 {
        // EINTR (a signal): look at `stop` again. Anything else: let accept() surface it, without spinning.
        if std::io::Error::last_os_error().kind() != std::io::ErrorKind::Interrupted {
            thread::sleep(Duration::from_millis(50));
            return true;
        }
        return false;
    }
    n > 0
}

/// Does an `Accept-Encoding` value (lowercase) accept `coding` with a non-zero q?
fn accepts_coding(codings: &str, coding: &str) -> bool {
    codings.split(',').any(|part| {
        let mut it = part.split(';');
        let name = it.next().unwrap_or("").trim();
        let q_zero = it.any(|p| {
            let p = p.trim();
            p.strip_prefix("q=").is_some_and(|q| q.trim().parse::<f32>().is_ok_and(|q| q <= 0.0))
        });
        name == coding && !q_zero
    })
}

const NO_PROMPT: &str = "none";

fn server_prompt_key(peer_id: &str) -> String {
    format!("server_prompt.{peer_id}")
}

/// What the server's last readable check of this peer saw: `NO_PROMPT`, or the prompt's pane PID and reason hash
/// (never its text). Only the collector writes it. Unlike `db::get_meta`, a failed read is an error, not "no row".
fn last_server_prompt(conn: &Connection, peer_id: &str) -> Result<Option<String>> {
    Ok(conn
        .query_row("SELECT value FROM schema_meta WHERE key = ?1", params![server_prompt_key(peer_id)], |r| r.get(0))
        .optional()?)
}

/// Save what this check saw, and run `with` in the same transaction. Returns what `with` did if that's a change, and
/// nothing else saved one since `last` was read. So if two servers run by mistake, only one can alert for the same change.
fn save_server_prompt<T>(
    conn: &Connection,
    peer_id: &str,
    last: Option<&str>,
    now: &str,
    with: impl FnOnce(&Connection) -> Result<T>,
) -> Result<Option<T>> {
    if last == Some(now) {
        return Ok(None);
    }
    let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
    if last_server_prompt(&tx, peer_id)?.as_deref() != last {
        return Ok(None);
    }
    db::set_meta(&tx, &server_prompt_key(peer_id), now)?;
    let done = with(&tx)?;
    tx.commit()?;
    Ok(Some(done))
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
    let _ = collect_pass(
        ws,
        conn,
        sample_gpus,
        probe_usage,
        run_failover,
        run_watchdog,
        None,
    );
}

fn log_watch_held_change(
    ws: &Workspace,
    eval: &crate::watch::WatchEvalSummary,
    last_held: Option<&mut std::collections::BTreeMap<String, usize>>,
) {
    let Some(prev) = last_held else {
        return;
    };
    if eval.held_reasons == *prev {
        return;
    }
    if eval.held_reasons.is_empty() {
        db::append_swarm_log(ws, "INFO", "watch", "Watch holds cleared (0 held)");
    } else {
        let total: usize = eval.held_reasons.values().sum();
        let reasons: Vec<String> = eval
            .held_reasons
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect();
        let level = if eval.held_reasons.contains_key("breaker_open") {
            "WARN"
        } else {
            "INFO"
        };
        db::append_swarm_log(
            ws,
            level,
            "watch",
            &format!("Watch eval holding {total} watch(es): {}", reasons.join(", ")),
        );
    }
    *prev = eval.held_reasons.clone();
}

/// `collect_once`. Returns the names of the core steps that failed: the ones that prompt alerts need. Other steps are
/// optional, so one that fails doesn't count. One that hangs stops the whole pass.
fn collect_pass(
    ws: &Workspace,
    conn: &mut Connection,
    sample_gpus: bool,
    probe_usage: bool,
    run_failover: bool,
    run_watchdog: bool,
    last_watch_held: Option<&mut std::collections::BTreeMap<String, usize>>,
) -> Vec<&'static str> {
    let mut failed = Vec::new();
    // 1. Reap dead resource leases, refresh local durable jobs, and automatically reconcile
    //    orphaned fenced `remote_supervised` and ended `remote_direct` remote jobs within bounded
    //    tick budgets.
    let _ = resource::reap_dead_tickets(ws, conn);
    let _ = jobs::refresh_running_jobs(ws, conn, false);
    // #585: what a stopped server left half-written in a cleanup's records, from facts only.
    let _ = crate::host_gc::reconcile(ws, conn);
    let _ = jobs::reconcile_fenced_remote_jobs(ws, conn, Duration::from_secs(5));
    crate::ephemeral::schedule_sweep(ws);
    let _ = jobs::reconcile_remote_direct_jobs(
        ws,
        conn,
        Duration::from_secs(4),
        Duration::from_secs(30),
    );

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
    let mut codex_wakeup_healths: std::collections::HashMap<String, tmux::PeerHealth> =
        std::collections::HashMap::new();
    for (peer_id, peer_cfg) in &ws.config.peers {
        let last_prompt = last_server_prompt(conn, peer_id);
        if last_prompt.is_err() {
            failed.push("read the saved prompt");
        }
        let Ok((health, screen)) = tmux::probe_peer_health_and_screen(ws, conn, peer_id) else {
            failed.push("check a coordinator");
            let input = prompt_alerts::Input::cannot_read(Utc::now().timestamp());
            if let Ok(next) = prompt_alerts::save_same(conn, peer_id, None, &input) {
                prompt_alerts::act(ws, conn, peer_id, next);
            }
            continue;
        };

        // Alert operator via Web Push once per distinct interactive CLI approval/trust prompt. Compare with the
        // server's own last readable check, because any other check can change the `peers` row first (Item #159).
        // `prompt_alerts` combines that with DeepSeek's screen state, and adds reminders and Seen (Item #153).
        let now = Utc::now().timestamp();
        let saved = if let Some(screen) = &screen {
            let asking = health.status == "asking";
            let prompt = if asking {
                prompt_alerts::prompt_row(health.pane_pid, health.status_evidence_hash.as_deref())
            } else {
                NO_PROMPT.to_string()
            };
            let pid = health.pane_pid.unwrap_or(0);
            // The same verified read as the screen check, for the same process that this check just verified.
            let look = (asking || prompt_alerts::needs_read(conn, peer_id))
                .then(|| situations::look_now(ws, conn, peer_id))
                .flatten()
                .filter(|(pane, _)| pane.pid == pid);
            let seen = |changed| if asking { prompt_alerts::Check::Prompt { changed } } else { prompt_alerts::Check::NoPrompt { changed } };
            let mut input = prompt_alerts::Input {
                check: seen(true),
                process: Some(prompt_alerts::Process::of(pid)), // Always known here, so a new prompt always alerts
                macs: if asking { prompt_alerts::Macs::of(ws, &prompt, screen, pid, look.as_ref()) } else { None },
                dismissed: health.status_dismissed,
                ds: prompt_alerts::read_ds(ws, conn, peer_id, look.as_ref()),
                evidence: None,
                reminders_on: ws.config.alerts.reminders,
                now,
            };
            input.evidence = prompt_alerts::capture_evidence(ws, screen, look.as_ref(), &input);
            let same = prompt_alerts::Input { check: seen(false), ..input.clone() };
            let save_change = |tx: &Connection| prompt_alerts::save_change(tx, peer_id, &input);
            last_prompt
                .and_then(|last| save_server_prompt(conn, peer_id, last.as_deref(), &prompt, save_change))
                .and_then(|done| match done {
                    Some(next) => Ok(next),
                    None => prompt_alerts::save_same(conn, peer_id, Some((&server_prompt_key(peer_id), &prompt)), &same),
                })
        } else {
            prompt_alerts::save_same(conn, peer_id, None, &prompt_alerts::Input::cannot_read(now))
        };
        match saved {
            Ok(next) => prompt_alerts::act(ws, conn, peer_id, next),
            Err(_) => {
                failed.push("save the prompt check");
                db::append_swarm_log(
                    ws,
                    "WARN",
                    "peer-asking",
                    &format!("Could not save whether '{peer_id}' shows a prompt, so nothing was sent; the next check tries again"),
                );
            }
        }
        if health.pane_alive {
            if let Ok((ansi, plain, w, h, captured_at)) = tmux::capture_pane_ansi_for_workspace(ws, &health.tmux_target, 140) {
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
                if let Some(bar) = usage::parse_status_bar_usage(&peer_cfg.cli, &plain, captured_at) {
                    if let Ok(acc_id) = accounts::active_account_id(conn, peer_id) {
                        let _ = usage::record_usage_snapshot(conn, peer_id, &acc_id, &bar);
                    }
                }
                if peer_cfg.cli == "agy" {
                    let _ = usage::sync_agy_footer_credits(ws, conn, peer_id, &plain, captured_at);
                    let _ = usage::sync_agy_pane_subagents(conn, peer_id, &plain);
                }
                if peer_cfg.cli == "grok" {
                    let _ = usage::sync_grok_pane_subagents(conn, peer_id, &plain);
                }
                if peer_cfg.cli == "claude" {
                    let _ = usage::sync_claude_cached_usage(ws, conn, peer_id);
                }
            }
        }
        // Catch-up nudge: if a peer was busy, asking, or in a subagent view when waking mail arrived, and has
        // since returned to idle with waking unread mail and no active `peerswarm wait`, wake it cleanly.
        let mut mail_nudged_this_pass = false;
        if ws.config.health.auto_nudge_on_mail
            && health.pane_alive
            && !health.waiter_alive
            && !tmux::breaker_blocks_nudge(&health, &ws.config.health)
            && health.waking_unacked_count > 0
            && health.oldest_unacked_age_secs.unwrap_or(0) >= 15
            && tmux::idle_for_nudge(ws, &health)
        {
            if let Ok(outcome) = tmux::maybe_nudge_peer(ws, conn, peer_id, None, false) {
                if outcome.nudged {
                    mail_nudged_this_pass = true;
                    db::append_swarm_log(
                        ws,
                        "INFO",
                        "nudge",
                        &format!(
                            "Auto-nudged idle peer '{}' ({} unread, {} waking)",
                            peer_id, health.unacked_count, health.waking_unacked_count
                        ),
                    );
                }
            }
        }
        if peer_cfg.cli == "codex" && !mail_nudged_this_pass {
            codex_wakeup_healths.insert(peer_id.clone(), health);
        }
    }

    terminal::log_expired_controls(ws, conn);

    // 4. Incremental JSONL token + subagent tailing (<5ms) + Codex JSONL rate limits
    let _ = usage::sync_token_usage(ws, conn);
    // 4a. Event-driven wakeup for idle Codex coordinators whose subagents completed while idle
    //     (Codex CLI prints `• Completed` without starting a follow-up coordinator turn).
    for (peer_id, health) in &codex_wakeup_healths {
        let _ = schedule::evaluate_subagent_completion_wakeup(ws, conn, peer_id, health);
    }
    // 4b. Incremental bounded session-log indexing into separate `sessions.db` (zero peerswarm.db lock!)
    let _ = sessions::index_all_sessions(ws, Some(conn), Some(Duration::from_millis(400)));

    // 5. Fleet GPU sampling (external gpu-powerd-webui DB if configured, else local nvidia-smi) +
    //    zero-token GPU-idle, pacing-surplus, and hybrid board-audit PM pokes
    if sample_gpus {
        let _ = usage::sample_gpus(ws, conn);
        let _ = usage::evaluate_gpu_idle_alert(ws, conn);
        let _ = crate::telemetry_cadence::evaluate(ws, conn);
        if let Err(err) = crate::storage::evaluate(ws, conn) {
            db::append_swarm_log(ws, "WARN", "storage", &format!("Storage check failed: {err}"));
        }
        let _ = schedule::evaluate_pacing_poke(ws, conn);
        let _ = schedule::evaluate_drain_winddown_pokes(ws, conn);
        let _ = crate::audit::evaluate_board_audit_poke(ws, conn);
        if let Ok(eval) = crate::watch::evaluate_watches(ws, conn) {
            log_watch_held_change(ws, &eval, last_watch_held);
        }
        let _ = crate::review::evaluate_pending_review_reminders(ws, conn);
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
    if let Err(err) = accounts::reconcile_legacy_quota_flags(conn) {
        db::append_swarm_log(ws, "WARN", "quota-evidence", &format!("Legacy quota flag reconciliation failed: {err}"));
    }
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

    // 8. Hysteresis-guarded budget transition notices (§9.2)
    if let Ok(notices) = usage::evaluate_budget_notices(ws, conn) {
        for n in notices {
            db::append_swarm_log(
                ws,
                "INFO",
                "budget-notice",
                &format!("Emitted {} notice #{}: {}", n.transition, n.id, n.title),
            );
        }
    }
    failed
}

fn collector_loop(
    ws: Workspace,
    opts: ServeOptions,
    stop: Arc<AtomicBool>,
    version: Arc<AtomicU64>,
) {
    let poll_every = Duration::from_secs(ws.config.dashboard.poll_interval_secs.max(1));
    let gpu_every = Duration::from_secs(ws.config.dashboard.gpu_poll_interval_secs.max(5));
    let gh_watch_every = Duration::from_secs(ws.config.github.watch_interval_secs.max(60));
    let usage_startup_grace = Duration::from_secs(20);
    let usage_retry_backoff = Duration::from_secs(90);
    let standby_startup_grace = Duration::from_secs(60);
    let standby_check_every = Duration::from_secs(60);
    let or_usage_check_every = Duration::from_secs(300);
    let session_rotation_check_every = Duration::from_secs(300);
    let peer_main_sync_startup_grace = Duration::from_secs(20);
    let peer_main_sync_every = Duration::from_secs(300);
    let peer_main_sync_running = Arc::new(AtomicBool::new(false));

    let started_at = Instant::now();
    let mut last_gpu = Instant::now() - gpu_every;
    let mut last_gh_watch = Instant::now() - gh_watch_every;
    let mut last_standby_check = Instant::now() - standby_check_every;
    let mut last_or_usage_check = Instant::now() - or_usage_check_every;
    let mut last_session_rotation_check = Instant::now() - session_rotation_check_every;
    let mut last_peer_main_sync = Instant::now() - peer_main_sync_every;
    let mut usage_retry_after: std::collections::HashMap<String, Instant> = std::collections::HashMap::new();
    let mut usage_waiting_idle: std::collections::HashMap<String, bool> = std::collections::HashMap::new();
    let mut last_mirrored_event_id: i64 = db::open_workspace_db(&ws)
        .ok()
        .and_then(|c| {
            c.query_row("SELECT COALESCE(MAX(id), 0) FROM events", [], |r| r.get(0))
                .ok()
        })
        .unwrap_or(0);
    let mut first_pass = true;
    let mut last_failed = Vec::new();
    let mut last_watch_held: std::collections::BTreeMap<String, usize> =
        std::collections::BTreeMap::new();

    while !stop.load(Ordering::Relaxed) {
        let do_gpu = first_pass || last_gpu.elapsed() >= gpu_every;
        let do_gh_watch = opts.enable_gh_watch
            && !ws.config.github.inbox_v2_enabled
            && !ws.config.github.intake_enabled
            && !ws.config.github.watch_repos.is_empty()
            && (first_pass || last_gh_watch.elapsed() >= gh_watch_every);

        let mut failed = vec!["open the database"];
        if let Ok(mut conn) = db::open_workspace_db(&ws) {
            failed = collect_pass(
                &ws,
                &mut conn,
                do_gpu,
                false,
                opts.enable_auto_failover,
                opts.enable_watchdog,
                Some(&mut last_watch_held),
            );

            // State-transition / overdue usage watcher: instead of firing once on a dumb 30m
            // timer and bailing for another 30m when a peer is busy, watch each overdue peer on
            // every collector tick and probe immediately on the first idle/waiting empty prompt.
            if opts.enable_usage_probe && started_at.elapsed() >= usage_startup_grace {
                let now_utc = chrono::Utc::now();
                let now_inst = Instant::now();
                for peer_id in ws.config.peers.keys() {
                    if usage::take_usage_probe_retry_reset(&ws, peer_id) {
                        usage_retry_after.remove(peer_id);
                        usage_waiting_idle.remove(peer_id);
                    }
                    let has_pending = usage::has_pending_usage_refresh(&conn, peer_id);
                    if !has_pending && usage::is_auto_usage_probe_snoozed(&ws, peer_id) {
                        usage_waiting_idle.remove(peer_id);
                        if usage::clear_usage_probe_status(&ws, peer_id) {
                            version.fetch_add(1, Ordering::Relaxed);
                        }
                        continue;
                    }
                    if !usage::peer_usage_probe_due(&ws, &conn, peer_id, now_utc) {
                        usage_waiting_idle.remove(peer_id);
                        if usage::clear_usage_probe_status(&ws, peer_id) {
                            version.fetch_add(1, Ordering::Relaxed);
                        }
                        continue;
                    }
                    let probe_source = if has_pending { "manual" } else { "auto" };
                    if usage_retry_after
                        .get(peer_id)
                        .is_some_and(|until| now_inst < *until)
                    {
                        if usage::set_usage_probe_watching(
                            &ws,
                            peer_id,
                            probe_source,
                            Some("Waiting for idle prompt…"),
                        ) {
                            version.fetch_add(1, Ordering::Relaxed);
                        }
                        continue;
                    }

                    // For `agy` and `grok`, ALWAYS try non-interactive `<exe> usage --json` first
                    // (idle OR busy): zero keystrokes, zero `Escape`, zero risk of interrupting work.
                    let cli_kind = ws.config.peers.get(peer_id).map(|p| p.cli.as_str());
                    if matches!(cli_kind, Some("agy" | "grok")) {
                        let epoch = usage::begin_usage_probe(
                            &ws,
                            peer_id,
                            probe_source,
                            Some("Refreshing usage via CLI…"),
                        );
                        version.fetch_add(1, Ordering::Relaxed);
                        let cli_res = if cli_kind == Some("grok") {
                            usage::probe_grok_active_cli_usage(&ws, &conn, peer_id)
                        } else {
                            usage::probe_agy_active_cli_usage(&ws, &conn, peer_id)
                        };
                        if usage::is_usage_probe_cancelled(&ws, peer_id, epoch) {
                            usage::clear_usage_probe_status(&ws, peer_id);
                            usage_waiting_idle.remove(peer_id);
                            usage_retry_after.remove(peer_id);
                            version.fetch_add(1, Ordering::Relaxed);
                            continue;
                        }
                        match cli_res {
                            Ok(Some(snap)) => {
                                usage::clear_usage_probe_status(&ws, peer_id);
                                usage_waiting_idle.remove(peer_id);
                                usage_retry_after.remove(peer_id);
                                db::append_swarm_log(
                                    &ws,
                                    "INFO",
                                    "usage-probe",
                                    &format!(
                                        "Probed {peer_id} (usage --json): weekly={} 5h={} source={}",
                                        usage::fmt_opt_pct(snap.weekly_remaining_pct),
                                        usage::fmt_opt_pct(snap.five_hour_remaining_pct),
                                        snap.source
                                    ),
                                );
                                version.fetch_add(1, Ordering::Relaxed);
                                continue;
                            }
                            Ok(None) => {
                                usage::clear_usage_probe_status(&ws, peer_id);
                                if cli_kind == Some("grok") {
                                    // Grok has no interactive `/usage` slash command; retry later.
                                    usage_retry_after.insert(
                                        peer_id.to_string(),
                                        now_inst + Duration::from_secs(120),
                                    );
                                    continue;
                                }
                            }
                            Err(err) => {
                                usage::clear_usage_probe_status(&ws, peer_id);
                                db::append_swarm_log(
                                    &ws,
                                    "WARN",
                                    "usage-probe",
                                    &format!("CLI usage probe failed for {peer_id}: {err}"),
                                );
                                if cli_kind == Some("grok") {
                                    usage_retry_after.insert(
                                        peer_id.to_string(),
                                        now_inst + Duration::from_secs(120),
                                    );
                                    continue;
                                }
                            }
                        }
                    }

                    match usage::peer_ready_for_usage_probe(&ws, &conn, peer_id) {
                        Ok(true) => {
                            let epoch = usage::begin_usage_probe(
                                &ws,
                                peer_id,
                                probe_source,
                                Some("Reading /usage…"),
                            );
                            version.fetch_add(1, Ordering::Relaxed);
                            let waited = usage_waiting_idle.remove(peer_id).unwrap_or(false);
                            match usage::probe_peer_usage(&ws, &conn, peer_id, false) {
                                Ok(Some(snap)) => {
                                    let _ = usage::clear_pending_usage_refresh(&conn, peer_id);
                                    usage::clear_usage_probe_status(&ws, peer_id);
                                    usage_retry_after.remove(peer_id);
                                    let note = if waited { " (after idle transition)" } else { "" };
                                    db::append_swarm_log(
                                        &ws,
                                        "INFO",
                                        "usage-probe",
                                        &format!(
                                            "Probed {peer_id}{note}: weekly={} 5h={} source={}",
                                            usage::fmt_opt_pct(snap.weekly_remaining_pct),
                                            usage::fmt_opt_pct(snap.five_hour_remaining_pct),
                                            snap.source
                                        ),
                                    );
                                    version.fetch_add(1, Ordering::Relaxed);
                                }
                                Ok(None) => {
                                    if usage::is_usage_probe_cancelled(&ws, peer_id, epoch) {
                                        usage::clear_usage_probe_status(&ws, peer_id);
                                        usage_retry_after.remove(peer_id);
                                    } else {
                                        // Peer transitioned back to busy or screen changed mid-check;
                                        // keep watching with a short backoff rather than bailing.
                                        let backoff = if has_pending {
                                            Duration::from_secs(30)
                                        } else {
                                            usage_retry_backoff
                                        };
                                        usage_retry_after.insert(peer_id.clone(), Instant::now() + backoff);
                                        usage_waiting_idle.insert(peer_id.clone(), true);
                                        usage::set_usage_probe_watching(
                                            &ws,
                                            peer_id,
                                            probe_source,
                                            Some("Waiting for idle prompt…"),
                                        );
                                    }
                                    version.fetch_add(1, Ordering::Relaxed);
                                }
                                Err(err) => {
                                    if usage::is_usage_probe_cancelled(&ws, peer_id, epoch) {
                                        usage::clear_usage_probe_status(&ws, peer_id);
                                        usage_retry_after.remove(peer_id);
                                    } else {
                                        usage_retry_after.insert(peer_id.clone(), Instant::now() + usage_retry_backoff);
                                        usage_waiting_idle.insert(peer_id.clone(), true);
                                        usage::set_usage_probe_watching(
                                            &ws,
                                            peer_id,
                                            probe_source,
                                            Some("Waiting for idle prompt…"),
                                        );
                                        db::append_swarm_log(
                                            &ws,
                                            "WARN",
                                            "usage-probe",
                                            &format!("Probe failed for {peer_id}: {err}"),
                                        );
                                    }
                                    version.fetch_add(1, Ordering::Relaxed);
                                }
                            }
                        }
                        Ok(false) => {
                            // Peer is overdue/requested but currently busy/not at an empty prompt.
                            // Do NOT reset any interval timer: keep watching every tick until idle.
                            usage_waiting_idle.insert(peer_id.clone(), true);
                            if usage::set_usage_probe_watching(
                                &ws,
                                peer_id,
                                probe_source,
                                Some("Waiting for idle prompt…"),
                            ) {
                                version.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                        Err(err) => {
                            usage_retry_after.insert(peer_id.clone(), Instant::now() + usage_retry_backoff);
                            if usage::clear_usage_probe_status(&ws, peer_id) {
                                version.fetch_add(1, Ordering::Relaxed);
                            }
                            db::append_swarm_log(
                                &ws,
                                "WARN",
                                "usage-probe",
                                &format!("Readiness check failed for {peer_id}: {err}"),
                            );
                        }
                    }
                }
            }

            if opts.enable_usage_probe
                && started_at.elapsed() >= standby_startup_grace
                && last_standby_check.elapsed() >= standby_check_every
                && ws.config.budget.standby_probe_interval_secs > 0
            {
                last_standby_check = Instant::now();
                match usage::probe_due_standby_accounts(&ws, &conn, None, None, false) {
                    Ok(outcomes) => {
                        let any_changed = outcomes.iter().any(|o| {
                            o.probed || usage::is_standby_login_required_note(&o.note)
                        });
                        for o in outcomes {
                            let lvl = if o.probed { "INFO" } else { "WARN" };
                            let prime_suffix = if o.primed {
                                format!(
                                    " primed=true({})",
                                    o.prime_reason.as_deref().unwrap_or("reset")
                                )
                            } else {
                                String::new()
                            };
                            db::append_swarm_log(
                                &ws,
                                lvl,
                                "standby-probe",
                                &format!(
                                    "Standby {}[{}]: probed={} weekly={} 5h={} resets={} paid={}{} ({})",
                                    o.peer_id,
                                    o.account_id,
                                    o.probed,
                                    usage::fmt_opt_pct(o.weekly_remaining_pct),
                                    usage::fmt_opt_pct(o.five_hour_remaining_pct),
                                    o.weekly_resets_at.as_deref().unwrap_or("-"),
                                    o.paid_captured,
                                    prime_suffix,
                                    o.note
                                ),
                            );
                        }
                        if any_changed {
                            version.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    Err(err) => {
                        db::append_swarm_log(
                            &ws,
                            "WARN",
                            "standby-probe",
                            &format!("Standby probe sweep failed: {err}"),
                        );
                    }
                }
            }

            if last_or_usage_check.elapsed() >= or_usage_check_every {
                last_or_usage_check = Instant::now();
                let _ = usage::sync_ocr_openrouter_usage(&ws, &conn);
                if opts.enable_usage_probe {
                    let _ = usage::poll_openrouter_hourly_snapshot(&ws, &conn, false);
                }
            }

            // The rotations the operator asked for from those notices (#734).
            if session_rotation::tick(&ws, &conn, &mut |job| session_rotation::spawn(&ws, &version, job)) {
                version.fetch_add(1, Ordering::Relaxed);
            }

            if last_session_rotation_check.elapsed() >= session_rotation_check_every {
                last_session_rotation_check = Instant::now();
                if let Ok(notices) = usage::evaluate_session_rotation_notices(&ws, &conn) {
                    if !notices.is_empty() {
                        version.fetch_add(1, Ordering::Relaxed);
                    }
                    for n in notices {
                        db::append_swarm_log(
                            &ws,
                            "INFO",
                            "session-rotation",
                            &format!("Emitted {} notice #{}: {}", n.transition, n.id, n.title),
                        );
                    }
                }
            }

            // Keep clean, detached `peers/<id>/main` worktrees fast-forwarded to latest
            // `origin/<integration_branch>` on a background thread so coordinators never drift
            // onto stale `AGENTS.md` / `SKILL.md` rules without blocking the 3s collector loop.
            if started_at.elapsed() >= peer_main_sync_startup_grace
                && last_peer_main_sync.elapsed() >= peer_main_sync_every
                && !peer_main_sync_running.swap(true, Ordering::AcqRel)
            {
                last_peer_main_sync = Instant::now();
                let mut busy_peers: std::collections::HashSet<String> =
                    std::collections::HashSet::new();
                if let Ok(mut stmt) = conn.prepare(
                    "SELECT id FROM peers WHERE status NOT IN ('idle', 'waiting')",
                ) {
                    if let Ok(rows) = stmt.query_map([], |r| r.get::<_, String>(0)) {
                        for p in rows.flatten() {
                            busy_peers.insert(p);
                        }
                    }
                }
                let ws_sync = ws.clone();
                let flag = Arc::clone(&peer_main_sync_running);
                let spawn_res = std::thread::Builder::new()
                    .name("peerswarm-main-sync".to_string())
                    .spawn(move || {
                        struct ClearOnDrop(Arc<AtomicBool>);
                        impl Drop for ClearOnDrop {
                            fn drop(&mut self) {
                                self.0.store(false, Ordering::Release);
                            }
                        }
                        let _guard = ClearOnDrop(flag);
                        for o in crate::state::sync_peer_main_worktrees(&ws_sync, &busy_peers) {
                            if o.updated {
                                let lvl = if o.hook_ok { "INFO" } else { "WARN" };
                                db::append_swarm_log(
                                    &ws_sync,
                                    lvl,
                                    "worktree-sync",
                                    &format!("Synced {}/main: {}", o.peer_id, o.note),
                                );
                            } else if !o.hook_ok {
                                db::append_swarm_log(
                                    &ws_sync,
                                    "WARN",
                                    "worktree-sync",
                                    &format!("{}/main sync failed: {}", o.peer_id, o.note),
                                );
                            }
                        }
                    });
                if spawn_res.is_err() {
                    peer_main_sync_running.store(false, Ordering::Release);
                }
            }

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
            first_pass = false;
            version.fetch_add(1, Ordering::Relaxed);
        }
        // Only this loop writes the heartbeat, and only here, after a full pass. If the loop hangs, it stops.
        if failed.is_empty() && server_watch::beat(&ws).is_err() {
            failed.push("write the heartbeat");
        }
        failed.sort_unstable();
        failed.dedup();
        if failed != last_failed && !failed.is_empty() {
            db::append_swarm_log(&ws, "WARN", "collector", &format!("No heartbeat, because these steps failed: {}", failed.join(", ")));
        }
        last_failed = failed;

        let sleep_until = Instant::now() + poll_every;
        while Instant::now() < sleep_until && !stop.load(Ordering::Relaxed) {
            thread::sleep(Duration::from_millis(250));
        }
    }
}

/// How long, and how many bytes, [`lingering_close`] reads after a response before it closes anyway.
const LINGER_LIMIT: Duration = Duration::from_secs(2);
const LINGER_MAX_BYTES: usize = 1024 * 1024;

pub(crate) fn handle_connection(
    stream: TcpStream,
    ws: Arc<Workspace>,
    stop: Arc<AtomicBool>,
    version: Arc<AtomicU64>,
) -> Result<()> {
    let closer = stream.try_clone()?;
    let framing = RequestFraming::default();
    let result = handle_request(stream, ws, stop, version, &framing);
    if framing.fully_received() && !input_pending(&closer) {
        // Nothing is left in the kernel's queue, so a plain close sends a FIN, not a reset.
        drop(closer);
    } else {
        lingering_close(closer);
    }
    result
}

/// Whether the client sent more than the request (a pipelined request, stray bytes) that still waits in the kernel's
/// queue: closing over it would send a reset, so it takes [`lingering_close`]. A failed check counts as pending.
fn input_pending(stream: &TcpStream) -> bool {
    if stream.set_nonblocking(true).is_err() {
        return true;
    }
    let peeked = stream.peek(&mut [0u8; 1]);
    let _ = stream.set_nonblocking(false);
    match peeked {
        Ok(n) => n > 0,
        Err(e) => e.kind() != std::io::ErrorKind::WouldBlock,
    }
}

/// How much of the request came off the socket, against where its framing says it ends. Only a request whose end is
/// known and was received closes at once; anything else (a response sent before the body arrived, an unread or
/// unfinished chunked body, a request that never parsed) takes [`lingering_close`].
#[derive(Default)]
struct RequestFraming {
    /// Bytes read from the socket (the buffered reader may read past what the handler used).
    received: std::cell::Cell<u64>,
    /// Bytes the whole request takes (head + Content-Length), when the head says so.
    end: std::cell::Cell<Option<u64>>,
    /// A chunked body was read through its last chunk.
    chunked_done: std::cell::Cell<bool>,
}

impl RequestFraming {
    fn fully_received(&self) -> bool {
        self.chunked_done.get() || self.end.get().is_some_and(|end| self.received.get() >= end)
    }
}

/// The request side of a connection, counting what it reads into [`RequestFraming::received`].
struct CountingStream<'a> {
    inner: TcpStream,
    framing: &'a RequestFraming,
}

impl Read for CountingStream<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.framing.received.set(self.framing.received.get() + n as u64);
        Ok(n)
    }
}

/// Close a connection without a reset, used when the request was not wholly received. A response sent before the whole
/// request was read (a 403 from the origin check, a 405, a 413, a rejected upload) leaves request bytes unread, and closing a socket with unread bytes makes the
/// kernel send a reset instead of a FIN. The client may then lose the response or read it and get "connection reset"
/// after it (#704: the intake test's 403 failed this way under load). So: send the FIN first, then read and drop
/// what the client still sends until it closes its side, for at most [`LINGER_LIMIT`] and [`LINGER_MAX_BYTES`].
fn lingering_close(stream: TcpStream) {
    use std::net::Shutdown;
    if stream.shutdown(Shutdown::Write).is_err() {
        return;
    }
    let deadline = Instant::now() + LINGER_LIMIT;
    let mut buf = [0u8; 8192];
    let mut drained = 0usize;
    let mut reader = &stream;
    while drained < LINGER_MAX_BYTES {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() || reader.set_read_timeout(Some(left)).is_err() {
            return;
        }
        match reader.read(&mut buf) {
            Ok(0) | Err(_) => return,
            Ok(n) => drained += n,
        }
    }
}

fn handle_request(
    mut stream: TcpStream,
    ws: Arc<Workspace>,
    stop: Arc<AtomicBool>,
    version: Arc<AtomicU64>,
    framing: &RequestFraming,
) -> Result<()> {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
    let mut reader = BufReader::new(CountingStream { inner: stream.try_clone()?, framing });
    let mut req_line = String::new();
    let mut head_len = reader.read_line(&mut req_line)? as u64;
    if head_len == 0 {
        return Ok(());
    }
    // Parse request headers
    let mut content_length: usize = 0;
    let mut content_length_opt: Option<usize> = None;
    let mut content_length_invalid = false;
    let mut content_type_hdr = String::new();
    let mut x_filename_hdr = String::new();
    let mut transfer_encoding_hdr = String::new();
    let mut operator_token_hdr = String::new();
    let mut auth_epoch_hdr = String::new();
    let mut cookie_hdr = String::new();
    let mut host_hdr = String::new();
    let mut origin_hdr = String::new();
    let mut sec_fetch_site_hdr = String::new();
    let mut peerswarm_session_hdr = String::new();
    let mut forwarded_proto_hdr = String::new();
    let mut user_agent_hdr = String::new();
    let mut tailscale_login_hdr = String::new();
    let mut tailscale_name_hdr = String::new();
    let mut accept_gzip = false;
    let mut accept_br = false;
    let mut if_none_match_hdr = String::new();
    let mut range_hdr: Option<String> = None;
    let mut if_range_hdr: Option<String> = None;
    let mut hdr = String::new();
    let mut head_complete = false;
    loop {
        hdr.clear();
        let n = reader.read_line(&mut hdr)?;
        head_len += n as u64;
        if n == 0 || hdr == "\r\n" || hdr == "\n" {
            head_complete = n > 0;
            break;
        }
        if let Some((k, v)) = hdr.split_once(':') {
            let kl = k.trim().to_ascii_lowercase();
            let vt = v.trim();
            match kl.as_str() {
                "content-length" => match vt.parse::<usize>() {
                    Ok(v) => {
                        content_length = v;
                        content_length_opt = Some(v);
                    }
                    Err(_) => {
                        content_length_invalid = true;
                    }
                },
                "content-type" => {
                    content_type_hdr = vt.to_string();
                }
                "x-filename" => {
                    x_filename_hdr = vt.to_string();
                }
                "transfer-encoding" => {
                    transfer_encoding_hdr = vt.to_ascii_lowercase();
                }
                "x-operator-token" => {
                    operator_token_hdr = vt.to_string();
                }
                auth::AUTH_EPOCH_HEADER => {
                    auth_epoch_hdr = vt.to_string();
                }
                "x-peerswarm-session" => {
                    peerswarm_session_hdr = vt.to_string();
                }
                "cookie" => {
                    if !cookie_hdr.is_empty() {
                        cookie_hdr.push_str("; ");
                    }
                    cookie_hdr.push_str(vt);
                }
                "host" => {
                    host_hdr = vt.to_string();
                }
                "origin" => {
                    origin_hdr = vt.to_string();
                }
                "sec-fetch-site" => {
                    sec_fetch_site_hdr = vt.to_string();
                }
                "x-forwarded-proto" => {
                    forwarded_proto_hdr = vt.to_ascii_lowercase();
                }
                "user-agent" => {
                    user_agent_hdr = vt.to_string();
                }
                "tailscale-user-login" => {
                    tailscale_login_hdr = vt.to_string();
                }
                "tailscale-user-name" => {
                    tailscale_name_hdr = vt.to_string();
                }
                "accept-encoding" => {
                    let codings = vt.to_ascii_lowercase();
                    accept_gzip |= accepts_coding(&codings, "gzip");
                    accept_br |= accepts_coding(&codings, "br");
                }
                "if-none-match" => {
                    if_none_match_hdr = vt.to_string();
                }
                // Two Range lines are one list of ranges, which is answered with the whole file.
                "range" => {
                    range_hdr = Some(match range_hdr.take() {
                        Some(first) => format!("{first},{vt}"),
                        None => vt.to_string(),
                    });
                }
                "if-range" => {
                    if_range_hdr = Some(vt.to_string());
                }
                _ => {}
            }
        }
    }

    // Where the request ends, when its head says so. A chunked body's end is only known once it is read. An end past
    // u64 (Content-Length near usize::MAX) is no end: such a request takes the lingering close.
    if head_complete && !content_length_invalid && transfer_encoding_hdr.is_empty() {
        framing.end.set(u64::try_from(content_length).ok().and_then(|len| head_len.checked_add(len)));
    }

    let parts: Vec<&str> = req_line.split_whitespace().collect();
    if parts.len() < 2 {
        return write_response(&mut stream, 400, "Bad Request", "text/plain", b"Bad Request");
    }
    let method = parts[0];
    let raw_target = parts[1];
    let http_ver = parts.get(2).copied().unwrap_or("");

    // RFC 9112 §3.2: HTTP/1.1 requests MUST include a non-empty Host header
    if http_ver.eq_ignore_ascii_case("HTTP/1.1") && host_hdr.trim().is_empty() {
        return write_auth_error(
            &mut stream,
            &auth::AuthError::new(400, "bad_request", "missing required Host header for HTTP/1.1"),
        );
    }

    let peer_ip = stream
        .peer_addr()
        .map(|a| a.ip().to_string())
        .unwrap_or_else(|_| "unknown".to_string());

    // §8.4: Enforce Host, Origin, and Sec-Fetch-Site checks before routing (403 foreign_origin)
    let origin_ctx = match auth::validate_request_origin(
        &ws,
        &peer_ip,
        &host_hdr,
        &origin_hdr,
        &sec_fetch_site_hdr,
        &forwarded_proto_hdr,
        &user_agent_hdr,
        &tailscale_login_hdr,
        &tailscale_name_hdr,
    ) {
        Ok(ctx) => ctx,
        Err(err) => {
            if let Ok(conn) = db::open_workspace_db(&ws) {
                auth::record_denied_event_throttled(
                    &ws,
                    &conn,
                    err.code,
                    &auth::device_label_from_ua(&user_agent_hdr),
                    &origin_hdr,
                    Some(tailscale_login_hdr.as_str()).filter(|s| !s.is_empty()),
                    Some(tailscale_name_hdr.as_str()).filter(|s| !s.is_empty()),
                );
            }
            return write_auth_error(&mut stream, &err);
        }
    };

    let (path, query) = raw_target
        .split_once('?')
        .map(|(p, q)| (p, Some(q)))
        .unwrap_or((raw_target, None));

    let has_session_header = peerswarm_session_hdr.trim() == "1";

    // Fast path for public static PWA shell assets (no DB / auth required)
    if (method == "GET" || method == "HEAD")
        && matches!(
            path,
            "/" | "/index.html"
                | "/manifest.webmanifest"
                | "/sw.js"
                | "/icon-180.png"
                | "/icon-192.png"
                | "/icon-512.png"
                | "/apple-touch-icon.png"
        )
    {
        return serve_static_asset(&mut stream, &ws, path, query, accept_gzip, accept_br, &if_none_match_hdr);
    }

    // Load operator keys + authenticate caller (session cookie and/or X-Operator-Token)
    let Ok(conn) = db::open_workspace_db(&ws) else {
        return write_json_error(&mut stream, 500, "failed opening workspace database");
    };
    // A request that changes something first reads the sign-in number: no copy of the keys may be older than it.
    let authenticated = if method == "POST" || method == "DELETE" {
        auth::authenticate_write(&ws, &conn, &origin_ctx, &operator_token_hdr, &cookie_hdr)
            .map(|(keys, caller, start)| (keys, caller, Some(start)))
    } else {
        push::ensure_operator_keys(&ws).and_then(|keys| {
            let caller = auth::authenticate_request(&conn, &keys, &origin_ctx, &operator_token_hdr, &cookie_hdr)?;
            Ok((keys, caller, None))
        })
    };
    let Ok((keys, caller, write_start)) = authenticated else {
        return write_json_error(&mut stream, 500, "failed loading operator keys or evaluating operator session");
    };
    let renew_cookie = caller.renew_set_cookie.clone();

    // DELETE routes (§8.7)
    if let ("DELETE", Some(start)) = (method, &write_start) {
        if path == "/api/operator/session" {
            return write_lock_response(&mut stream, &conn, &caller, &origin_ctx, has_session_header, accept_gzip);
        }
        if let Some(pk_id_raw) = path.strip_prefix("/api/auth/passkeys/") {
            let pk_id = url_decode(pk_id_raw);
            if pk_id.is_empty() || pk_id.contains('/') {
                return write_auth_error(
                    &mut stream,
                    &auth::AuthError::new(404, "not_found", "unknown passkey id"),
                );
            }
            if let Err(err) = caller.check_authorized_for_write(has_session_header) {
                auth::record_denied_event_throttled(
                    &ws,
                    &conn,
                    err.code,
                    &origin_ctx.device_label,
                    &origin_ctx.origin,
                    origin_ctx.tailscale_login.as_deref(),
                    origin_ctx.tailscale_name.as_deref(),
                );
                return write_auth_error(&mut stream, &err);
            }
            if let Err(err) = start.check_before_acting(&conn) {
                return write_auth_error(&mut stream, &err);
            }
            return match auth::remove_passkey(&ws, &conn, &pk_id, Some(&caller), Some(&origin_ctx)) {
                Ok((resp, logged_out)) => {
                    let body = resp.to_string();
                    let cookie_to_set = if logged_out {
                        auth::format_clear_cookie(origin_ctx.cookie_mode)
                    } else {
                        renew_cookie
                    };
                    write_response_with_opt_cookie(
                        &mut stream,
                        200,
                        "OK",
                        "application/json",
                        body.as_bytes(),
                        accept_gzip,
                        cookie_to_set.as_deref(),
                    )
                }
                Err(err) => write_auth_error(&mut stream, &err),
            };
        }
        return write_response(
            &mut stream,
            405,
            "Method Not Allowed",
            "application/json",
            br#"{"error":"read-only dashboard: method not allowed on this endpoint"}"#,
        );
    }

    // Scoped POST endpoints (§8.7 + Operator Inbox + Web Push)
    if let ("POST", Some(start)) = (method, &write_start) {
        let is_passkey_remove = path.starts_with("/api/auth/passkeys/") && path.ends_with("/remove");
        let is_known_post = is_passkey_remove
            || host_detail::route(path).is_some()
            || matches!(
                path,
                "/api/hosts/cleanup/run"
                    | "/api/operator/session"
                    | "/api/operator/logout"
                    | "/api/auth/logout"
                    | "/api/auth/passkey/register/options"
                    | "/api/auth/passkey/register/verify"
                    | "/api/auth/passkey/login/options"
                    | "/api/auth/passkey/login/verify"
                    | "/api/operator/reply"
                    | "/api/operator/dismiss"
                    | "/api/operator/send"
                    | "/api/operator/chat"
                    | "/api/operator/attachments"
                    | "/api/operator/read"
                    | "/api/operator/budget-refresh"
                    | "/api/operator/openrouter-refresh"
                    | "/api/operator/budget-override"
                    | "/api/operator/budget-burst"
                    | "/api/operator/peer-schedule"
                    | "/api/operator/ocr"
                    | "/api/operator/prompt/alerts"
                    | "/api/operator/prompt/seen"
                    | "/api/operator/question"
                    | "/api/operator/session-rotation/start"
                    | "/api/operator/session-rotation/cancel"
                    | "/api/operator/github-intake/read"
                    | "/api/operator/github-intake/propose"
                    | "/api/operator/github-intake/work-item"
                    | "/api/operator/github-intake/thread-seen"
                    | "/api/operator/github-intake/clear"
                    | "/api/operator/github-inbox/action"
                    | "/api/operator/github-inbox/dismiss"
                    | "/api/operator/github-inbox/refresh"
                    | "/api/operator/github-inbox/rules/upsert"
                    | "/api/operator/github-inbox/rules/delete"
                    | "/api/push/subscribe"
                    | "/api/push/unsubscribe"
                    | "/api/push/status"
                    | "/api/push/test"
                    | "/api/terminal/control"
                    | "/api/terminal/keys"
                    | "/api/terminal/option"
            );
        if !is_known_post {
            return write_response(
                &mut stream,
                405,
                "Method Not Allowed",
                "application/json",
                br#"{"error":"read-only dashboard: only GET/HEAD allowed on this endpoint"}"#,
            );
        }

        // §9.7: Streaming binary attachment upload (up to 25 MiB) — MUST authenticate & rate-limit
        // BEFORE reading the body (and bypass the 64 KiB JSON body cap!).
        if path == "/api/operator/attachments" {
            if let Err(err) = caller.check_authorized_for_write(has_session_header) {
                auth::record_denied_event_throttled(
                    &ws,
                    &conn,
                    err.code,
                    &origin_ctx.device_label,
                    &origin_ctx.origin,
                    origin_ctx.tailscale_login.as_deref(),
                    origin_ctx.tailscale_name.as_deref(),
                );
                return write_auth_error(&mut stream, &err);
            }
            let rate_key = if let Some(ref sh) = caller.session_token_hash {
                format!("sess:{sh}")
            } else if caller.token_valid == Some(true) {
                format!("tok:{}", auth::sha256_hex(operator_token_hdr.trim().as_bytes()))
            } else {
                origin_ctx.peer_rate_key()
            };
            if let Err(err) = auth::check_upload_rate_limit(&ws, &rate_key) {
                return write_auth_error(&mut stream, &err);
            }
            let _ = stream.set_read_timeout(Some(Duration::from_secs(30)));
            let raw_bytes = match read_bounded_upload_body(
                &mut reader,
                content_length_opt,
                content_length_invalid,
                &transfer_encoding_hdr,
                artifact::MAX_ATTACHMENT_UPLOAD_BYTES,
            ) {
                Ok(b) => {
                    framing.chunked_done.set(!transfer_encoding_hdr.is_empty());
                    b
                }
                Err(err) => return write_upload_error(&mut stream, &err),
            };
            if let Err(err) = start.check_before_acting(&conn) {
                return write_auth_error(&mut stream, &err);
            }
            let fname_opt = if x_filename_hdr.trim().is_empty() {
                None
            } else {
                Some(x_filename_hdr.as_str())
            };
            return match artifact::upload_operator_attachment(
                &ws,
                &conn,
                &raw_bytes,
                &content_type_hdr,
                fname_opt,
            ) {
                Ok(att) => {
                    version.fetch_add(1, Ordering::Relaxed);
                    let body = serde_json::to_string(&att)?;
                    write_response_with_opt_cookie(
                        &mut stream,
                        201,
                        "Created",
                        "application/json",
                        body.as_bytes(),
                        accept_gzip,
                        renew_cookie.as_deref(),
                    )
                }
                Err(err) => write_upload_error(&mut stream, &err),
            };
        }

        if content_length > 64 * 1024 {
            return write_json_error(&mut stream, 413, "request body too large (max 64 KiB)");
        }
        let mut body_buf = vec![0u8; content_length];
        if content_length > 0 {
            reader.read_exact(&mut body_buf)?;
        }

        // Open auth POSTs (do not require an existing session)
        match path {
            "/api/operator/session" => {
                let body_v: serde_json::Value = if body_buf.is_empty() {
                    serde_json::json!({})
                } else {
                    match serde_json::from_slice(&body_buf) {
                        Ok(v) => v,
                        Err(e) => {
                            return write_auth_error(
                                &mut stream,
                                &auth::AuthError::new(400, "bad_request", format!("invalid JSON: {e}")),
                            );
                        }
                    }
                };
                return match auth::start_token_session(
                    &ws,
                    &conn,
                    &keys,
                    &origin_ctx,
                    &operator_token_hdr,
                    &auth_epoch_hdr,
                    &body_v,
                ) {
                    Ok((resp, set_cookie)) => {
                        let body = resp.to_string();
                        write_response_with_opt_cookie(
                            &mut stream,
                            200,
                            "OK",
                            "application/json",
                            body.as_bytes(),
                            accept_gzip,
                            Some(&set_cookie),
                        )
                    }
                    Err(err) => write_auth_error(&mut stream, &err),
                };
            }
            "/api/auth/logout" | "/api/operator/logout" => {
                // The body is not read for a choice any more: every logout call is the one lock (#116).
                return write_lock_response(&mut stream, &conn, &caller, &origin_ctx, has_session_header, accept_gzip);
            }
            "/api/auth/passkey/login/options" => {
                return match auth::passkey_login_options(&ws, &conn, &origin_ctx, &cookie_hdr, &auth_epoch_hdr) {
                    Ok((resp, set_cookie)) => {
                        let body = resp.to_string();
                        write_response_with_opt_cookie(
                            &mut stream,
                            200,
                            "OK",
                            "application/json",
                            body.as_bytes(),
                            accept_gzip,
                            set_cookie.as_deref(),
                        )
                    }
                    Err(err) => write_auth_error(&mut stream, &err),
                };
            }
            "/api/auth/passkey/login/verify" => {
                let body_v: serde_json::Value = match serde_json::from_slice(&body_buf) {
                    Ok(v) => v,
                    Err(e) => {
                        return write_auth_error(
                            &mut stream,
                            &auth::AuthError::new(400, "bad_request", format!("invalid JSON: {e}")),
                        );
                    }
                };
                return match auth::passkey_login_verify(
                    &ws,
                    &conn,
                    &keys,
                    &origin_ctx,
                    &cookie_hdr,
                    &body_v,
                ) {
                    Ok((resp, set_cookie)) => {
                        let body = resp.to_string();
                        let cookie_opt = if set_cookie.is_empty() {
                            None
                        } else {
                            Some(set_cookie.as_str())
                        };
                        write_response_with_opt_cookie(
                            &mut stream,
                            200,
                            "OK",
                            "application/json",
                            body.as_bytes(),
                            accept_gzip,
                            cookie_opt,
                        )
                    }
                    Err(err) => write_auth_error(&mut stream, &err),
                };
            }
            _ => {}
        }

        // Every other POST requires either X-Operator-Token OR (valid session cookie + X-PeerSwarm-Session: 1) (§8.4)
        if let Err(err) = caller.check_authorized_for_write(has_session_header) {
            auth::record_denied_event_throttled(
                &ws,
                &conn,
                err.code,
                &origin_ctx.device_label,
                &origin_ctx.origin,
                origin_ctx.tailscale_login.as_deref(),
                origin_ctx.tailscale_name.as_deref(),
            );
            return write_auth_error(&mut stream, &err);
        }
        if let Err(err) = start.check_before_acting(&conn) {
            return write_auth_error(&mut stream, &err);
        }

        // Authenticated auth-management POSTs (§8.7)
        if path == "/api/auth/passkey/register/options" {
            let body_v: serde_json::Value = if body_buf.is_empty() {
                serde_json::json!({})
            } else {
                match serde_json::from_slice(&body_buf) {
                    Ok(v) => v,
                    Err(e) => {
                        return write_auth_error(
                            &mut stream,
                            &auth::AuthError::new(400, "bad_request", format!("invalid JSON: {e}")),
                        );
                    }
                }
            };
            return match auth::passkey_register_options(&ws, &conn, &keys, start, &auth_epoch_hdr, &body_v) {
                Ok(resp) => {
                    let body = resp.to_string();
                    write_response_with_opt_cookie(
                        &mut stream,
                        200,
                        "OK",
                        "application/json",
                        body.as_bytes(),
                        accept_gzip,
                        renew_cookie.as_deref(),
                    )
                }
                Err(err) => write_auth_error(&mut stream, &err),
            };
        }
        if path == "/api/auth/passkey/register/verify" {
            let body_v: serde_json::Value = match serde_json::from_slice(&body_buf) {
                Ok(v) => v,
                Err(e) => {
                    return write_auth_error(
                        &mut stream,
                        &auth::AuthError::new(400, "bad_request", format!("invalid JSON: {e}")),
                    );
                }
            };
            return match auth::passkey_register_verify(
                &ws,
                &conn,
                &keys,
                &origin_ctx,
                &caller,
                start,
                &body_v,
            ) {
                Ok((resp, set_cookie)) => {
                    let body = resp.to_string();
                    let cookie_opt = if set_cookie.is_empty() {
                        renew_cookie.as_deref()
                    } else {
                        Some(set_cookie.as_str())
                    };
                    write_response_with_opt_cookie(
                        &mut stream,
                        201,
                        "Created",
                        "application/json",
                        body.as_bytes(),
                        accept_gzip,
                        cookie_opt,
                    )
                }
                Err(err) => write_auth_error(&mut stream, &err),
            };
        }
        if is_passkey_remove {
            let inner = path
                .strip_prefix("/api/auth/passkeys/")
                .and_then(|s| s.strip_suffix("/remove"))
                .unwrap_or("");
            let pk_id = url_decode(inner);
            if pk_id.is_empty() || pk_id.contains('/') {
                return write_auth_error(
                    &mut stream,
                    &auth::AuthError::new(404, "not_found", "unknown passkey id"),
                );
            }
            return match auth::remove_passkey(&ws, &conn, &pk_id, Some(&caller), Some(&origin_ctx)) {
                Ok((resp, logged_out)) => {
                    let body = resp.to_string();
                    let cookie_to_set = if logged_out {
                        auth::format_clear_cookie(origin_ctx.cookie_mode)
                    } else {
                        renew_cookie
                    };
                    write_response_with_opt_cookie(
                        &mut stream,
                        200,
                        "OK",
                        "application/json",
                        body.as_bytes(),
                        accept_gzip,
                        cookie_to_set.as_deref(),
                    )
                }
                Err(err) => write_auth_error(&mut stream, &err),
            };
        }
        if path == "/api/push/subscribe" {
            return handle_push_subscribe(&mut stream, &conn, &version, start, &body_buf, &user_agent_hdr);
        }

        if matches!(path, "/api/operator/prompt/alerts" | "/api/operator/prompt/seen") {
            let seen = path.ends_with("/seen");
            return handle_prompt_post(&mut stream, &ws, &conn, &caller, has_session_header, seen, &body_buf, renew_cookie.as_deref());
        }
        if path == "/api/operator/question" {
            // It checks the sign-in again just before the answer is sent.
            let (status, body) = match questions::post(&ws, &conn, start, &body_buf, &mut questions::ask_model) {
                Ok(answer) => (200, answer),
                Err(failure) => (failure.status, failure.json()),
            };
            return write_response_with_opt_cookie(
                &mut stream,
                status,
                status_reason(status),
                "application/json",
                body.to_string().as_bytes(),
                accept_gzip,
                renew_cookie.as_deref(),
            );
        }
        if path.starts_with("/api/terminal/") {
            let reply = terminal::Operator::from(&caller, has_session_header)
                .and_then(|who| terminal::post(&ws, &conn, &who, path, &body_buf));
            return write_terminal_reply(&mut stream, reply, accept_gzip, renew_cookie.as_deref());
        }
        if let Some((host, what)) = host_detail::route(path) {
            // Host Detail (#214). The audit row gets an opaque id made from the session's hash, never a token.
            let session = caller.session_token_hash.as_deref().map(|h| format!("ui-{}", &h[..h.len().min(16)]));
            let (status, body) = match serde_json::from_slice::<serde_json::Value>(if body_buf.is_empty() { b"{}" } else { &body_buf }) {
                Ok(v) => host_detail::post(&ws, &conn, &host, what, &v, session.as_deref(), &mut |name, cmd, max_run| host_detail::launch_job(&ws, &conn, name, cmd, max_run)),
                Err(e) => (400, serde_json::json!({ "error": format!("invalid JSON body: {e}"), "code": "bad_request" })),
            };
            return write_response_with_opt_cookie(&mut stream, status, status_reason(status), "application/json", body.to_string().as_bytes(), accept_gzip, renew_cookie.as_deref());
        }
        if path == "/api/hosts/cleanup/run" {
            // Clean up all hosts (#585): the same operator-only rules as one host's Clean up.
            let session = caller.session_token_hash.as_deref().map(|h| format!("ui-{}", &h[..h.len().min(16)]));
            let (status, body) = match serde_json::from_slice::<serde_json::Value>(if body_buf.is_empty() { b"{}" } else { &body_buf }) {
                Ok(v) => crate::host_gc::post_batch(&ws, &conn, &v, session.as_deref(), &mut |name, cmd, max_run| host_detail::launch_job(&ws, &conn, name, cmd, max_run),
                                                    &mut |ignore: &[i64]| crate::host_gc::live_in_use(&ws, ignore)),
                Err(e) => (400, serde_json::json!({ "error": format!("invalid JSON body: {e}"), "code": "bad_request" })),
            };
            return write_response_with_opt_cookie(&mut stream, status, status_reason(status), "application/json", body.to_string().as_bytes(), accept_gzip, renew_cookie.as_deref());
        }
        if path.starts_with("/api/operator/session-rotation/") {
            // Rotate a session from its notice (#734): the same operator-only rules as a host's Clean up.
            let who = caller.session_token_hash.as_deref().map_or("operator-ui".to_string(), |h| format!("ui-{}", &h[..h.len().min(16)]));
            let (status, body) = match serde_json::from_slice::<serde_json::Value>(if body_buf.is_empty() { b"{}" } else { &body_buf }) {
                Ok(v) if path.ends_with("/start") => session_rotation::start(&ws, &conn, &v, &who, &mut |job| session_rotation::spawn(&ws, &version, job)),
                Ok(v) => session_rotation::cancel(&ws, &conn, &v, &who),
                Err(e) => (400, serde_json::json!({ "error": format!("invalid JSON body: {e}"), "code": "bad_request" })),
            };
            version.fetch_add(1, Ordering::Relaxed);
            return write_response_with_opt_cookie(&mut stream, status, status_reason(status), "application/json", body.to_string().as_bytes(), accept_gzip, renew_cookie.as_deref());
        }

        drop(conn);
        // An operator action (override, refresh, switch, answer...) must show at once: no cached budget report
        // computed before it may be used after it (#528).
        usage::invalidate_budget_cache();
        let res = handle_operator_post(
            &mut stream,
            &ws,
            &version,
            path,
            &body_buf,
            accept_gzip,
            renew_cookie.as_deref(),
        );
        usage::invalidate_budget_cache();
        return res;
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

    // Open session-status GET (§8.7: always 200, Cache-Control: no-store)
    if path == "/api/operator/session" {
        let resp = auth::build_session_status_json(&ws, &conn, &caller)?;
        let body = resp.to_string();
        return write_response_with_opt_cookie(
            &mut stream,
            200,
            "OK",
            "application/json",
            body.as_bytes(),
            accept_gzip,
            renew_cookie.as_deref(),
        );
    }

    // §8.4 (TJ Decision 3, shape (a)): ALL API GETs and SSE streams require a valid session cookie OR X-Operator-Token!
    if path.starts_with("/api/") {
        if !caller.is_authorized_for_read() {
            auth::record_denied_event_throttled(
                &ws,
                &conn,
                "auth_required",
                &origin_ctx.device_label,
                &origin_ctx.origin,
                origin_ctx.tailscale_login.as_deref(),
                origin_ctx.tailscale_name.as_deref(),
            );
            return write_auth_error(
                &mut stream,
                &auth::AuthError::new(
                    401,
                    "auth_required",
                    "operator authentication required (sign in with passkey, session cookie, or X-Operator-Token)",
                ),
            );
        }
    }

    if path == "/api/operator/session-rotation" {
        let (status, body) = session_rotation::preview(&ws, &conn, parse_query_param(query, "notice").as_deref());
        return write_response_with_opt_cookie(&mut stream, status, status_reason(status), "application/json", body.to_string().as_bytes(), accept_gzip, renew_cookie.as_deref());
    }

    if path == "/api/storage-alerts" {
        let Ok(body) = crate::storage::status(&ws, &conn) else {
            return write_json_error(&mut stream, 500, "Storage status unavailable");
        };
        return write_response_with_opt_cookie(&mut stream, 200, "OK", "application/json", body.to_string().as_bytes(), accept_gzip, renew_cookie.as_deref());
    }

    if path == "/api/hosts" {
        // #676: the snapshot's `host_telemetry`, each host with `telemetry_status` and `telemetry_cadence`, and (#677) the
        // probed hosts with `host_health_status` and `host_health`. #585: each configured host's cleanup state, as
        // `cleanup` on its telemetry entry and in `host_cleanup` for every configured host (with or without telemetry).
        let body = crate::host_gc::hosts_api_body(&ws, &conn, crate::telemetry_cadence::host_telemetry(&ws, &conn), now_iso());
        return write_response_with_opt_cookie(&mut stream, 200, "OK", "application/json", body.to_string().as_bytes(), accept_gzip, renew_cookie.as_deref());
    }

    if path == "/api/hosts/cleanup" {
        let (status, body) = crate::host_gc::get_batch(&ws, &conn);
        return write_response_with_opt_cookie(&mut stream, status, status_reason(status), "application/json", body.to_string().as_bytes(), accept_gzip, renew_cookie.as_deref());
    }

    if let Some((host, what)) = host_detail::route(path) {
        let limit = parse_query_param(query, "limit").and_then(|l| l.parse().ok());
        let (status, body) = host_detail::get(&ws, &conn, &host, what, limit);
        return write_response_with_opt_cookie(&mut stream, status, status_reason(status), "application/json", body.to_string().as_bytes(), accept_gzip, renew_cookie.as_deref());
    }

    if path == "/api/terminal/screen" {
        let peer = parse_query_param(query, "peer").unwrap_or_default();
        let have = parse_query_param(query, "have").unwrap_or_default();
        let reply = terminal::Operator::from(&caller, has_session_header)
            .and_then(|who| terminal::screen(&ws, &conn, &who, &peer, &have));
        return write_terminal_reply(&mut stream, reply, accept_gzip, renew_cookie.as_deref());
    }

    if path == "/api/auth/passkeys" {
        let resp = auth::build_passkeys_and_sessions_json(&conn, &caller)?;
        let body = resp.to_string();
        return write_response_with_opt_cookie(
            &mut stream,
            200,
            "OK",
            "application/json",
            body.as_bytes(),
            accept_gzip,
            renew_cookie.as_deref(),
        );
    }

    let sse_auth = if caller.token_valid == Some(true) {
        Some(SseStreamAuth::OperatorTokenHash(auth::sha256_hex(
            operator_token_hdr.trim().as_bytes(),
        )))
    } else {
        caller
            .session_token_hash
            .clone()
            .map(SseStreamAuth::SessionHash)
    };
    drop(conn);

    // §9.7: Authenticated operator attachment serving (inline images + quantized ?w= thumbnails,
    // safe text/plain + Content-Disposition downloads for files; strictly gated behind /api/ auth!).
    if let Some(id_raw) = path.strip_prefix("/api/operator/attachments/") {
        return handle_get_operator_attachment(
            &mut stream,
            &ws,
            id_raw,
            query,
            renew_cookie.as_deref(),
        );
    }

    // Dynamic session reader routes: /api/session/<peer>, /api/session/<peer>/event, /api/session/<peer>/stream
    if let Some(rest) = path.strip_prefix("/api/session/") {
        return handle_session_route(
            &mut stream,
            &ws,
            &stop,
            rest,
            query,
            accept_gzip,
            renew_cookie.as_deref(),
            sse_auth.as_ref(),
        );
    }

    match path {
        "/api/job" => {
            let Some(id_s) = parse_query_param(query, "id").filter(|s| !s.trim().is_empty()) else {
                return write_json_error(&mut stream, 400, "missing ?id= parameter");
            };
            match db::open_workspace_db(&ws).and_then(|c| {
                let mut job = jobs::resolve_job(&c, &id_s)?;
                jobs::enrich_single_job(&c, &mut job);
                Ok(job)
            }) {
                Ok(mut job) => {
                    job.command = sessions::redact_secrets_for_workspace(&ws, &job.command);
                    let body = serde_json::to_string(&job)?;
                    write_response_with_opt_cookie(
                        &mut stream,
                        200,
                        "OK",
                        "application/json",
                        body.as_bytes(),
                        accept_gzip,
                        renew_cookie.as_deref(),
                    )
                }
                Err(e) => write_json_error(&mut stream, 404, &e.to_string()),
            }
        }
        "/" | "/index.html" | "/manifest.webmanifest" | "/sw.js" | "/icon-180.png"
        | "/icon-192.png" | "/icon-512.png" | "/apple-touch-icon.png" => {
            serve_static_asset(&mut stream, &ws, path, query, accept_gzip, accept_br, &if_none_match_hdr)
        }
        "/api/operator/asks" => match build_operator_asks_json(&ws) {
            Ok(body) => write_response_with_opt_cookie(
                &mut stream,
                200,
                "OK",
                "application/json",
                body.as_bytes(),
                accept_gzip,
                renew_cookie.as_deref(),
            ),
            Err(e) => write_json_error(&mut stream, 500, &e.to_string()),
        },
        "/api/operator/chat" => {
            let peer = parse_query_param(query, "peer")
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| "all".to_string());
            if peer != "all" && !ws.config.peers.contains_key(&peer) {
                return write_json_error(&mut stream, 404, &format!("unknown peer '{peer}'"));
            }
            let limit = parse_query_param(query, "limit")
                .and_then(|v| v.parse::<usize>().ok())
                .unwrap_or(50)
                .clamp(1, 200);
            let before = parse_query_param(query, "before").and_then(|v| v.parse::<i64>().ok());
            match db::open_workspace_db(&ws)
                .and_then(|conn| operator::load_chat_history(&ws, &conn, &peer, limit, before))
                .and_then(|resp| Ok(serde_json::to_string(&resp)?))
            {
                Ok(body) => write_response_maybe_gzip(
                    &mut stream,
                    200,
                    "OK",
                    "application/json",
                    body.as_bytes(),
                    accept_gzip,
                ),
                Err(e) => write_json_error(&mut stream, 500, &e.to_string()),
            }
        }
        "/api/peer" => {
            let Some(peer) = parse_query_param(query, "id")
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
            else {
                return write_json_error(&mut stream, 400, "missing ?id= parameter");
            };
            if !ws.config.peers.contains_key(&peer) {
                return write_json_error(&mut stream, 404, &format!("unknown peer '{peer}'"));
            }
            match build_peer_detail_json(&ws, &peer) {
                Ok(body) => write_response_maybe_gzip(
                    &mut stream,
                    200,
                    "OK",
                    "application/json",
                    body.as_bytes(),
                    accept_gzip,
                ),
                Err(e) => write_json_error(&mut stream, 500, &e.to_string()),
            }
        }
        "/api/mail" => {
            let Some(id) = parse_query_param(query, "id").and_then(|v| v.parse::<i64>().ok()) else {
                return write_json_error(&mut stream, 400, "missing or invalid integer ?id= parameter");
            };
            match db::open_workspace_db(&ws).and_then(|conn| mail::get_message(&conn, id)) {
                Ok(mut msg) => {
                    msg.body = sessions::redact_secrets_for_workspace(&ws, &msg.body);
                    let body = serde_json::to_string(&msg)?;
                    write_response_maybe_gzip(
                        &mut stream,
                        200,
                        "OK",
                        "application/json",
                        body.as_bytes(),
                        accept_gzip,
                    )
                }
                Err(e) => write_json_error(&mut stream, 404, &e.to_string()),
            }
        }
        "/api/subagent" => {
            let Some(id) = parse_query_param(query, "id")
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
            else {
                return write_json_error(&mut stream, 400, "missing ?id= parameter");
            };
            match db::open_workspace_db(&ws).and_then(|conn| usage::get_subagent(&conn, &id)) {
                Ok(mut sub) => {
                    sub.brief = sessions::redact_secrets_for_workspace(&ws, &sub.brief);
                    let body = serde_json::to_string(&sub)?;
                    write_response_maybe_gzip(
                        &mut stream,
                        200,
                        "OK",
                        "application/json",
                        body.as_bytes(),
                        accept_gzip,
                    )
                }
                Err(e) => write_json_error(&mut stream, 404, &e.to_string()),
            }
        }
        "/api/github-inbox" | "/api/github-inbox/rules" => {
            if !ws.config.github.inbox_v2_enabled {
                return write_json_error(&mut stream, 404, "GitHub inbox v2 disabled");
            }
            let conn = match db::open_workspace_db(&ws) {
                Ok(c) => c,
                Err(_) => return write_json_error(&mut stream, 500, "GitHub inbox storage error"),
            };
            if path.ends_with("/rules") {
                match crate::github_inbox::list_rules(&conn) {
                    Ok(rules) => {
                        let body = serde_json::json!({ "rules": rules }).to_string();
                        write_response_with_opt_cookie(
                            &mut stream,
                            200,
                            "OK",
                            "application/json",
                            body.as_bytes(),
                            accept_gzip,
                            renew_cookie.as_deref(),
                        )
                    }
                    Err(e) => {
                        let (status, body) = crate::github_inbox::error_response_parts(&e);
                        write_response(
                            &mut stream,
                            status,
                            status_reason(status),
                            "application/json",
                            body.as_bytes(),
                        )
                    }
                }
            } else {
                let res = if let Some(tid) =
                    parse_query_param(query, "thread_id").filter(|s| !s.is_empty())
                {
                    crate::github_inbox::lookup_inbox_thread(&conn, &ws.config.github, &tid)
                } else {
                    let view = parse_query_param(query, "view")
                        .filter(|s| !s.is_empty())
                        .unwrap_or_else(|| "new".to_string());
                    let kind = parse_query_param(query, "kind").filter(|s| !s.is_empty());
                    let repo = parse_query_param(query, "repo").filter(|s| !s.is_empty());
                    let limit = match parse_query_param(query, "limit").filter(|s| !s.is_empty()) {
                        None => 50usize,
                        Some(raw) => match raw.parse::<usize>() {
                            Ok(v) => v,
                            Err(_) => {
                                return write_json_error(&mut stream, 400, "invalid integer limit");
                            }
                        },
                    };
                    let offset = match parse_query_param(query, "offset").filter(|s| !s.is_empty())
                    {
                        None => 0usize,
                        Some(raw) => match raw.parse::<usize>() {
                            Ok(v) => v,
                            Err(_) => {
                                return write_json_error(
                                    &mut stream,
                                    400,
                                    "invalid integer offset",
                                );
                            }
                        },
                    };
                    crate::github_inbox::list_inbox(
                        &conn,
                        &ws.config.github,
                        &view,
                        kind.as_deref(),
                        repo.as_deref(),
                        limit,
                        offset,
                    )
                };
                match res {
                    Ok(resp) => {
                        let body = serde_json::to_string(&resp)?;
                        write_response_with_opt_cookie(
                            &mut stream,
                            200,
                            "OK",
                            "application/json",
                            body.as_bytes(),
                            accept_gzip,
                            renew_cookie.as_deref(),
                        )
                    }
                    Err(e) => {
                        let (status, body) = crate::github_inbox::error_response_parts(&e);
                        write_response(
                            &mut stream,
                            status,
                            status_reason(status),
                            "application/json",
                            body.as_bytes(),
                        )
                    }
                }
            }
        }
        "/api/github-intake" | "/api/github-intake/entry" |
        "/api/github-intake/threads" | "/api/github-intake/thread" => {
            if !ws.config.github.intake_enabled {
                return write_json_error(&mut stream, 404, "GitHub intake disabled");
            }
            let conn = match db::open_workspace_db(&ws) {
                Ok(c) => c,
                Err(_) => return write_json_error(&mut stream, 500, "GitHub intake storage error"),
            };
            let limit = parse_query_param(query, "limit").and_then(|x| x.parse::<usize>().ok());
            let offset = parse_query_param(query, "offset").and_then(|x| x.parse::<usize>().ok()).unwrap_or(0);
            let result = if path.ends_with("/entry") {
                let Some(id) = parse_query_param(query, "id").and_then(|x| x.parse::<i64>().ok()).filter(|n| *n > 0) else {
                    return write_json_error(&mut stream, 400, "missing or invalid intake id");
                };
                crate::github_intake::entry_payload(&conn, &ws.config.github, id)
                    .and_then(|p| p.ok_or(crate::github_intake::IntakeError::NotFound))
            } else if path.ends_with("/thread") {
                let Some(repo) = parse_query_param(query, "repo") else {
                    return write_json_error(&mut stream, 400, "missing thread repository");
                };
                let Some(number) = parse_query_param(query, "number").and_then(|v| v.parse::<i64>().ok()) else {
                    return write_json_error(&mut stream, 400, "missing or invalid thread number");
                };
                crate::github_intake::thread_payload(&conn, &ws.config.github, &repo, number, limit.unwrap_or(100), offset)
            } else if path.ends_with("/threads") {
                let role = parse_query_param(query, "role").filter(|s| !s.is_empty());
                let unread = parse_query_param(query, "unread").is_none() || parse_bool_param(query, "unread");
                let sort = parse_query_param(query, "sort").filter(|s| !s.is_empty()).unwrap_or_else(|| "activity_desc".into());
                let activity = parse_query_param(query, "activity").filter(|s| !s.is_empty());
                let state = parse_query_param(query, "state").filter(|s| !s.is_empty());
                let kind = parse_query_param(query, "kind").filter(|s| !s.is_empty());
                let repo = parse_query_param(query, "repo").filter(|s| !s.is_empty());
                let now = parse_query_param(query, "now").filter(|s| !s.is_empty());
                crate::github_intake::thread_list_payload(&conn, &ws.config.github, role.as_deref(), unread, &sort,
                    limit.unwrap_or(50), offset, crate::github_intake::ThreadListFilters {
                        activity: activity.as_deref(), state: state.as_deref(),
                        kind: kind.as_deref(), repo: repo.as_deref(), now: now.as_deref(),
                    })
            } else {
                let role = parse_query_param(query, "role").filter(|s| !s.is_empty());
                let unread = parse_bool_param(query, "unread");
                crate::github_intake::list_payload(&conn, &ws.config.github, role.as_deref(), unread, limit.unwrap_or(50), offset)
            };
            match result {
                Ok(payload) => write_response_with_opt_cookie(
                    &mut stream, 200, "OK", "application/json",
                    payload.to_string().as_bytes(), accept_gzip, renew_cookie.as_deref(),
                ),
                Err(e) => write_json_error(&mut stream, e.status(), &e.to_string()),
            }
        }
        "/api/item" => {
            let Some(id) = parse_query_param(query, "id")
                .and_then(|v| v.parse::<i64>().ok())
                .filter(|&n| n > 0)
            else {
                return write_json_error(&mut stream, 400, "missing or invalid integer ?id= parameter");
            };
            match db::open_workspace_db(&ws)
                .and_then(|conn| context::build_item_detail(&ws, &conn, id))
            {
                Ok(detail) => {
                    let body = serde_json::to_string(&detail)?;
                    write_response_with_opt_cookie(
                        &mut stream,
                        200,
                        "OK",
                        "application/json",
                        body.as_bytes(),
                        accept_gzip,
                        renew_cookie.as_deref(),
                    )
                }
                Err(e) => write_json_error(&mut stream, 404, &e.to_string()),
            }
        }
        "/api/context/discussion" => {
            let Some(kind) = parse_query_param(query, "kind").filter(|s| !s.trim().is_empty())
            else {
                return write_json_error(&mut stream, 400, "missing ?kind= parameter");
            };
            let Some(id) = parse_query_param(query, "id").filter(|s| !s.trim().is_empty()) else {
                return write_json_error(&mut stream, 400, "missing ?id= parameter");
            };
            let limit = parse_query_param(query, "limit")
                .and_then(|v| v.parse::<usize>().ok())
                .unwrap_or(100)
                .clamp(1, 200);
            let conn = match db::open_workspace_db(&ws) {
                Ok(c) => c,
                Err(e) => return write_json_error(&mut stream, 500, &e.to_string()),
            };
            match context::build_context_discussion(&ws, &conn, &kind, &id, limit) {
                Ok(resp) => {
                    let body = serde_json::to_string(&resp)?;
                    write_response_with_opt_cookie(
                        &mut stream,
                        200,
                        "OK",
                        "application/json",
                        body.as_bytes(),
                        accept_gzip,
                        renew_cookie.as_deref(),
                    )
                }
                Err((status, msg)) => write_json_error(&mut stream, status, &msg),
            }
        }
        "/api/summary" => {
            let Some(kind) = parse_query_param(query, "kind").filter(|s| !s.trim().is_empty()) else {
                return write_json_error(&mut stream, 400, "missing ?kind= parameter");
            };
            let Some(id) = parse_query_param(query, "id").filter(|s| !s.trim().is_empty()) else {
                return write_json_error(&mut stream, 400, "missing ?id= parameter");
            };
            match db::open_workspace_db(&ws)
                .and_then(|conn| summarizer::lookup_or_request_summary(&ws, &conn, &kind, &id))
            {
                Ok(summarizer::SummaryLookupOutcome::Ready(s)) => {
                    let mut obj = serde_json::json!({
                        "kind": s.entity_type,
                        "id": s.entity_id,
                        "short_title": s.short_title,
                        "summary": s.summary,
                        "bullets": s.bullets,
                        "tags": s.tags,
                        "next": s.next,
                        "source": s.source,
                        "model": s.model,
                        "generated_at": s.generated_at,
                        "updated_at": s.updated_at,
                        "source_hash": s.source_hash,
                        "stale": s.stale,
                    });
                    if let Some(v) = s.verdict {
                        if let Some(m) = obj.as_object_mut() {
                            m.insert("verdict".into(), serde_json::Value::String(v));
                        }
                    }
                    let body = obj.to_string();
                    write_response_with_opt_cookie(
                        &mut stream,
                        200,
                        "OK",
                        "application/json",
                        body.as_bytes(),
                        accept_gzip,
                        renew_cookie.as_deref(),
                    )
                }
                Ok(summarizer::SummaryLookupOutcome::Pending { kind, id, last_failure_at }) => {
                    let body = serde_json::json!({
                        "pending": true,
                        "kind": kind,
                        "id": id,
                        "last_failure_at": last_failure_at,
                    })
                    .to_string();
                    write_response_maybe_gzip(
                        &mut stream,
                        202,
                        "Accepted",
                        "application/json",
                        body.as_bytes(),
                        accept_gzip,
                    )
                }
                Ok(summarizer::SummaryLookupOutcome::Disabled { kind, id }) => {
                    let body = serde_json::json!({
                        "pending": false,
                        "kind": kind,
                        "id": id,
                        "summary": null,
                    })
                    .to_string();
                    write_response_maybe_gzip(
                        &mut stream,
                        200,
                        "OK",
                        "application/json",
                        body.as_bytes(),
                        accept_gzip,
                    )
                }
                Ok(summarizer::SummaryLookupOutcome::NotFound(msg)) => {
                    write_json_error(&mut stream, 404, &msg)
                }
                Ok(summarizer::SummaryLookupOutcome::BadRequest(msg)) => {
                    write_json_error(&mut stream, 400, &msg)
                }
                Err(e) => write_json_error(&mut stream, 500, &e.to_string()),
            }
        }
        "/api/search" => {
            let Some(q) = parse_query_param(query, "q").filter(|s| !s.trim().is_empty()) else {
                return write_json_error(&mut stream, 400, "missing ?q= parameter");
            };
            let peer = parse_query_param(query, "peer");
            let before = parse_query_param(query, "before");
            let limit = parse_query_param(query, "limit")
                .and_then(|v| v.parse::<usize>().ok())
                .unwrap_or(30)
                .clamp(1, 100);
            let kinds: Option<Vec<String>> = parse_query_param(query, "kinds").map(|csv| {
                csv.split(',')
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect()
            });
            let use_regex = parse_bool_param(query, "regex");
            match sessions::open_sessions_db(&ws).and_then(|sconn| {
                let resp = sessions::search_sessions(
                    &sconn,
                    &q,
                    peer.as_deref(),
                    before.as_deref(),
                    limit,
                    kinds.as_deref(),
                    use_regex,
                )?;
                Ok(serde_json::to_string(&resp)?)
            }) {
                Ok(body) => write_response_maybe_gzip(
                    &mut stream,
                    200,
                    "OK",
                    "application/json",
                    body.as_bytes(),
                    accept_gzip,
                ),
                Err(e) => {
                    let msg = e.to_string();
                    let status = if msg.starts_with(sessions::INVALID_CURSOR_PREFIX)
                        || msg.contains("invalid regex")
                        || msg.contains("cannot be empty")
                    {
                        400
                    } else {
                        500
                    };
                    write_json_error(&mut stream, status, msg.trim_start_matches(sessions::INVALID_CURSOR_PREFIX))
                }
            }
        }
        "/api/snapshot" | "/api/overview" => {
            serve_snapshot(&mut stream, &ws, &version, query, &if_none_match_hdr, accept_gzip, renew_cookie.as_deref())
        }
        "/api/series" => serve_series(&mut stream, &ws, &if_none_match_hdr, accept_gzip, renew_cookie.as_deref()),
        "/api/history" => match build_history_json(&ws, query) {
            Ok(body) => write_response_with_opt_cookie(
                &mut stream,
                200,
                "OK",
                "application/json",
                body.as_bytes(),
                accept_gzip,
                renew_cookie.as_deref(),
            ),
            Err((status, msg)) => write_json_error(&mut stream, status, &msg),
        },
        "/api/colab" => match db::open_workspace_db(&ws)
            .and_then(|conn| crate::colab::build_colab_overview(&ws, &conn))
            .and_then(|ov| Ok(serde_json::to_string(&ov)?))
        {
            Ok(body) => write_response_with_opt_cookie(
                &mut stream,
                200,
                "OK",
                "application/json",
                body.as_bytes(),
                accept_gzip,
                renew_cookie.as_deref(),
            ),
            Err(e) => write_json_error(&mut stream, 500, &e.to_string()),
        },
        "/api/panes" => serve_panes(&mut stream, &ws, query, &if_none_match_hdr, accept_gzip, renew_cookie.as_deref()),
        "/api/panes/stream" => {
            let (peers, form) = match pane_query(query) {
                Ok((Some(peers), form)) => (peers, form),
                Ok((None, _)) => return write_json_error(&mut stream, 400, "missing ?peers= parameter"),
                Err(msg) => return write_json_error(&mut stream, 400, msg),
            };
            handle_panes_sse_stream(&mut stream, &ws, &stop, &peers, form, renew_cookie.as_deref(), sse_auth.as_ref())
        }
        "/api/budget" => match build_budget_json(&ws) {
            Ok(body) => write_response_with_opt_cookie(
                &mut stream,
                200,
                "OK",
                "application/json",
                body.as_bytes(),
                accept_gzip,
                renew_cookie.as_deref(),
            ),
            Err(e) => write_json_error(&mut stream, 500, &e.to_string()),
        },
        "/api/replay" => {
            let hours = parse_query_param(query, "hours")
                .and_then(|v| v.parse::<f64>().ok())
                .unwrap_or(6.0)
                .clamp(0.25, 168.0);
            match build_replay_json(&ws, hours) {
                Ok(body) => write_response_with_opt_cookie(
                    &mut stream,
                    200,
                    "OK",
                    "application/json",
                    body.as_bytes(),
                    accept_gzip,
                    renew_cookie.as_deref(),
                ),
                Err(e) => write_json_error(&mut stream, 500, &e.to_string()),
            }
        }
        "/api/artifact" => {
            let Some(rel) = parse_query_param(query, "path") else {
                return write_json_error(&mut stream, 400, "missing ?path= parameter");
            };
            let raw = parse_bool_param(query, "raw");
            let media_req = MediaRequest {
                head: method == "HEAD",
                range: range_hdr.as_deref(),
                if_range: if_range_hdr.as_deref(),
                download: parse_bool_param(query, "download"),
            };
            serve_artifact(&mut stream, &ws, &rel, raw, &media_req, accept_gzip, renew_cookie.as_deref())
        }
        "/api/artifact-thumb" => {
            let Some(rel) = parse_query_param(query, "path") else {
                return write_json_error(&mut stream, 400, "missing ?path= parameter");
            };
            let Some(w) = artifact::artifact_thumb_width(parse_query_param(query, "w").as_deref()) else {
                return write_json_error(&mut stream, 400, "w must be 160 or 320");
            };
            serve_artifact_thumb(&mut stream, &ws, &rel, w, renew_cookie.as_deref())
        }
        "/api/job-log" => {
            let Some(id_s) = parse_query_param(query, "id") else {
                return write_json_error(&mut stream, 400, "missing ?id= parameter");
            };
            let lines = parse_query_param(query, "lines")
                .and_then(|v| v.parse::<usize>().ok())
                .unwrap_or(200)
                .clamp(10, 2000);
            serve_job_log(&mut stream, &ws, &id_s, lines, accept_gzip, renew_cookie.as_deref())
        }
        "/api/stream" => {
            let variant = snapshot_variant(query);
            let tick_mode = parse_bool_param(query, "hb");
            // Contract rev 4 §11 (#534): `panes=0` means this stream carries no console frames.
            let with_panes = parse_query_param(query, "panes").as_deref() != Some("0");
            handle_sse_stream(
                &mut stream,
                &ws,
                &stop,
                &version,
                variant,
                tick_mode,
                with_panes,
                renew_cookie.as_deref(),
                sse_auth.as_ref(),
            )
        }
        _ => write_response(&mut stream, 404, "Not Found", "text/plain", b"Not Found"),
    }
}

#[derive(Clone)]
enum SseStreamAuth {
    SessionHash(String),
    OperatorTokenHash(String),
}

#[allow(clippy::too_many_arguments)]
fn handle_session_route(
    stream: &mut TcpStream,
    ws: &Workspace,
    stop: &Arc<AtomicBool>,
    rest: &str,
    query: Option<&str>,
    accept_gzip: bool,
    renew_cookie: Option<&str>,
    sse_auth: Option<&SseStreamAuth>,
) -> Result<()> {
    let trimmed = rest.trim_matches('/');
    let mut segs = trimmed.split('/');
    let peer = segs.next().unwrap_or("");
    let sub = segs.next();
    if peer.is_empty() || segs.next().is_some() {
        return write_json_error(stream, 404, "unknown session endpoint");
    }
    if !ws.config.peers.contains_key(peer) {
        return write_json_error(stream, 404, &format!("unknown peer '{peer}'"));
    }

    match sub {
        None => {
            let before = parse_query_param(query, "before");
            let around = parse_query_param(query, "around");
            let agent = parse_query_param(query, "agent");
            let limit = parse_query_param(query, "limit")
                .and_then(|v| v.parse::<usize>().ok())
                .unwrap_or(40)
                .clamp(1, 200);
            let home = sessions::resolve_session_home();
            let state_conn = db::open_workspace_db(ws).ok();
            match sessions::open_sessions_db(ws).and_then(|mut sconn| {
                // Fast bounded non-blocking tail catch-up (<=512 KiB, <=50ms) so head is fresh without stalling
                let _ = sessions::index_peer_sessions(
                    ws,
                    state_conn.as_ref(),
                    &mut sconn,
                    peer,
                    &home,
                    Some(Duration::from_millis(50)),
                    sessions::HTTP_PASS_BYTE_CAP,
                );
                let page = sessions::query_session_page(
                    &sconn,
                    peer,
                    before.as_deref(),
                    around.as_deref(),
                    limit,
                    agent.as_deref(),
                )?;
                Ok(serde_json::to_string(&page)?)
            }) {
                Ok(body) => write_response_maybe_gzip(
                    stream,
                    200,
                    "OK",
                    "application/json",
                    body.as_bytes(),
                    accept_gzip,
                ),
                Err(e) => {
                    let msg = e.to_string();
                    let status = if msg.starts_with(sessions::INVALID_CURSOR_PREFIX) {
                        400
                    } else if msg.contains("not found") {
                        404
                    } else {
                        500
                    };
                    write_json_error(
                        stream,
                        status,
                        msg.trim_start_matches(sessions::INVALID_CURSOR_PREFIX),
                    )
                }
            }
        }
        Some("event") => {
            let Some(event_id) = parse_query_param(query, "id").filter(|s| !s.trim().is_empty()) else {
                return write_json_error(stream, 400, "missing ?id= parameter");
            };
            match sessions::open_sessions_db(ws)
                .and_then(|sconn| sessions::get_session_event_full(&sconn, peer, &event_id))
            {
                Ok(Some(ev)) => {
                    let body = serde_json::to_string(&ev)?;
                    write_response_maybe_gzip(
                        stream,
                        200,
                        "OK",
                        "application/json",
                        body.as_bytes(),
                        accept_gzip,
                    )
                }
                Ok(None) => write_json_error(stream, 404, &format!("session event '{event_id}' not found")),
                Err(e) => write_json_error(stream, 500, &e.to_string()),
            }
        }
        Some("stream") => {
            let after = parse_query_param(query, "after");
            handle_session_sse_stream(
                stream,
                ws,
                stop,
                peer,
                after.as_deref(),
                renew_cookie,
                sse_auth,
            )
        }
        Some(_) => write_json_error(stream, 404, "unknown session endpoint"),
    }
}

/// Review #38 I2 + Review #43 N4: Re-check session cookie revocation AND operator-token rotation
/// for open SSE streams (fail closed if revoked, rotated, or unreadable).
fn sse_session_still_active(ws: &Workspace, sse_auth: Option<&SseStreamAuth>) -> bool {
    let Some(auth_kind) = sse_auth else {
        return false;
    };
    let Ok(keys) = push::ensure_operator_keys(ws) else {
        return false;
    };
    match auth_kind {
        SseStreamAuth::OperatorTokenHash(presented_hash) => {
            let cur_hash = auth::sha256_hex(keys.operator_token.as_bytes());
            auth::ct_eq(presented_hash.as_bytes(), cur_hash.as_bytes())
        }
        SseStreamAuth::SessionHash(sh) => {
            let Ok(conn) = db::open_workspace_db(ws) else {
                return false;
            };
            auth::is_session_hash_active(&conn, &keys, sh)
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn handle_session_sse_stream(
    stream: &mut TcpStream,
    ws: &Workspace,
    stop: &Arc<AtomicBool>,
    peer: &str,
    after: Option<&str>,
    renew_cookie: Option<&str>,
    sse_auth: Option<&SseStreamAuth>,
) -> Result<()> {
    let home = sessions::resolve_session_home();
    let mut last_rowid = {
        let state_conn = db::open_workspace_db(ws).ok();
        let mut sconn = sessions::open_sessions_db(ws)?;
        let _ = sessions::index_peer_sessions(
            ws,
            state_conn.as_ref(),
            &mut sconn,
            peer,
            &home,
            Some(Duration::from_millis(50)),
            sessions::HTTP_PASS_BYTE_CAP,
        );
        match sessions::resolve_stream_start_rowid(&sconn, peer, after) {
            Ok(rid) => rid,
            Err(e) => {
                let msg = e.to_string();
                let status = if msg.starts_with(sessions::INVALID_CURSOR_PREFIX) {
                    400
                } else {
                    500
                };
                return write_json_error(
                    stream,
                    status,
                    msg.trim_start_matches(sessions::INVALID_CURSOR_PREFIX),
                );
            }
        }
    };

    let _ = stream.set_write_timeout(Some(Duration::from_secs(10)));
    let cookie_line = renew_cookie
        .map(|c| format!("Set-Cookie: {c}\r\n"))
        .unwrap_or_default();
    let headers = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\n{cookie_line}Connection: keep-alive\r\n\r\n"
    );
    stream.write_all(headers.as_bytes())?;
    stream.flush()?;

    let mut ticks = 0u64;
    while !stop.load(Ordering::Relaxed) {
        if !sse_session_still_active(ws, sse_auth) {
            break;
        }
        let mut emitted = false;
        if let Ok(mut sconn) = sessions::open_sessions_db(ws) {
            let state_conn = db::open_workspace_db(ws).ok();
            let _ = sessions::index_peer_sessions(
                ws,
                state_conn.as_ref(),
                &mut sconn,
                peer,
                &home,
                Some(Duration::from_millis(50)),
                sessions::HTTP_PASS_BYTE_CAP,
            );
            if let Ok(events) = sessions::query_events_after_rowid(&sconn, peer, last_rowid, 100) {
                for (rowid, ev) in events {
                    if !sse_session_still_active(ws, sse_auth) {
                        return Ok(());
                    }
                    last_rowid = rowid;
                    if let Ok(json) = serde_json::to_string(&ev) {
                        let frame = format!("event: session\ndata: {json}\n\n");
                        if stream.write_all(frame.as_bytes()).is_err() || stream.flush().is_err() {
                            return Ok(());
                        }
                        emitted = true;
                    }
                }
            }
        }
        if !emitted && ticks % 6 == 0 {
            if !sse_session_still_active(ws, sse_auth) {
                break;
            }
            if stream.write_all(b": keepalive\n\n").is_err() || stream.flush().is_err() {
                break;
            }
        }
        ticks += 1;
        thread::sleep(Duration::from_millis(700));
    }
    Ok(())
}

/// What a stream last read the shared build for: the server version, the change fingerprint and the newest saved
/// edit, and whether a read is still owed. The marks advance only when the build was read; a failed read leaves one
/// owed, whatever called for it (a moved mark, new chat or the first pass), so it is tried again on the next pass
/// instead of using up the change (#543, reviews #1495 finding 7 and #1510 finding 1).
#[derive(Default)]
struct StreamMarks {
    ver: u64,
    fingerprint: String,
    edit: u64,
    owed: bool,
}

impl StreamMarks {
    /// Is a read due: did anything the shared build depends on move since the stream last read it, or did the last
    /// read fail?
    fn due(&self, (ver, fingerprint, edit): (u64, &str, u64)) -> bool {
        self.owed || ver != self.ver || fingerprint != self.fingerprint || edit != self.edit
    }

    /// Read the build for `cur`; the marks move to `cur` only if it succeeds, else a read stays owed.
    fn look<T>(&mut self, (ver, fingerprint, edit): (u64, &str, u64), build: impl FnOnce() -> Result<T>) -> Option<T> {
        let Ok(got) = build() else {
            self.owed = true;
            return None;
        };
        *self = StreamMarks { ver, fingerprint: fingerprint.to_string(), edit, owed: false };
        Some(got)
    }
}

#[allow(clippy::too_many_arguments)]
fn handle_sse_stream(
    stream: &mut TcpStream,
    ws: &Workspace,
    stop: &Arc<AtomicBool>,
    version: &Arc<AtomicU64>,
    variant: snapshot_hub::Variant,
    tick_mode: bool,
    with_panes: bool,
    renew_cookie: Option<&str>,
    sse_auth: Option<&SseStreamAuth>,
) -> Result<()> {
    let _ = stream.set_write_timeout(Some(Duration::from_secs(10)));
    let cookie_line = renew_cookie
        .map(|c| format!("Set-Cookie: {c}\r\n"))
        .unwrap_or_default();
    let headers = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\n{cookie_line}Connection: keep-alive\r\n\r\n"
    );
    stream.write_all(headers.as_bytes())?;
    stream.flush()?;

    let mut marks = StreamMarks::default();
    let mut fingerprint = String::new();
    let hub = snapshot_hub::hub_for(&ws.db_path, version);
    // The published hash this stream sent last (contract §1: the next tick's `base_hash`).
    let mut last_sent_hash: Option<String> = None;
    let mut last_pane_hash: Option<String> = None;
    let mut last_pane_updated_at: Option<BTreeMap<String, String>> = None;
    let mut last_chat_msg_id: i64 = db::open_workspace_db(ws)
        .ok()
        .and_then(|c| {
            c.query_row(
                "SELECT COALESCE(MAX(id), 0) FROM messages WHERE from_peer IN ('operator', 'system') OR to_peer = 'operator'",
                [],
                |r| r.get(0),
            )
            .ok()
        })
        .unwrap_or(0);
    let mut ticks = 0u64;

    while !stop.load(Ordering::Relaxed) {
        if !sse_session_still_active(ws, sse_auth) {
            break;
        }
        let mut chat_changed = false;
        if let Ok(conn) = db::open_workspace_db(ws) {
            fingerprint = change_fingerprint(&conn);
            let batch = conn
                .prepare(
                    "SELECT id, thread_id, from_peer, to_peer, kind, priority, subject, body,
                            item_id, tier_hint, artifact_path, created_at, read_at, acked_at,
                            delivered_at, reply_to, attachments_json, context_refs_json, client_id
                     FROM messages
                     WHERE (from_peer IN ('operator', 'system') OR to_peer = 'operator') AND id > ?1
                     ORDER BY id ASC LIMIT 20",
                )
                .ok()
                .and_then(|mut stmt| {
                    stmt.query_map(params![last_chat_msg_id], |r| {
                        Ok((
                            r.get::<_, i64>(0)?,
                            r.get::<_, String>(2)?,
                            r.get::<_, String>(3)?,
                            r.get::<_, String>(4)?,
                            r.get::<_, String>(5)?,
                            r.get::<_, String>(6)?,
                            r.get::<_, String>(7)?,
                            r.get::<_, Option<i64>>(8)?,
                            r.get::<_, Option<String>>(10)?,
                            r.get::<_, String>(11)?,
                            r.get::<_, Option<String>>(12)?,
                            r.get::<_, Option<String>>(14)?,
                            r.get::<_, Option<i64>>(15)?,
                            r.get::<_, Option<String>>(16)?,
                            r.get::<_, Option<String>>(17)?,
                            r.get::<_, Option<String>>(18)?,
                        ))
                    })
                    .ok()
                    .map(|rows| rows.flatten().collect::<Vec<_>>())
                })
                .unwrap_or_default();
            for r in batch {
                if !sse_session_still_active(ws, sse_auth) {
                    return Ok(());
                }
                let (
                    id,
                    from,
                    to,
                    kind,
                    priority,
                    subject,
                    body,
                    item_id,
                    artifact_path,
                    created_at,
                    read_at,
                    delivered_at,
                    reply_to,
                    attachments_json,
                    context_refs_json,
                    client_id,
                ) = r;
                let system = operator::is_system_message(&from, client_id.as_deref());
                last_chat_msg_id = last_chat_msg_id.max(id);
                chat_changed = true;
                let peer = if from == "operator" || from == crate::mail::SYSTEM_SENDER { to.clone() } else { from.clone() };
                let att_ids = artifact::parse_attachment_ids_json(attachments_json.as_deref());
                let attachments = artifact::load_attachments_by_ids(&conn, &att_ids);
                let context_refs =
                    context::hydrate_context_refs_json(&conn, context_refs_json.as_deref());
                let chat_ev = serde_json::json!({
                    "peer": peer,
                    "message": {
                        "id": id,
                        "from": from,
                        "to": to,
                        "kind": kind,
                        "priority": priority,
                        "subject": subject,
                        "body": body,
                        "created_at": created_at,
                        "delivered_at": delivered_at,
                        "read_at": read_at,
                        "item_id": item_id,
                        "ask_id": null,
                        "artifact_path": artifact_path,
                        "reply_to": reply_to,
                        "system": system,
                        "attachments": attachments,
                        "context_refs": context_refs,
                    }
                });
                let frame = format!("event: chat\ndata: {}\n\n", chat_ev);
                if stream.write_all(frame.as_bytes()).is_err() || stream.flush().is_err() {
                    return Ok(());
                }
            }
        }

        let cur_ver = version.load(Ordering::Relaxed);
        let cur_edit = LAST_EDIT_SNAPSHOT_N.load(Ordering::SeqCst);
        // A version bump (collector pass or saved edit), a saved edit's snapshot id, or a write to chat, mail, events,
        // items, merges, reviews or asks (the fingerprint) all mean: look at the shared build now.
        let cur = (cur_ver, fingerprint.as_str(), cur_edit);
        if marks.due(cur) || chat_changed || ticks == 0 {
            if !sse_session_still_active(ws, sse_auth) {
                break;
            }
            let looked = marks.look(cur, || shared_snapshot(ws, version, variant));
            if looked.is_none() && ticks % 5 == 0 {
                // The build failed: it is tried again on the next pass; keep the connection alive meanwhile.
                if stream.write_all(b": keepalive\n\n").is_err() || stream.flush().is_err() {
                    break;
                }
            }
            if let Some((_, built)) = looked {
                let frame = if tick_mode {
                    // Contract §1: a small change notice; the page fetches what it needs (with `since=`).
                    let changed = match last_sent_hash.as_deref() {
                        None => None,
                        Some(base) if base == built.hash => Some(Vec::new()),
                        Some(base) => hub.changes_since(variant, base, &built).map(|ch| {
                            let mut c = ch.changed;
                            c.extend(ch.removed);
                            c
                        }),
                    };
                    let tick_ev = serde_json::json!({
                        "server_time": now_iso(),
                        "snapshot_hash": built.hash,
                        "snapshot_id": built.snapshot_id,
                        "rev": built.rev,
                        "base_hash": last_sent_hash,
                        "changed": changed,
                    });
                    format!("event: tick\ndata: {tick_ev}\n\n")
                } else {
                    // Legacy streams (no `hb=1`) keep getting the whole snapshot on every pass.
                    format!("event: snapshot\ndata: {}\n\n", built.body())
                };
                last_sent_hash = Some(built.hash.clone());
                if stream.write_all(frame.as_bytes()).is_err() || stream.flush().is_err() {
                    break;
                }
            }
            let pane_delta = if with_panes {
                poll_panes_delta(ws, last_pane_hash.as_deref(), last_pane_updated_at.as_ref()).ok()
            } else {
                None // `panes=0`: the pane rows are not even read
            };
            if let Some(delta) = pane_delta {
                match delta {
                    PanesDelta::Unchanged => {}
                    PanesDelta::MetaOnly {
                        updated_at,
                        redaction_rev,
                    } => {
                        if !sse_session_still_active(ws, sse_auth) {
                            break;
                        }
                        let meta = serde_json::json!({
                            "updated_at": &updated_at,
                            "redaction_rev": redaction_rev,
                        });
                        last_pane_updated_at = Some(updated_at);
                        let frame = format!("event: panes_meta\ndata: {meta}\n\n");
                        if stream.write_all(frame.as_bytes()).is_err() || stream.flush().is_err() {
                            break;
                        }
                    }
                    PanesDelta::Full {
                        fingerprint,
                        updated_at,
                        json,
                    } => {
                        if !sse_session_still_active(ws, sse_auth) {
                            break;
                        }
                        last_pane_hash = Some(fingerprint);
                        last_pane_updated_at = Some(updated_at);
                        let frame = format!("event: panes\ndata: {json}\n\n");
                        if stream.write_all(frame.as_bytes()).is_err() || stream.flush().is_err() {
                            break;
                        }
                    }
                }
            }
        } else if ticks % 5 == 0 {
            if !sse_session_still_active(ws, sse_auth) {
                break;
            }
            if stream.write_all(b": keepalive\n\n").is_err() || stream.flush().is_err() {
                break;
            }
        }
        ticks += 1;
        thread::sleep(Duration::from_millis(1200));
    }
    Ok(())
}

/// Item #123: raw job files (see `jobs::is_raw_job_file_rel`) are refused, before and after following links.
const RAW_JOB_FILE_REFUSAL: &str =
    "raw job logs, scripts, and unit files are not served via /api/artifact; open the job page instead";

/// The file a `?path=` under work/data names, after every check `/api/artifact` makes: no private OCR diagnostics and
/// no raw job files (by name, and again by where the path leads once links are followed), nothing outside the
/// artifact store, and only a real file. `/api/artifact-thumb` uses the same checks.
fn resolve_served_artifact(ws: &Workspace, rel_raw: &str) -> std::result::Result<(String, std::path::PathBuf), (u16, &'static str)> {
    const PRIVATE_OCR: &str = "private OCR diagnostic files are never served via /api/artifact";
    const OUTSIDE: &str = "path outside artifacts directory forbidden";
    let rel = url_decode(rel_raw);
    if crate::ocr::is_private_ocr_diag_rel(&rel) {
        return Err((403, PRIVATE_OCR));
    }
    if jobs::is_raw_job_file_rel(&rel) {
        return Err((403, RAW_JOB_FILE_REFUSAL));
    }
    if rel.contains("..") || rel.starts_with('/') {
        return Err((403, OUTSIDE));
    }
    let candidate = if rel.starts_with("data/") {
        ws.work_dir.join(&rel)
    } else {
        ws.data_dir.join(&rel)
    };
    let Ok(base) = ws.data_dir.canonicalize() else {
        return Err((404, "artifacts directory not initialized"));
    };
    let Ok(resolved) = candidate.canonicalize() else {
        return Err((404, "artifact not found"));
    };
    if crate::ocr::is_private_ocr_diag_path(ws, &resolved) {
        return Err((403, PRIVATE_OCR));
    }
    if jobs::is_raw_job_file_path(ws, &resolved) {
        return Err((403, RAW_JOB_FILE_REFUSAL));
    }
    if !resolved.starts_with(&base) || !resolved.is_file() {
        return Err((403, OUTSIDE));
    }
    Ok((rel, resolved))
}

/// `GET /api/artifact-thumb?path=<under work/data>&w=160|320`: a small PNG of an image artifact.
/// The answer is `no-store`, like every other artifact and attachment answer: nothing readable stays in a browser
/// that is later signed out. Repeats are fast because finished previews are kept, bounded, in this process.
/// Two previews are made at a time; a request beyond that waits here for its turn (bounded in time and in number,
/// see `artifact::ThumbGate`), so the page uses plain `<img>` tags and the browser's own connection limit.
fn serve_artifact_thumb(
    stream: &mut TcpStream,
    ws: &Workspace,
    rel_raw: &str,
    w: u32,
    renew_cookie: Option<&str>,
) -> Result<()> {
    let resolved = match resolve_served_artifact(ws, rel_raw) {
        Ok((_, path)) => path,
        Err((status, msg)) => return write_json_error(stream, status, msg),
    };
    let bytes = match artifact::build_artifact_thumb(&resolved, w) {
        Ok(b) => b,
        Err(e) if e.status == 503 => {
            let body = serde_json::json!({ "error": e.message }).to_string();
            let header = format!(
                "HTTP/1.1 503 Service Unavailable\r\nContent-Type: application/json\r\nContent-Length: {}\r\nRetry-After: 1\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n",
                body.len()
            );
            stream.write_all(header.as_bytes())?;
            stream.write_all(body.as_bytes())?;
            stream.flush()?;
            return Ok(());
        }
        Err(e) => return write_json_error(stream, e.status, e.message),
    };
    let cookie_line = renew_cookie.map(|c| format!("Set-Cookie: {c}\r\n")).unwrap_or_default();
    let header = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: image/png\r\nContent-Length: {}\r\nContent-Disposition: inline\r\nX-Content-Type-Options: nosniff\r\nCache-Control: no-store\r\n{cookie_line}Connection: close\r\n\r\n",
        bytes.len()
    );
    stream.write_all(header.as_bytes())?;
    stream.write_all(&bytes)?;
    stream.flush()?;
    Ok(())
}

/// What of a request matters to a media answer (#1643).
struct MediaRequest<'a> {
    head: bool,
    range: Option<&'a str>,
    if_range: Option<&'a str>,
    /// `&download=1`: `Content-Disposition: attachment`, for the page's Download link.
    download: bool,
}

/// How long one write of a media answer may wait for the client to take it. A paused player stops reading; its
/// connection is dropped after this, and the player asks again with a `Range` when it goes on.
const MEDIA_WRITE_TIMEOUT: Duration = Duration::from_secs(30);

/// `GET|HEAD /api/artifact?path=…&raw=1` for a video or audio file (#1643): the whole file (200), one byte range
/// (206), or 416, read and sent in pieces so that no file is ever held in memory. iOS Safari plays nothing without
/// byte ranges, and starts with `bytes=0-1`. No lock is held and no database is open while this runs, and each
/// connection has its own thread, so any number of range requests wait on nobody but their own client.
fn serve_media(
    stream: &mut TcpStream,
    resolved: &std::path::Path,
    mt: &media::MediaType,
    req: &MediaRequest,
    renew_cookie: Option<&str>,
) -> Result<()> {
    let mut file = std::fs::File::open(resolved)?;
    let meta = file.metadata()?;
    let size = meta.len();
    let cookie_line = renew_cookie.map(|c| format!("Set-Cookie: {c}\r\n")).unwrap_or_default();
    let _ = stream.set_write_timeout(Some(MEDIA_WRITE_TIMEOUT));
    if size > media::MAX_MEDIA_BYTES {
        let body = serde_json::json!({
            "error": format!(
                "media artifact is {size} bytes; the dashboard plays and downloads at most {} MiB",
                media::MAX_MEDIA_BYTES / (1024 * 1024)
            ),
            "size_bytes": size,
            "max_bytes": media::MAX_MEDIA_BYTES,
        })
        .to_string();
        let header = format!(
            "HTTP/1.1 413 Payload Too Large\r\nContent-Type: application/json\r\nContent-Length: {}\r\nCache-Control: no-store\r\n{cookie_line}Connection: close\r\n\r\n",
            body.len()
        );
        stream.write_all(header.as_bytes())?;
        if !req.head {
            stream.write_all(body.as_bytes())?;
        }
        stream.flush()?;
        return Ok(());
    }
    let etag = media::etag_for(size, meta.modified().ok());
    // A range is only good for the file the client first saw: with another validator, the whole file is sent.
    // The date form of If-Range is never equal to the ETag, so it is deliberately answered with the whole file too.
    let range = match req.if_range {
        Some(seen) if seen.trim() != etag => media::RangeOutcome::Whole,
        _ => media::resolve_range(req.range, size),
    };
    let disposition = if req.download { "attachment" } else { "inline" };
    let common = format!(
        "Accept-Ranges: bytes\r\nETag: {etag}\r\nContent-Disposition: {disposition}; filename=\"{}\"\r\nX-Content-Type-Options: nosniff\r\nCache-Control: no-store\r\n{cookie_line}Connection: close\r\n\r\n",
        media::safe_download_name(resolved)
    );
    let (start, len) = match range {
        media::RangeOutcome::Unsatisfiable => {
            let header = format!(
                "HTTP/1.1 416 Range Not Satisfiable\r\nContent-Range: bytes */{size}\r\nContent-Length: 0\r\n{common}"
            );
            stream.write_all(header.as_bytes())?;
            stream.flush()?;
            return Ok(());
        }
        media::RangeOutcome::Whole => {
            let header = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: {}\r\nContent-Length: {size}\r\n{common}",
                mt.content_type
            );
            stream.write_all(header.as_bytes())?;
            (0, size)
        }
        media::RangeOutcome::Partial { start, end } => {
            let len = end - start + 1;
            let header = format!(
                "HTTP/1.1 206 Partial Content\r\nContent-Type: {}\r\nContent-Range: bytes {start}-{end}/{size}\r\nContent-Length: {len}\r\n{common}",
                mt.content_type
            );
            stream.write_all(header.as_bytes())?;
            (start, len)
        }
    };
    if req.head || len == 0 {
        stream.flush()?;
        return Ok(());
    }
    if start > 0 {
        file.seek(std::io::SeekFrom::Start(start))?;
    }
    let mut left = len;
    let mut buf = vec![0u8; media::STREAM_CHUNK_BYTES.min(len as usize)];
    while left > 0 {
        let want = buf.len().min(usize::try_from(left).unwrap_or(usize::MAX));
        let n = file.read(&mut buf[..want])?;
        if n == 0 {
            break; // the file became shorter: the connection closes before Content-Length, which the client sees
        }
        // A player that seeks or closes drops its connection in the middle of an answer: that is not an error.
        if stream.write_all(&buf[..n]).is_err() {
            return Ok(());
        }
        left -= n as u64;
    }
    let _ = stream.flush();
    Ok(())
}

fn serve_artifact(
    stream: &mut TcpStream,
    ws: &Workspace,
    rel_raw: &str,
    raw_mode: bool,
    media_req: &MediaRequest,
    accept_gzip: bool,
    renew_cookie: Option<&str>,
) -> Result<()> {
    let (rel, resolved) = match resolve_served_artifact(ws, rel_raw) {
        Ok(found) => found,
        Err((status, msg)) => return write_json_error(stream, status, msg),
    };
    // The type comes from the name of the file the path leads to, as for images: a link named .txt to an .mp4 is an
    // .mp4, and a link named .mp4 to anything else is not media.
    let media_type = media::media_type_for_path(&resolved);
    if raw_mode {
        // §1.2 (`artifact.raw`): ONLY safe raster images, and (#1643, `artifact.media`) the video and audio types of
        // `media::media_type_for_ext`, may be served raw; NEVER svg/html/scripts!
        if let Some(mt) = media_type {
            return serve_media(stream, &resolved, &mt, media_req, renew_cookie);
        }
        let ext = resolved
            .extension()
            .and_then(|e| e.to_str())
            .map(|e| e.to_ascii_lowercase())
            .unwrap_or_default();
        let content_type = match ext.as_str() {
            "png" => "image/png",
            "jpg" | "jpeg" => "image/jpeg",
            "gif" => "image/gif",
            "webp" => "image/webp",
            _ => {
                return write_auth_error(
                    stream,
                    &auth::AuthError::new(
                        400,
                        "bad_request",
                        "only raster images (png, jpg, gif, webp) and video or audio (mp4, m4v, webm, m4a, mp3, wav, ogg) may be served with raw=1",
                    ),
                );
            }
        };
        let meta = std::fs::metadata(&resolved)?;
        if meta.len() > 16 * 1024 * 1024 {
            return write_json_error(stream, 413, "image artifact exceeds 16 MiB raw limit");
        }
        let bytes = std::fs::read(&resolved)?;
        let cookie_line = renew_cookie
            .map(|c| format!("Set-Cookie: {c}\r\n"))
            .unwrap_or_default();
        let header = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nContent-Disposition: inline\r\nX-Content-Type-Options: nosniff\r\nCache-Control: no-store\r\n{cookie_line}Connection: close\r\n\r\n",
            bytes.len()
        );
        stream.write_all(header.as_bytes())?;
        stream.write_all(&bytes)?;
        stream.flush()?;
        return Ok(());
    }
    // Only the head is read, whatever the file's size. A binary file (#1643) has no text to show: it is named as
    // binary and its bytes are not turned into lossy text.
    const MAX_TEXT_BYTES: u64 = 512 * 1024;
    let size = std::fs::metadata(&resolved)?.len();
    let mut head = Vec::new();
    std::fs::File::open(&resolved)?.take(MAX_TEXT_BYTES).read_to_end(&mut head)?;
    let binary = media_type.is_some() || summarizer::is_binary_artifact_ext(&resolved) || media::looks_binary(&head);
    let mut payload = serde_json::json!({
        "rel_path": rel,
        "size_bytes": size,
        "truncated": !binary && size > MAX_TEXT_BYTES,
        "binary": binary,
        "content": if binary { String::new() } else { String::from_utf8_lossy(&head).to_string() },
    });
    if let Some(mt) = media_type {
        let probe = media::probe_path(&resolved);
        payload["media"] = serde_json::json!({
            "kind": mt.kind.as_str(),
            "content_type": mt.content_type,
            "playable": size <= media::MAX_MEDIA_BYTES,
            "max_bytes": media::MAX_MEDIA_BYTES,
            "duration_ms": probe.duration_ms,
            "width": probe.width,
            "height": probe.height,
        });
    }
    let payload = payload.to_string();
    write_response_with_opt_cookie(
        stream,
        200,
        "OK",
        "application/json",
        payload.as_bytes(),
        accept_gzip,
        renew_cookie,
    )
}

fn serve_job_log(
    stream: &mut TcpStream,
    ws: &Workspace,
    id_s: &str,
    lines: usize,
    accept_gzip: bool,
    renew_cookie: Option<&str>,
) -> Result<()> {
    let conn = db::open_workspace_db(ws)?;
    let job = match jobs::resolve_job(&conn, id_s) {
        Ok(j) => j,
        Err(e) => return write_json_error(stream, 404, &e.to_string()),
    };
    let raw_content = jobs::read_job_logs_for_api(ws, &job, lines)
        .unwrap_or_else(|e| format!("(failed reading log: {e})"));
    let content = redact_then_cut_job_log(ws, &raw_content, lines);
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
    write_response_with_opt_cookie(
        stream,
        200,
        "OK",
        "application/json",
        payload.as_bytes(),
        accept_gzip,
        renew_cookie,
    )
}

/// Item #123: the log was read with `jobs::API_JOB_LOG_OVERLAP_LINES` extra lines above the `lines` asked for.
/// Redact all of it first, so a secret that starts above the cut is seen whole, then keep the last `lines`.
fn redact_then_cut_job_log(ws: &Workspace, raw: &str, lines: usize) -> String {
    let redacted = sessions::redact_secrets_for_workspace(ws, raw);
    let all: Vec<&str> = redacted.lines().collect();
    all[all.len().saturating_sub(lines)..].join("\n")
}

fn build_peer_detail_json(ws: &Workspace, peer_id: &str) -> Result<String> {
    let conn = db::open_workspace_db(ws)?;
    let literals = sessions::collect_known_secret_literals(ws);
    let mut peer_mail = mail::list_all_mail(&conn, Some(peer_id), None, 30)?;
    for m in &mut peer_mail {
        m.body = sessions::redact_secrets_with_literals(&m.body, &literals);
    }
    let mut peer_subagents = usage::list_peer_subagents(&conn, peer_id, 20)?;
    for s in &mut peer_subagents {
        s.brief = sessions::redact_secrets_with_literals(&s.brief, &literals);
    }
    let mut all_peer_jobs = jobs::list_jobs_raw(&conn, true, Some(peer_id), None)?;
    jobs::enrich_jobs_from_db(&conn, &mut all_peer_jobs);
    let mut peer_jobs = Vec::new();
    let mut finished_added = 0usize;
    for mut j in all_peer_jobs {
        j.command = sessions::redact_secrets_with_literals(&j.command, &literals);
        if j.status == "running" || j.status == "queued" {
            peer_jobs.push(j);
        } else if finished_added < 20 {
            peer_jobs.push(j);
            finished_added += 1;
        }
    }
    Ok(serde_json::to_string(&serde_json::json!({
        "peer": peer_id,
        "mail": peer_mail,
        "subagents": peer_subagents,
        "jobs": peer_jobs,
    }))?)
}

fn slim_truncate_field(obj: &mut serde_json::Map<String, serde_json::Value>, field: &str, max_chars: usize) {
    let should_cut = obj
        .get(field)
        .and_then(|v| v.as_str())
        .map(|s| s.chars().count() > max_chars)
        .unwrap_or(false);
    if should_cut {
        if let Some(s) = obj.get(field).and_then(|v| v.as_str()) {
            let cut: String = s.chars().take(max_chars).collect();
            obj.insert(field.to_string(), serde_json::Value::String(cut));
            obj.insert(format!("{field}_truncated"), serde_json::Value::Bool(true));
        }
    }
}

fn apply_slim_transform(payload: &mut serde_json::Value, include_series: bool) {
    let Some(root) = payload.as_object_mut() else {
        return;
    };
    if let Some(subs) = root.get_mut("subagents").and_then(|v| v.as_array_mut()) {
        for s in subs {
            if let Some(obj) = s.as_object_mut() {
                slim_truncate_field(obj, "brief", 300);
            }
        }
    }
    if let Some(mails) = root.get_mut("mail").and_then(|v| v.as_array_mut()) {
        for m in mails {
            if let Some(obj) = m.as_object_mut() {
                slim_truncate_field(obj, "body", 300);
            }
        }
    }
    if let Some(items) = root.get_mut("items").and_then(|v| v.as_array_mut()) {
        for it in items {
            if let Some(obj) = it.as_object_mut() {
                slim_truncate_field(obj, "body", 300);
            }
        }
    }
    if let Some(jobs_arr) = root.get_mut("jobs").and_then(|v| v.as_array_mut()) {
        for j in jobs_arr {
            if let Some(obj) = j.as_object_mut() {
                slim_truncate_field(obj, "command", 300);
            }
        }
    }
    if !include_series {
        root.remove("gpu_series");
        root.remove("gpu_history_series");
        root.remove("token_series");
    }
}

pub fn build_snapshot_json(ws: &Workspace) -> Result<String> {
    build_snapshot_json_opts(ws, false, true)
}

/// One snapshot variant, built fresh (no shared build); for tests and measurement tools.
pub fn build_snapshot_json_variant(ws: &Workspace, variant: snapshot_hub::Variant) -> Result<String> {
    let (payload, _, _) = build_snapshot_variant(ws, variant)?;
    Ok(serde_json::to_string(&payload)?)
}

pub fn build_snapshot_json_opts(ws: &Workspace, slim: bool, include_series: bool) -> Result<String> {
    let (payload, _, _) = build_snapshot_value_opts(ws, slim, include_series)?;
    Ok(serde_json::to_string(&payload)?)
}

fn hash_snapshot_value<H: Hasher>(v: &serde_json::Value, section: Option<&str>, h: &mut H) {
    match v {
        serde_json::Value::Null => 0u8.hash(h),
        serde_json::Value::Bool(b) => {
            1u8.hash(h);
            b.hash(h);
        }
        serde_json::Value::Number(n) => {
            2u8.hash(h);
            n.to_string().hash(h);
        }
        serde_json::Value::String(s) => {
            3u8.hash(h);
            s.len().hash(h);
            s.hash(h);
        }
        serde_json::Value::Array(arr) => {
            4u8.hash(h);
            arr.len().hash(h);
            for item in arr {
                hash_snapshot_value(item, section, h);
            }
        }
        serde_json::Value::Object(map) => {
            5u8.hash(h);
            for (k, val) in map {
                // Skip pure wall-clock and self-referential hash fields, and the build's ID.
                if section.is_none() && (k == "server_time" || k == "snapshot_hash" || k == "snapshot_id") {
                    continue;
                }
                if section == Some("budget") && k == "generated_at" {
                    continue;
                }
                k.len().hash(h);
                k.hash(h);
                if section == Some("peers") && k == "oldest_unacked_age_secs" {
                    if let Some(secs) = val.as_i64() {
                        // Dashboard alerts strictly when oldest_unacked_age_secs > 900 (displayed in whole minutes).
                        let bucket = if secs > 900 { (1u8, secs / 60) } else { (0u8, 0i64) };
                        bucket.hash(h);
                        continue;
                    }
                }
                if section == Some("ocr") && k == "remaining_secs" {
                    if let Some(secs) = val.as_i64() {
                        (secs / 15).hash(h);
                        continue;
                    }
                }
                if section == Some("colab") && k == "age_secs" {
                    if let Some(secs) = val.as_i64() {
                        (secs / 60).hash(h);
                        continue;
                    }
                }
                let child_section = if section.is_none() { Some(k.as_str()) } else { section };
                hash_snapshot_value(val, child_section, h);
            }
            0xffu8.hash(h);
        }
    }
}

pub fn snapshot_content_hash(payload: &serde_json::Value) -> u64 {
    let mut h = DefaultHasher::new();
    hash_snapshot_value(payload, None, &mut h);
    h.finish()
}

/// `"<run>:<n>"`, kept only in memory: `run` is random for each process, and `n` counts up. A build takes one before
/// its first read, and a saved edit takes one after its commit. So in one run, a build with a higher `n` has that edit.
/// Saved edits call this. A shared build (`snapshot_hub`) that started before an edit took its number is never reused
/// after it, so a page that applied the edit's `snapshot_id` never gets an older build back.
fn next_snapshot_id() -> String {
    let (id, n) = take_snapshot_number();
    LAST_EDIT_SNAPSHOT_N.fetch_max(n, Ordering::SeqCst);
    id
}

static LAST_EDIT_SNAPSHOT_N: AtomicU64 = AtomicU64::new(0);

fn take_snapshot_number() -> (String, u64) {
    static RUN: OnceLock<String> = OnceLock::new();
    static NEXT: AtomicU64 = AtomicU64::new(1);
    let run = RUN.get_or_init(|| uuid::Uuid::new_v4().simple().to_string()[..12].to_string());
    let n = NEXT.fetch_add(1, Ordering::SeqCst);
    (format!("{run}:{n}"), n)
}

fn build_snapshot_value_opts(
    ws: &Workspace,
    slim: bool,
    include_series: bool,
) -> Result<(serde_json::Value, String, String)> {
    build_snapshot_variant(ws, snapshot_hub::Variant { slim, series: include_series, bounded: false })
}

/// Closed item statuses, and finished merge statuses, for the bounded snapshot and `/api/history` (#528).
const CLOSED_ITEM_STATUSES: [&str; 2] = ["done", "cancelled"];
const FINISHED_MERGE_STATUSES: [&str; 2] = ["merged", "rejected"];
/// How many closed items and finished merges a bounded snapshot keeps (newest first).
const BOUNDED_CLOSED_ITEMS: usize = 50;
const BOUNDED_FINISHED_MERGES: usize = 30;

/// `/api/history` cursor: `<updated_at>~<id>` of the last row already sent.
fn history_cursor(updated_at: &str, id: i64) -> String {
    format!("{updated_at}~{id}")
}

/// A cursor from [`history_cursor`]: an `updated_at` timestamp (digits first, then only timestamp characters, at most
/// 40) and a positive id. Anything else is refused (400).
fn parse_history_cursor(raw: &str) -> Option<(String, i64)> {
    let (at, id) = raw.rsplit_once('~')?;
    let at_ok = (1..=40).contains(&at.len())
        && at.starts_with(|c: char| c.is_ascii_digit())
        && at.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | ':' | '.' | '+'));
    let id: i64 = id.parse().ok().filter(|n| *n > 0)?;
    at_ok.then(|| (at.to_string(), id))
}

/// Newest first by (`updated_at`, `id`).
fn newest_first(a: (&str, i64), b: (&str, i64)) -> std::cmp::Ordering {
    b.0.cmp(a.0).then(b.1.cmp(&a.1))
}

/// Bound the history in a snapshot (#528, contract section 5): every open item plus the newest closed ones; every
/// unfinished merge plus the newest finished ones and any merge an included item or review needs. Returns the
/// `history` key.
fn bound_history(
    items: &mut Vec<crate::models::WorkItem>,
    merges: &mut Vec<crate::models::MergeEntry>,
    reviews: &[crate::models::ReviewRecord],
) -> serde_json::Value {
    let mut closed: Vec<(&str, i64)> = items
        .iter()
        .filter(|i| CLOSED_ITEM_STATUSES.contains(&i.status.as_str()))
        .map(|i| (i.updated_at.as_str(), i.id))
        .collect();
    closed.sort_by(|a, b| newest_first(*a, *b));
    let items_total = closed.len();
    let items_next = (items_total > BOUNDED_CLOSED_ITEMS)
        .then(|| history_cursor(closed[BOUNDED_CLOSED_ITEMS - 1].0, closed[BOUNDED_CLOSED_ITEMS - 1].1));
    let keep_items: std::collections::HashSet<i64> = closed.iter().take(BOUNDED_CLOSED_ITEMS).map(|c| c.1).collect();
    items.retain(|i| !CLOSED_ITEM_STATUSES.contains(&i.status.as_str()) || keep_items.contains(&i.id));
    let item_ids: std::collections::HashSet<i64> = items.iter().map(|i| i.id).collect();

    let mut finished: Vec<(&str, i64)> = merges
        .iter()
        .filter(|m| FINISHED_MERGE_STATUSES.contains(&m.status.as_str()))
        .map(|m| (m.updated_at.as_str(), m.id))
        .collect();
    finished.sort_by(|a, b| newest_first(*a, *b));
    let merges_total = finished.len();
    let merges_next = (merges_total > BOUNDED_FINISHED_MERGES)
        .then(|| history_cursor(finished[BOUNDED_FINISHED_MERGES - 1].0, finished[BOUNDED_FINISHED_MERGES - 1].1));
    let mut keep_merges: std::collections::HashSet<i64> =
        finished.iter().take(BOUNDED_FINISHED_MERGES).map(|c| c.1).collect();
    keep_merges.extend(reviews.iter().filter_map(|r| r.merge_id));
    merges.retain(|m| {
        !FINISHED_MERGE_STATUSES.contains(&m.status.as_str())
            || keep_merges.contains(&m.id)
            || m.item_id.is_some_and(|id| item_ids.contains(&id))
    });
    let merges_included = merges.iter().filter(|m| FINISHED_MERGE_STATUSES.contains(&m.status.as_str())).count();
    serde_json::json!({
        "items": { "closed_total": items_total, "closed_included": keep_items.len(), "next_before": items_next },
        "merges": { "closed_total": merges_total, "closed_included": merges_included, "next_before": merges_next },
    })
}

/// Cut closed asks' bodies like mail bodies (bounded snapshot only).
fn truncate_closed_ask_bodies(payload: &mut serde_json::Value) {
    if let Some(asks) = payload.get_mut("operator_asks").and_then(|v| v.as_array_mut()) {
        for a in asks {
            if let Some(obj) = a.as_object_mut() {
                if obj.get("status").and_then(|s| s.as_str()) != Some("open") {
                    slim_truncate_field(obj, "body", 300);
                }
            }
        }
    }
}

fn build_snapshot_variant(ws: &Workspace, variant: snapshot_hub::Variant) -> Result<(serde_json::Value, String, String)> {
    let snapshot_hub::Variant { slim, series: include_series, bounded } = variant;
    let bounded = bounded && slim;
    let (snapshot_id, _) = take_snapshot_number(); // before the database is opened
    let mut conn = db::open_workspace_db(ws)?;
    let peers = cached_peer_health(ws, &conn)?;
    let budget = usage::compute_budget_report(ws, &conn)?;
    let milestones = load_milestones_with_counts(&conn)?;
    let mut items = pm::list_items(
        &conn,
        &pm::ItemFilter {
            include_closed: true,
            ..Default::default()
        },
    )?;
    let deps = load_all_deps(&conn)?;
    let mut merges = merge::list_merges(&conn, Some("all"))?;
    let mut reviews = review::list_reviews_for_dashboard(&conn, 60)?;
    let history = bounded.then(|| bound_history(&mut items, &mut merges, &reviews));
    let resources = resource::resource_status(ws, &mut conn)?;
    let secret_literals = sessions::collect_known_secret_literals(ws);
    review::redact_review_summaries(&mut reviews, &secret_literals);
    let mut recent_mail = mail::list_all_mail(&conn, None, None, 80)?;
    for m in &mut recent_mail {
        m.body = sessions::redact_secrets_with_literals(&m.body, &secret_literals);
    }
    let mut artifacts = artifact::list_artifacts(&conn, None, 40)?;
    for a in &mut artifacts {
        a.description = sessions::redact_secrets_with_literals(&a.description, &secret_literals);
        if let Some(ref mut t) = a.title {
            *t = sessions::redact_secrets_with_literals(t, &secret_literals);
        }
        if let Some(ref mut s) = a.author_summary {
            *s = sessions::redact_secrets_with_literals(s, &secret_literals);
        }
        if let Some(ref mut bullets) = a.bullets {
            for b in bullets.iter_mut() {
                *b = sessions::redact_secrets_with_literals(b, &secret_literals);
            }
        }
    }
    let mut events = db::recent_events(&conn, 100)?;
    for ev in &mut events {
        ev.summary = sessions::redact_secrets_with_literals(&ev.summary, &secret_literals);
        if let Some(ref mut d) = ev.details_json {
            *d = sessions::redact_secrets_with_literals(d, &secret_literals);
        }
    }
    let mut all_jobs = jobs::list_jobs_raw(&conn, true, None, None)?;
    jobs::enrich_jobs_from_db(&conn, &mut all_jobs);
    for j in &mut all_jobs {
        j.command = sessions::redact_secrets_with_literals(&j.command, &secret_literals);
    }
    let mut all_subagents = usage::list_subagents(&conn, None, 80)?;
    for s in &mut all_subagents {
        s.brief = sessions::redact_secrets_with_literals(&s.brief, &secret_literals);
    }
    let token_series = if include_series {
        load_token_series(ws, &conn, 12)?
    } else {
        Vec::new()
    };
    let gpu_series = if include_series {
        load_gpu_series(&conn, 120)?
    } else {
        Vec::new()
    };
    let gpu_history_series = if include_series {
        gpu_history_series_cached(ws, &conn)?
    } else {
        Arc::new(Vec::new())
    };
    let host_telemetry = crate::telemetry_cadence::host_telemetry(ws, &conn);
    // #585: cleanup state and in-use per configured host, from the same lease report as `resources`.
    let host_cleanup = crate::host_gc::snapshot_section(
        ws,
        &conn,
        Ok(crate::host_gc::in_use_map(ws, &crate::exclusive_hosts::exclusive_hosts_from_status_with_conn(ws, &conn, &resources, &Default::default(), now_iso()))),
    );

    let mut tier_map: BTreeMap<String, &crate::config::TierModels> = BTreeMap::new();
    for (id, p) in &ws.config.peers {
        tier_map.insert(id.clone(), &p.tiers);
    }

    let operator_asks = operator::list_asks(&conn, None, 40).unwrap_or_default();
    let open_operator_asks = operator_asks.iter().filter(|a| a.status == "open").count();
    let operator_notices = usage::list_operator_notices(&conn, 30).unwrap_or_default();
    let vapid_public_key = push::ensure_operator_keys(ws)
        .map(|k| k.vapid_public_key)
        .unwrap_or_default();
    let push_subscription_count = push::list_subscriptions(&conn).map(|v| v.len()).unwrap_or(0);
    let summaries = if slim {
        let mut scope = summarizer::SummaryScope {
            include_globals: true,
            include_all_link_artifacts: true,
            ..Default::default()
        };
        scope.items.extend(items.iter().map(|x| x.id.to_string()));
        scope.merges.extend(merges.iter().map(|x| x.id.to_string()));
        scope.reviews.extend(reviews.iter().map(|x| x.id.to_string()));
        scope.jobs.extend(all_jobs.iter().map(|x| x.id.to_string()));
        scope.subagents.extend(all_subagents.iter().map(|x| x.id.clone()));
        for m in &recent_mail {
            scope.mail.insert(m.id.to_string());
            if !m.thread_id.is_empty() {
                scope.threads.insert(m.thread_id.clone());
            }
        }
        scope.asks.extend(operator_asks.iter().map(|x| x.id.to_string()));
        for a in &artifacts {
            scope.artifacts.insert(a.rel_path.clone());
        }
        summarizer::load_summary_map_for_workspace_scoped(ws, &conn, &scope).unwrap_or_default()
    } else {
        summarizer::load_summary_map_for_workspace(ws, &conn).unwrap_or_default()
    };
    let summarizer_health = summarizer::summarizer_health(ws, &conn);
    let last_event_id: i64 = conn
        .query_row("SELECT COALESCE(MAX(id), 0) FROM events", [], |r| r.get(0))
        .unwrap_or(0);
    let operator_read = operator::load_operator_read_state(&conn)?;
    let completions = crate::completions::recent(&conn, crate::completions::LIMIT)?;
    let job_events = crate::completions::job_events(&conn, crate::completions::JOB_EVENTS)?;
    let operator_chat = operator::load_operator_chat_overview(ws, &conn)?;

    let mut capabilities = vec![
        "summaries.v2",
        "summaries.bullets",
        "summaries.artifact",
        "summaries.queue_idempotent",
        "artifact.raw",
        "artifact.media",
        "artifact.link",
        "completions",
        "job_events",
        "read_marks",
        "chat",
        "push.deeplink",
        "session",
        "search",
        "auth.session",
        "panes.stream",
        "budget.notices",
        "budget.refresh",
        "budget.openrouter_refresh",
        "budget.override",
        "budget.burst",
        "budget.execution_bias",
        "lease.holder",
        "peer.health_dismiss",
        "peer.schedule",
        "job.retry_chain",
        "host.detail",
        "host.telemetry_status",
        "storage.alerts",
        "host.health_status",
        "host.cleanup.remote",
        "host.cleanup.fleet",
        "host.cleanup.allow_busy",
        "host.cleanup.status",
        "chat.attachments",
        "chat.context",
        "chat.context.pr",
        "item.detail",
        "stream.slim",
        "stream.tick",
        "stream.notice",
        "snapshot.etag",
        "snapshot.since",
        "snapshot.bounded",
        "series",
        "prompt.alerts.evidence",
        session_rotation::CAPABILITY,
    ];
    if ws.config.dashboard.parsed_public_origin().is_some() {
        capabilities.push("auth.passkey");
    }
    if ws.config.github.inbox_v2_enabled {
        capabilities.push(crate::github_inbox::CAPABILITY_V2);
        capabilities.push(crate::github_inbox::CAPABILITY_RULES);
    } else if ws.config.github.intake_enabled {
        capabilities.push("github.intake");
        capabilities.push("github.intake.threads");
        capabilities.push("github.intake.filters");
        capabilities.push("github.intake.work_items");
    }
    if ws.config.colab.enabled {
        capabilities.push("colab");
    }
    if questions::available(ws) {
        capabilities.push(questions::CAPABILITY_ITEM);
    }
    if ws.config.ocr.is_configured() {
        capabilities.push("reviews.ocr");
        if ws.config.ocr.has_fallback_configured() {
            capabilities.push("reviews.ocr_fallback");
        }
    }
    let github_inbox = if ws.config.github.inbox_v2_enabled {
        Some(crate::github_inbox::snapshot_summary(&conn, &ws.config.github)?)
    } else {
        None
    };
    let github_intake = if ws.config.github.intake_enabled && !ws.config.github.inbox_v2_enabled {
        Some(crate::github_intake::tile_counts(&conn)?)
    } else {
        None
    };
    let colab = crate::colab::build_colab_overview(ws, &conn)?;
    let ocr_overview = crate::ocr::build_ocr_overview(ws, &conn)?;

    let server_time = now_iso();
    let mut payload = serde_json::json!({
        "capabilities": capabilities,
        "server_time": server_time,
        "hostname": hostname_string(),
        "project": ws.config.project.name,
        "master": ws.config.project.master,
        "integration_branch": ws.config.project.integration_branch,
        "github_repo": ws.config.github.repo,
        "peers": peers,
        "prompt_alerts": prompt_alerts::summary_json(ws, &conn),
        "tiers": tier_map,
        "budget": budget,
        "colab": colab,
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
        "last_event_id": last_event_id,
        "operator_read": operator_read,
        "completions": completions,
        "job_events": job_events,
        "operator_chat": operator_chat,
        "github_intake": github_intake,
        "token_series": token_series,
        "gpu_series": gpu_series,
        "gpu_history_series": gpu_history_series.as_slice(),
        "host_telemetry": host_telemetry,
        "operator_asks": operator_asks,
        "open_operator_asks": open_operator_asks,
        "operator_notices": operator_notices,
        "vapid_public_key": vapid_public_key,
        "push_subscription_count": push_subscription_count,
        "summaries": summaries,
        "summarizer": summarizer_health,
        "ocr": ocr_overview,
    });
    payload["host_cleanup"] = host_cleanup;
    payload["github_inbox"] = serde_json::to_value(&github_inbox)?;
    if slim {
        apply_slim_transform(&mut payload, include_series);
    }
    if let (Some(history), Some(root)) = (history, payload.as_object_mut()) {
        root.insert("history".to_string(), history);
        truncate_closed_ask_bodies(&mut payload);
    }
    let snap_hash = format!("{:016x}", snapshot_content_hash(&payload));
    if let Some(root) = payload.as_object_mut() {
        root.insert("snapshot_hash".to_string(), serde_json::Value::String(snap_hash.clone()));
        root.insert("snapshot_id".to_string(), serde_json::Value::String(snapshot_id)); // never part of the hash
    }
    Ok((payload, server_time, snap_hash))
}

/// The rows whose changes must reach the page at once (agy's guard on #528: operator chat and asks, item, merge and
/// review status), plus mail and events, and job and lease-ticket transitions (#585: a cleanup starting or ending,
/// and a host going in or out of use, reach the Hosts page at once). Cheap (under 10 ms on the live database): max ids; count + newest
/// `updated_at`; and for messages, how many are read, acked and delivered and the newest of each time, so a status
/// change on an old message counts too (codex, review #1460). A shared build is never reused once this moves, and an open stream re-checks it every 1.2 s, so CLI
/// writes show without waiting for the collector's next pass.
fn change_fingerprint(conn: &Connection) -> String {
    conn.query_row(
        "SELECT (SELECT COALESCE(MAX(id), 0) FROM events) || '/' ||
                (SELECT COALESCE(MAX(id), 0) || ':' || COUNT(read_at) || ':' || COUNT(acked_at) || ':' ||
                        COUNT(delivered_at) || ':' || COALESCE(MAX(read_at), '') || ':' ||
                        COALESCE(MAX(acked_at), '') || ':' || COALESCE(MAX(delivered_at), '') FROM messages) || '/' ||
                (SELECT COUNT(*) || ':' || COALESCE(MAX(updated_at), '') FROM items) || '/' ||
                (SELECT COUNT(*) || ':' || COALESCE(MAX(updated_at), '') FROM merges) || '/' ||
                (SELECT COUNT(*) || ':' || COALESCE(MAX(updated_at), '') FROM reviews) || '/' ||
                (SELECT COUNT(*) || ':' || COALESCE(MAX(updated_at), '') FROM operator_asks) || '/' ||
                (SELECT COUNT(*) || ':' || COALESCE(MAX(id), 0) || ':' || COUNT(finished_at) || ':' || COALESCE(MAX(finished_at), '') || ':' ||
                        COALESCE(SUM(status = 'running'), 0) || ':' || COALESCE(SUM(status = 'queued'), 0) FROM jobs) || '/' ||
                (SELECT COALESCE(MAX(seq), 0) || ':' || COUNT(granted_at) || ':' || COUNT(released_at) FROM resource_tickets) || '/' ||
                (SELECT COUNT(*) || ':' || COALESCE(MAX(drained_at), '') FROM resource_drains) || '/' ||
                (SELECT COALESCE(value, '') FROM schema_meta WHERE key = 'pools_active') || '/' ||
                (SELECT COUNT(*) || ':' || COALESCE(MAX(seq), 0) FROM github_inbox) || '/' ||
                (SELECT COUNT(*) || ':' || COALESCE(MAX(updated_at), '') FROM github_inbox_rules) || '/' ||
                COALESCE((SELECT value FROM schema_meta WHERE key = 'gh_inbox_poll_status'), '') || ':' ||
                COALESCE((SELECT value FROM schema_meta WHERE key = 'gh_inbox_poll_error'), '') || ':' ||
                COALESCE((SELECT value FROM schema_meta WHERE key = 'gh_inbox_last_poll_at'), '')",
        [],
        |r| r.get::<_, String>(0),
    )
    .unwrap_or_default()
}

/// The snapshot variant asked for by `slim`, `series` and `bounded` (contract §1, §5).
fn snapshot_variant(query: Option<&str>) -> snapshot_hub::Variant {
    let slim = parse_bool_param(query, "slim");
    snapshot_hub::Variant {
        slim,
        series: !slim || parse_bool_param(query, "series"),
        bounded: slim && parse_bool_param(query, "bounded"),
    }
}

/// The shared build of `variant` for this server (one build per change for every client; see `snapshot_hub`).
fn shared_snapshot(
    ws: &Workspace,
    version: &Arc<AtomicU64>,
    variant: snapshot_hub::Variant,
) -> Result<(Arc<snapshot_hub::Hub>, Arc<snapshot_hub::Built>)> {
    let hub = snapshot_hub::hub_for(&ws.db_path, version);
    let fresh = snapshot_hub::Freshness {
        version: version.load(Ordering::SeqCst),
        fingerprint: db::open_workspace_db(ws).map(|c| change_fingerprint(&c)).unwrap_or_default(),
        edit_seq: LAST_EDIT_SNAPSHOT_N.load(Ordering::SeqCst),
    };
    let built = hub.get(variant, fresh, false, || {
        let (value, server_time, _) = build_snapshot_variant(ws, variant)?;
        let snapshot_id = value["snapshot_id"].as_str().unwrap_or_default().to_string();
        Ok(snapshot_hub::Fresh { value, snapshot_id, server_time })
    })?;
    Ok((hub, built))
}

/// Does an `If-None-Match` header name this hash? Weak and strong forms, lists and `*` are accepted.
fn etag_matches(if_none_match: &str, hash: &str) -> bool {
    !hash.is_empty()
        && if_none_match.split(',').any(|t| {
            let t = t.trim();
            t == "*" || t.trim_start_matches("W/").trim_matches('"') == hash
        })
}

/// Headers for cacheable answers (#528): validators, cache policy and encoding.
struct CacheHeaders<'a> {
    etag: Option<&'a str>,
    cache_control: &'a str,
    encoding: Option<&'a str>,
    vary_encoding: bool,
    cookie: Option<&'a str>,
}

fn write_cacheable(
    stream: &mut TcpStream,
    status: u16,
    content_type: &str,
    body: &[u8],
    h: &CacheHeaders<'_>,
) -> Result<()> {
    let mut head = format!("HTTP/1.1 {status} {}\r\n", status_reason(status));
    if status != 304 {
        head.push_str(&format!("Content-Type: {content_type}\r\nContent-Length: {}\r\n", body.len()));
    }
    if let Some(enc) = h.encoding {
        head.push_str(&format!("Content-Encoding: {enc}\r\n"));
    }
    if h.vary_encoding {
        head.push_str("Vary: Accept-Encoding\r\n");
    }
    if let Some(tag) = h.etag {
        head.push_str(&format!("ETag: {tag}\r\n"));
    }
    head.push_str(&format!("Cache-Control: {}\r\n", h.cache_control));
    if let Some(c) = h.cookie {
        head.push_str(&format!("Set-Cookie: {c}\r\n"));
    }
    head.push_str("Connection: close\r\n\r\n");
    stream.write_all(head.as_bytes())?;
    if status != 304 {
        stream.write_all(body)?;
    }
    stream.flush()?;
    Ok(())
}

/// A JSON answer with an ETag: 304 when the client already holds it, otherwise gzip-6 when accepted.
fn write_json_with_etag(
    stream: &mut TcpStream,
    raw: &[u8],
    gz: Option<&[u8]>,
    hash: &str,
    if_none_match: &str,
    accept_gzip: bool,
    cookie: Option<&str>,
) -> Result<()> {
    let etag = format!("W/\"{hash}\"");
    let mut h = CacheHeaders { etag: Some(&etag), cache_control: "private, no-cache", encoding: None, vary_encoding: true, cookie };
    if etag_matches(if_none_match, hash) {
        return write_cacheable(stream, 304, "application/json", b"", &h);
    }
    match gz.filter(|g| accept_gzip && !g.is_empty() && g.len() < raw.len()) {
        Some(g) => {
            h.encoding = Some("gzip");
            write_cacheable(stream, 200, "application/json", g, &h)
        }
        None => write_cacheable(stream, 200, "application/json", raw, &h),
    }
}

/// The `since=` answer (contract §4): changed sections whole in `data`, except patchable map sections, which go entry
/// by entry in `patch` (`null` deletes an entry).
pub fn partial_snapshot_json(base: &str, built: &snapshot_hub::Built, ch: &snapshot_hub::Changes) -> String {
    let mut data = serde_json::Map::new();
    let mut patch = serde_json::Map::new();
    for k in &ch.changed {
        let Some(v) = built.value.get(k) else { continue };
        match ch.patches.get(k) {
            Some((set, del)) => {
                let mut by_type: serde_json::Map<String, serde_json::Value> = serde_json::Map::new();
                for (t, id) in set {
                    let entry = v.get(t).and_then(|m| m.get(id)).cloned().unwrap_or(serde_json::Value::Null);
                    let m = by_type.entry(t.clone()).or_insert_with(|| serde_json::json!({}));
                    m[id] = entry;
                }
                for (t, id) in del {
                    let m = by_type.entry(t.clone()).or_insert_with(|| serde_json::json!({}));
                    m[id] = serde_json::Value::Null;
                }
                patch.insert(k.clone(), serde_json::Value::Object(by_type));
            }
            None => {
                data.insert(k.clone(), v.clone());
            }
        }
    }
    serde_json::json!({
        "partial": true,
        "base_hash": base,
        "snapshot_hash": built.hash,
        "snapshot_id": built.snapshot_id,
        "server_time": built.server_time,
        "rev": built.rev,
        "changed": ch.changed,
        "removed": ch.removed,
        "data": data,
        "patch": patch,
    })
    .to_string()
}

/// `GET /api/snapshot` (contract §3-§5): the shared build, with ETag/304, and `since=` partial reads.
fn serve_snapshot(
    stream: &mut TcpStream,
    ws: &Workspace,
    version: &Arc<AtomicU64>,
    query: Option<&str>,
    if_none_match: &str,
    accept_gzip: bool,
    cookie: Option<&str>,
) -> Result<()> {
    let variant = snapshot_variant(query);
    let (hub, built) = match shared_snapshot(ws, version, variant) {
        Ok(x) => x,
        Err(e) => return write_json_error(stream, 500, &e.to_string()),
    };
    if let Some(since) = parse_query_param(query, "since").filter(|s| !s.is_empty()) {
        if since == built.hash {
            let etag = format!("W/\"{}\"", built.hash);
            let h = CacheHeaders { etag: Some(&etag), cache_control: "private, no-cache", encoding: None, vary_encoding: true, cookie };
            return write_cacheable(stream, 304, "application/json", b"", &h);
        }
        if let Some(ch) = hub.changes_since(variant, &since, &built) {
            let body = partial_snapshot_json(&since, &built, &ch);
            let gz = snapshot_hub::gzip6(body.as_bytes());
            let mut h = CacheHeaders { etag: None, cache_control: "no-store", encoding: None, vary_encoding: true, cookie };
            if accept_gzip && !gz.is_empty() && gz.len() < body.len() {
                h.encoding = Some("gzip");
                return write_cacheable(stream, 200, "application/json", &gz, &h);
            }
            return write_cacheable(stream, 200, "application/json", body.as_bytes(), &h);
        }
    }
    let gz = accept_gzip.then(|| built.gzip());
    write_json_with_etag(stream, built.body().as_bytes(), gz, &built.hash, if_none_match, accept_gzip, cookie)
}

/// `GET /api/series` (contract §6): the chart series alone, with ETag/304.
fn serve_series(
    stream: &mut TcpStream,
    ws: &Workspace,
    if_none_match: &str,
    accept_gzip: bool,
    cookie: Option<&str>,
) -> Result<()> {
    let built = (|| -> Result<String> {
        let conn = db::open_workspace_db(ws)?;
        let token_series = load_token_series(ws, &conn, 12)?;
        let gpu_series = load_gpu_series(&conn, 120)?;
        let gpu_history_series = gpu_history_series_cached(ws, &conn)?;
        Ok(serde_json::json!({
            "token_series": token_series,
            "gpu_series": gpu_series,
            "gpu_history_series": gpu_history_series.as_slice(),
        })
        .to_string())
    })();
    let content = match built {
        Ok(c) => c,
        Err(e) => return write_json_error(stream, 500, &e.to_string()),
    };
    let hash = format!("{:016x}", {
        let mut h = DefaultHasher::new();
        content.hash(&mut h);
        h.finish()
    });
    // `server_time` first, outside the hash: the same series keep their ETag.
    let body = format!("{{\"server_time\":{},{}", serde_json::Value::String(now_iso()), &content[1..]);
    let gz = accept_gzip.then(|| snapshot_hub::gzip6(body.as_bytes()));
    write_json_with_etag(stream, body.as_bytes(), gz.as_deref(), &hash, if_none_match, accept_gzip, cookie)
}

/// `GET /api/history?kind=items|merges&before=<cursor>&limit=<n>` (contract §5): closed items or finished merges,
/// newest first by (`updated_at`, `id`), strictly older than the cursor.
fn build_history_json(ws: &Workspace, query: Option<&str>) -> std::result::Result<String, (u16, String)> {
    let kind = parse_query_param(query, "kind").unwrap_or_default();
    let before = match parse_query_param(query, "before").filter(|b| !b.is_empty()) {
        Some(raw) => Some(parse_history_cursor(&raw).ok_or((400, "malformed before cursor".to_string()))?),
        None => None,
    };
    let limit = parse_query_param(query, "limit").and_then(|l| l.parse::<usize>().ok()).unwrap_or(50).clamp(1, 200);
    let before = before.as_ref().map(|(at, id)| (at.as_str(), *id));
    let fail = |e: anyhow::Error| (500u16, e.to_string());
    let conn = db::open_workspace_db(ws).map_err(fail)?;
    let mut scope = summarizer::SummaryScope::default();
    // SQLite filters, orders and limits each page (#543); one row past the limit tells whether there is another page.
    let (summary_key, mut rows, next): (&str, Vec<serde_json::Value>, Option<String>) = match kind.as_str() {
        "items" => {
            let mut all = pm::list_items_page(&conn, &CLOSED_ITEM_STATUSES, before, limit + 1).map_err(fail)?;
            let more = all.len() > limit;
            all.truncate(limit);
            let next = more.then(|| all.last().map(|i| history_cursor(&i.updated_at, i.id))).flatten();
            scope.items.extend(all.iter().map(|i| i.id.to_string()));
            ("item", all.iter().filter_map(|i| serde_json::to_value(i).ok()).collect(), next)
        }
        "merges" => {
            let mut all = merge::list_merges_page(&conn, &FINISHED_MERGE_STATUSES, before, limit + 1).map_err(fail)?;
            let more = all.len() > limit;
            all.truncate(limit);
            let next = more.then(|| all.last().map(|m| history_cursor(&m.updated_at, m.id))).flatten();
            scope.merges.extend(all.iter().map(|m| m.id.to_string()));
            ("merge", all.iter().filter_map(|m| serde_json::to_value(m).ok()).collect(), next)
        }
        _ => return Err((400, "kind must be items or merges".to_string())),
    };
    for r in &mut rows {
        if let Some(obj) = r.as_object_mut() {
            slim_truncate_field(obj, "body", 300);
        }
    }
    let mut summaries = summarizer::load_summary_map_for_workspace_scoped(ws, &conn, &scope).unwrap_or_default();
    let mine = summaries.remove(summary_key).unwrap_or_default();
    Ok(serde_json::json!({
        "kind": kind,
        "rows": rows,
        "summaries": { summary_key: mine },
        "next_before": next,
    })
    .to_string())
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

#[allow(clippy::too_many_arguments)]
/// `POST /api/push/subscribe`, after the request was authorized and its body was read.
fn handle_push_subscribe(
    stream: &mut TcpStream,
    conn: &Connection,
    version: &Arc<AtomicU64>,
    start: &auth::WriteStart,
    body_buf: &[u8],
    user_agent: &str,
) -> Result<()> {
    let v: serde_json::Value = match serde_json::from_slice(body_buf) {
        Ok(v) => v,
        Err(e) => return write_json_error(stream, 400, &format!("invalid JSON body: {e}")),
    };
    let Some(endpoint) = v.get("endpoint").and_then(|x| x.as_str()) else {
        return write_json_error(stream, 400, "missing 'endpoint'");
    };
    let keys_obj = v.get("keys").unwrap_or(&v);
    let Some(p256dh) = keys_obj.get("p256dh").and_then(|x| x.as_str()) else {
        return write_json_error(stream, 400, "missing 'keys.p256dh'");
    };
    let Some(auth_secret) = keys_obj.get("auth").and_then(|x| x.as_str()) else {
        return write_json_error(stream, 400, "missing 'keys.auth'");
    };
    let saved = auth::save_subscribe_if_still_signed_in(conn, start, |checked| {
        push::save_subscription(checked, endpoint, p256dh, auth_secret, user_agent)
    });
    match saved {
        Ok(sub) => {
            version.fetch_add(1, Ordering::Relaxed);
            let body = serde_json::to_string(&sub)?;
            write_response(stream, 200, "OK", "application/json", body.as_bytes())
        }
        Err(err) => write_auth_error(stream, &err),
    }
}

fn handle_operator_post(
    stream: &mut TcpStream,
    ws: &Workspace,
    version: &Arc<AtomicU64>,
    path: &str,
    body_buf: &[u8],
    accept_gzip: bool,
    renew_cookie: Option<&str>,
) -> Result<()> {
    let _ = renew_cookie;
    let v: serde_json::Value = if body_buf.is_empty() {
        serde_json::json!({})
    } else {
        match serde_json::from_slice(body_buf) {
            Ok(val) => val,
            Err(e) => return write_json_error(stream, 400, &format!("invalid JSON body: {e}")),
        }
    };
    let mut conn = match db::open_workspace_db(ws) {
        Ok(c) => c,
        Err(e) => return write_json_error(stream, 500, &e.to_string()),
    };

    match path {
        "/api/operator/ocr" => {
            let enabled_opt = match v.get("enabled") {
                None => None,
                Some(x) => match x.as_bool() {
                    Some(b) => Some(b),
                    None => return write_json_error(stream, 400, "invalid boolean 'enabled'"),
                },
            };
            let fallback_opt = match v.get("fallback_enabled") {
                None => None,
                Some(x) => match x.as_bool() {
                    Some(b) => Some(b),
                    None => return write_json_error(stream, 400, "invalid boolean 'fallback_enabled'"),
                },
            };
            if enabled_opt.is_none() && fallback_opt.is_none() {
                return write_json_error(
                    stream,
                    400,
                    "missing boolean 'enabled' or 'fallback_enabled'",
                );
            }
            let mut result_ov = None;
            if let Some(enabled) = enabled_opt {
                match crate::ocr::set_ocr_enabled(ws, &conn, enabled, "operator") {
                    Ok(ov) => result_ov = Some(ov),
                    Err(e) => return write_json_error(stream, 400, &e.to_string()),
                }
            }
            if let Some(fb_enabled) = fallback_opt {
                match crate::ocr::set_ocr_fallback_enabled(ws, &conn, fb_enabled, "operator") {
                    Ok(ov) => result_ov = Some(ov),
                    Err(e) => return write_json_error(stream, 400, &e.to_string()),
                }
            }
            let ov = match result_ov {
                Some(ov) => ov,
                None => match crate::ocr::build_ocr_overview(ws, &conn) {
                    Ok(ov) => ov,
                    Err(e) => return write_json_error(stream, 500, &e.to_string()),
                },
            };
            let snapshot_id = next_snapshot_id(); // after the save, before the signal: the build it starts gets a higher number
            version.fetch_add(1, Ordering::Relaxed);
            let body = serde_json::json!({ "ok": true, "ocr": ov, "snapshot_id": snapshot_id }).to_string();
            write_response_with_opt_cookie(
                stream,
                200,
                "OK",
                "application/json",
                body.as_bytes(),
                accept_gzip,
                renew_cookie,
            )
        }
        "/api/operator/openrouter-refresh" => {
            // Re-ingest local metering and force a read-only upstream telemetry poll, never a model call.
            if usage::sync_ocr_openrouter_usage(ws, &conn).is_err() {
                return write_json_error(stream, 500, "Could not import OpenRouter usage.");
            }
            let refreshed = usage::poll_openrouter_hourly_snapshot(ws, &conn, true);
            // Local ingestion may have added rows even when the upstream poll fails.
            let snapshot_id = next_snapshot_id();
            version.fetch_add(1, Ordering::Relaxed);
            match refreshed {
                Ok(true) => {}
                Ok(false) => return write_json_error(stream, 503, "OpenRouter telemetry unavailable or already refreshing."),
                Err(_) => return write_json_error(stream, 500, "Could not refresh OpenRouter telemetry."),
            }
            let report = match usage::compute_openrouter_usage_report(&conn, 24) {
                Ok(r) => r,
                Err(_) => return write_json_error(stream, 500, "Could not read OpenRouter usage."),
            };
            let body = serde_json::json!({
                "ok": true, "openrouter_usage": report, "snapshot_id": snapshot_id,
            }).to_string();
            write_response_with_opt_cookie(
                stream, 200, "OK", "application/json", body.as_bytes(), accept_gzip, renew_cookie,
            )
        }
        "/api/operator/budget-refresh" => {
            use usage::BudgetRefreshOutcome::*;
            let Some(peer_id) = v.get("peer_id").and_then(|x| x.as_str()) else {
                return write_json_error(stream, 400, "missing or invalid peer_id");
            };
            let action = v
                .get("action")
                .and_then(|x| x.as_str())
                .map(str::trim)
                .unwrap_or("refresh");
            if action == "cancel" {
                if !ws.config.peers.contains_key(peer_id) {
                    let body = serde_json::json!({
                        "ok": false,
                        "code": "unknown_peer",
                        "error": "Unknown peer",
                    })
                    .to_string();
                    return write_response_with_opt_cookie(
                        stream,
                        404,
                        "Not Found",
                        "application/json",
                        body.as_bytes(),
                        accept_gzip,
                        renew_cookie,
                    );
                }
                let cancelled = usage::cancel_usage_probe(ws, &conn, peer_id).unwrap_or(false);
                version.fetch_add(1, Ordering::Relaxed);
                db::append_swarm_log(
                    ws,
                    "INFO",
                    "usage-probe",
                    &format!("Operator cancelled/unstuck usage refresh for {peer_id} (active={cancelled})"),
                );
                let body = serde_json::json!({
                    "ok": true,
                    "code": "cancelled",
                    "peer_id": peer_id,
                    "cancelled": cancelled,
                })
                .to_string();
                return write_response_with_opt_cookie(
                    stream,
                    200,
                    "OK",
                    "application/json",
                    body.as_bytes(),
                    accept_gzip,
                    renew_cookie,
                );
            }
            let account_id_opt = v
                .get("account_id")
                .and_then(|x| x.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty());
            usage::clear_auto_usage_probe_snooze(ws, peer_id);
            let mut started_manual_probe = false;
            let mut manual_epoch = usage::usage_probe_cancel_epoch(ws, peer_id);
            let refresh_res = match account_id_opt {
                Some(acc_id) => usage::refresh_standby_account_budget(ws, &conn, peer_id, acc_id),
                None => match usage::try_refresh_agy_cli_budget(ws, &conn, peer_id)
                    .and_then(|opt| match opt {
                        Some(res) => Ok(Some(res)),
                        None => usage::try_refresh_grok_cli_budget(ws, &conn, peer_id),
                    }) {
                    Ok(Some(res)) => Ok(res),
                    Ok(None) => {
                        let already_probing = usage::current_usage_probe_status(ws, &conn, peer_id)
                            .is_some_and(|st| st.state == "probing");
                        if !already_probing {
                            manual_epoch = usage::begin_usage_probe(
                                ws,
                                peer_id,
                                "manual",
                                Some("Reading /usage…"),
                            );
                            started_manual_probe = true;
                            version.fetch_add(1, Ordering::Relaxed);
                        }
                        usage::refresh_peer_budget(ws, &conn, peer_id)
                    }
                    Err(err) => Err(err),
                },
            };
            let (status, reason, payload) = match refresh_res {
                Ok(Refreshed { account_id, observed_at, reading, exhausted }) => {
                    if started_manual_probe {
                        usage::clear_usage_probe_status(ws, peer_id);
                    }
                    version.fetch_add(1, Ordering::Relaxed);
                    (200, "OK", serde_json::json!({
                        "ok": true, "code": "refreshed", "peer_id": peer_id,
                        "account_id": account_id, "observed_at": observed_at,
                        "source": reading.source, "weekly_remaining_pct": reading.weekly_remaining_pct,
                        "five_hour_remaining_pct": reading.five_hour_remaining_pct,
                        "exhausted": exhausted,
                    }))
                }
                Ok(SavedScreenOpen { account_id, observed_at }) => {
                    if started_manual_probe {
                        usage::clear_usage_probe_status(ws, peer_id);
                    }
                    version.fetch_add(1, Ordering::Relaxed);
                    (200, "OK", serde_json::json!({
                        "ok": true, "code": "saved_screen_open", "peer_id": peer_id,
                        "account_id": account_id, "observed_at": observed_at,
                    }))
                }
                Ok(Busy) if account_id_opt.is_none() => {
                    let _ = usage::queue_pending_usage_refresh(&conn, peer_id);
                    usage::set_usage_probe_watching(
                        ws,
                        peer_id,
                        "manual",
                        Some("Waiting for idle prompt…"),
                    );
                    version.fetch_add(1, Ordering::Relaxed);
                    (202, "Accepted", serde_json::json!({
                        "ok": true,
                        "code": "queued",
                        "peer_id": peer_id,
                        "state": "watching",
                        "message": "Waiting for an idle prompt to refresh automatically",
                    }))
                }
                Ok(ScreenChanged)
                    if started_manual_probe
                        && usage::is_usage_probe_cancelled(ws, peer_id, manual_epoch) =>
                {
                    usage::clear_usage_probe_status(ws, peer_id);
                    version.fetch_add(1, Ordering::Relaxed);
                    (200, "OK", serde_json::json!({
                        "ok": true, "code": "cancelled", "peer_id": peer_id, "cancelled": true,
                    }))
                }
                Ok(RateLimited { retry_after_secs }) => {
                    if started_manual_probe {
                        usage::clear_usage_probe_status(ws, peer_id);
                        version.fetch_add(1, Ordering::Relaxed);
                    }
                    (429, "Too Many Requests", serde_json::json!({
                        "ok": false, "code": "refresh_rate_limited", "error": "Wait before another refresh attempt",
                        "retry_after_secs": retry_after_secs,
                    }))
                }
                other => {
                    let is_already_running = matches!(other, Ok(AlreadyRunning));
                    if started_manual_probe && !is_already_running {
                        usage::clear_usage_probe_status(ws, peer_id);
                        version.fetch_add(1, Ordering::Relaxed);
                    }
                    let (status, reason, code, message): (u16, &str, &str, String) = match other {
                        Ok(UnknownPeer) => (404, "Not Found", "unknown_peer", "Unknown peer".into()),
                        Ok(Unsupported) => (422, "Unprocessable Entity", "unsupported_peer", "This peer does not support usage refresh".into()),
                        Ok(Unavailable) => (409, "Conflict", "peer_unavailable", "Peer is not running; no new reading".into()),
                        Ok(Busy) => {
                            let _ = usage::queue_pending_usage_refresh(&conn, peer_id);
                            (409, "Conflict", "peer_busy", "Peer is not at an empty prompt; queued to refresh automatically when idle".into())
                        }
                        Ok(AlreadyRunning) => (409, "Conflict", "refresh_in_progress", "Something else is typing in this terminal".into()),
                        Ok(OperatorInControl) => (409, "Conflict", "operator_in_control", "You have control of this terminal".into()),
                        Ok(ScreenChanged) => (409, "Conflict", "screen_changed", "The terminal changed during refresh; no further keys sent, existing reading kept".into()),
                        Ok(LoginRequired { account_id }) => {
                            version.fetch_add(1, Ordering::Relaxed);
                            (409, "Conflict", "login_required", format!("Standby account '{account_id}' requires login; re-authenticate its CLI profile"))
                        }
                        Ok(NoReading) => (504, "Gateway Timeout", "no_reading", "No new usage reading received; existing data kept".into()),
                        Err(err) => {
                            db::append_swarm_log(ws, "WARN", "budget-refresh", &format!("Refresh failed for {peer_id}: {err}"));
                            (500, "Internal Server Error", "refresh_failed", "Usage refresh failed; existing data kept".into())
                        }
                        Ok(Refreshed { .. } | SavedScreenOpen { .. } | RateLimited { .. }) => unreachable!(),
                    };
                    (status, reason, serde_json::json!({"ok": false, "code": code, "error": message}))
                }
            };
            let body = payload.to_string();
            write_response_with_opt_cookie(stream, status, reason, "application/json", body.as_bytes(), accept_gzip, renew_cookie)
        }
        "/api/operator/budget-override" => {
            let Some(peer_id) = v.get("peer_id").and_then(|x| x.as_str()).map(str::trim).filter(|s| !s.is_empty()) else {
                return write_json_error(stream, 400, "missing or invalid peer_id");
            };
            let Some(ignore_throttle) = v.get("ignore_throttle").and_then(|x| x.as_bool()) else {
                return write_json_error(stream, 400, "missing or invalid ignore_throttle boolean");
            };
            if !ws.config.peers.contains_key(peer_id) {
                return write_json_error(stream, 404, "unknown peer");
            }
            let reason = v.get("reason").and_then(|x| x.as_str());
            match usage::set_throttle_override(ws, &conn, peer_id, ignore_throttle, reason) {
                Ok(enabled) => {
                    version.fetch_add(1, Ordering::Relaxed);
                    let body = serde_json::json!({
                        "ok": true,
                        "peer_id": peer_id,
                        "throttle_override": enabled,
                    })
                    .to_string();
                    write_response_with_opt_cookie(
                        stream,
                        200,
                        "OK",
                        "application/json",
                        body.as_bytes(),
                        accept_gzip,
                        renew_cookie,
                    )
                }
                Err(e) => write_json_error(stream, 500, &e.to_string()),
            }
        }
        "/api/operator/peer-schedule" => {
            let Some(peer_id) = v.get("peer_id").and_then(|x| x.as_str()).map(str::trim).filter(|s| !s.is_empty()) else {
                return write_json_error(stream, 400, "missing or invalid peer_id");
            };
            let Some(state) = v.get("state").and_then(|x| x.as_str()).map(str::trim).filter(|s| !s.is_empty()) else {
                return write_json_error(stream, 400, "missing or invalid state");
            };
            if !ws.config.peers.contains_key(peer_id) {
                return write_json_error(stream, 404, "unknown peer");
            }
            if !crate::schedule::VALID_SCHEDULE_STATES.contains(&state) {
                return write_json_error(stream, 400, "invalid state (expected active, draining, or paused)");
            }
            let reason = v
                .get("reason")
                .and_then(|x| x.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty());
            if let Err(e) = crate::schedule::set_schedule_state(ws, &conn, peer_id, state, reason) {
                return write_json_error(stream, 500, &e.to_string());
            }
            let drain_status = if state == "draining" {
                crate::schedule::send_drain_winddown_poke(ws, &conn, peer_id, reason, true).ok()
            } else {
                crate::schedule::compute_peer_drain_status(&conn, peer_id).ok()
            };
            version.fetch_add(1, Ordering::Relaxed);
            let body = serde_json::json!({
                "ok": true,
                "peer_id": peer_id,
                "schedule_state": state,
                "reason": reason,
                "drain_status": drain_status,
            })
            .to_string();
            write_response_with_opt_cookie(
                stream,
                200,
                "OK",
                "application/json",
                body.as_bytes(),
                accept_gzip,
                renew_cookie,
            )
        }
        "/api/operator/budget-burst" => {
            let Some(peer_id) = v.get("peer_id").and_then(|x| x.as_str()).map(str::trim).filter(|s| !s.is_empty()) else {
                return write_json_error(stream, 400, "missing or invalid peer_id");
            };
            if !ws.config.peers.contains_key(peer_id) {
                return write_json_error(stream, 404, "unknown peer");
            }
            let goal = v.get("goal").and_then(|x| x.as_str());
            let ignore_throttle = v
                .get("ignore_throttle")
                .and_then(|x| x.as_bool())
                .unwrap_or(false);
            match crate::schedule::dispatch_burst_poke(ws, &conn, peer_id, goal, ignore_throttle) {
                Ok(out) => {
                    version.fetch_add(1, Ordering::Relaxed);
                    let body = serde_json::json!({
                        "ok": true,
                        "peer_id": out.peer_id,
                        "mail_id": out.mail_id,
                        "subject": out.subject,
                        "throttle_override": out.throttle_override,
                        "candidates_count": out.candidates_count,
                        "nudged": out.nudged,
                    })
                    .to_string();
                    write_response_with_opt_cookie(
                        stream,
                        200,
                        "OK",
                        "application/json",
                        body.as_bytes(),
                        accept_gzip,
                        renew_cookie,
                    )
                }
                Err(e) => {
                    let msg = e.to_string();
                    let status = if msg.contains("desired_state=") || msg.contains("is dead") {
                        409
                    } else {
                        500
                    };
                    write_json_error(stream, status, &msg)
                }
            }
        }
        "/api/operator/github-inbox/action" => {
            if !ws.config.github.inbox_v2_enabled {
                return write_json_error(stream, 404, "GitHub inbox v2 disabled");
            }
            let req = match serde_json::from_value::<crate::github_inbox::ActionRequest>(v) {
                Ok(r) => r,
                Err(e) => {
                    return write_json_error(stream, 400, &format!("invalid action request: {e}"));
                }
            };
            let snapshot_id = next_snapshot_id();
            match crate::github_inbox::apply_action(ws, &mut conn, req, snapshot_id, chrono::Utc::now()) {
                Ok(resp) => {
                    version.fetch_add(1, Ordering::Relaxed);
                    let body = serde_json::to_string(&resp)?;
                    write_response_with_opt_cookie(
                        stream,
                        200,
                        "OK",
                        "application/json",
                        body.as_bytes(),
                        accept_gzip,
                        renew_cookie,
                    )
                }
                Err(e) => {
                    let (status, body) = crate::github_inbox::error_response_parts(&e);
                    write_response(stream, status, status_reason(status), "application/json", body.as_bytes())
                }
            }
        }
        "/api/operator/github-inbox/dismiss" => {
            if !ws.config.github.inbox_v2_enabled {
                return write_json_error(stream, 404, "GitHub inbox v2 disabled");
            }
            let req = match serde_json::from_value::<crate::github_inbox::DismissRequest>(v) {
                Ok(r) => r,
                Err(e) => {
                    return write_json_error(stream, 400, &format!("invalid dismiss request: {e}"));
                }
            };
            let snapshot_id = next_snapshot_id();
            match crate::github_inbox::dismiss(&mut conn, req, snapshot_id, chrono::Utc::now()) {
                Ok(resp) => {
                    version.fetch_add(1, Ordering::Relaxed);
                    let body = serde_json::to_string(&resp)?;
                    write_response_with_opt_cookie(
                        stream,
                        200,
                        "OK",
                        "application/json",
                        body.as_bytes(),
                        accept_gzip,
                        renew_cookie,
                    )
                }
                Err(e) => {
                    let (status, body) = crate::github_inbox::error_response_parts(&e);
                    write_response(stream, status, status_reason(status), "application/json", body.as_bytes())
                }
            }
        }
        "/api/operator/github-inbox/refresh" => {
            if !ws.config.github.inbox_v2_enabled {
                return write_json_error(stream, 404, "GitHub inbox v2 disabled");
            }
            match crate::github_inbox::manual_refresh(ws, &mut conn, chrono::Utc::now()) {
                Ok(resp) => {
                    version.fetch_add(1, Ordering::Relaxed);
                    let body = serde_json::to_string(&resp)?;
                    write_response_with_opt_cookie(
                        stream,
                        200,
                        "OK",
                        "application/json",
                        body.as_bytes(),
                        accept_gzip,
                        renew_cookie,
                    )
                }
                Err(e) => {
                    let (status, body) = crate::github_inbox::error_response_parts(&e);
                    write_response(stream, status, status_reason(status), "application/json", body.as_bytes())
                }
            }
        }
        "/api/operator/github-inbox/rules/upsert" => {
            if !ws.config.github.inbox_v2_enabled {
                return write_json_error(stream, 404, "GitHub inbox v2 disabled");
            }
            let req = match serde_json::from_value::<crate::github_inbox::UpsertRuleRequest>(v) {
                Ok(r) => r,
                Err(e) => {
                    return write_json_error(stream, 400, &format!("invalid rule upsert request: {e}"));
                }
            };
            let snapshot_id = next_snapshot_id();
            match crate::github_inbox::upsert_rule(
                &mut conn,
                req,
                "operator-ui",
                snapshot_id,
                chrono::Utc::now(),
            ) {
                Ok(resp) => {
                    version.fetch_add(1, Ordering::Relaxed);
                    let body = serde_json::to_string(&resp)?;
                    write_response_with_opt_cookie(
                        stream,
                        200,
                        "OK",
                        "application/json",
                        body.as_bytes(),
                        accept_gzip,
                        renew_cookie,
                    )
                }
                Err(e) => {
                    let (status, body) = crate::github_inbox::error_response_parts(&e);
                    write_response(stream, status, status_reason(status), "application/json", body.as_bytes())
                }
            }
        }
        "/api/operator/github-inbox/rules/delete" => {
            if !ws.config.github.inbox_v2_enabled {
                return write_json_error(stream, 404, "GitHub inbox v2 disabled");
            }
            let req = match serde_json::from_value::<crate::github_inbox::DeleteRuleRequest>(v) {
                Ok(r) => r,
                Err(e) => {
                    return write_json_error(stream, 400, &format!("invalid rule delete request: {e}"));
                }
            };
            let snapshot_id = next_snapshot_id();
            match crate::github_inbox::delete_rule(&mut conn, req, snapshot_id) {
                Ok(resp) => {
                    version.fetch_add(1, Ordering::Relaxed);
                    let body = serde_json::to_string(&resp)?;
                    write_response_with_opt_cookie(
                        stream,
                        200,
                        "OK",
                        "application/json",
                        body.as_bytes(),
                        accept_gzip,
                        renew_cookie,
                    )
                }
                Err(e) => {
                    let (status, body) = crate::github_inbox::error_response_parts(&e);
                    write_response(stream, status, status_reason(status), "application/json", body.as_bytes())
                }
            }
        }
        "/api/operator/github-intake/work-item" => {
            if !ws.config.github.intake_enabled {
                return write_json_error(stream, 404, "GitHub intake disabled");
            }
            let request = match serde_json::from_value::<crate::github_intake::ThreadWorkItemRequest>(v) {
                Ok(req) => req,
                Err(_) => return write_json_error(stream, 400, "invalid thread work-item request"),
            };
            let peers: Vec<String> = ws.config.peers.keys().cloned().collect();
            match crate::github_intake::request_thread_work_item(&mut conn, &ws.config.github, &peers, request) {
                Ok(payload) => {
                    if payload.created {
                        if let Ok(it) = crate::pm::get_item(&conn, payload.work_item.id) {
                            let _ = crate::pm::notify_item_created(ws, &conn, &it, "operator");
                        }
                    }
                    version.fetch_add(1, Ordering::Relaxed);
                    let body = serde_json::to_string(&payload)?;
                    write_response_with_opt_cookie(stream, 200, "OK", "application/json", body.as_bytes(), accept_gzip, renew_cookie)
                }
                Err(e) => write_json_error(stream, e.status(), &e.to_string()),
            }
        }
        "/api/operator/github-intake/thread-seen" | "/api/operator/github-intake/clear" => {
            if !ws.config.github.intake_enabled {
                return write_json_error(stream, 404, "GitHub intake disabled");
            }
            let Some(through) = v.get("through").and_then(|x| x.as_i64()) else {
                return write_json_error(stream, 400, "missing or invalid activity sequence");
            };
            let result = if path.ends_with("/clear") {
                crate::github_intake::clear_tile(&mut conn, through)
                    .map(|()| serde_json::json!({"ok":true,"snapshot_id":next_snapshot_id()})) // as for OCR above
            } else {
                let Some(repo) = v.get("repo").and_then(|x| x.as_str()) else {
                    return write_json_error(stream, 400, "missing thread repository");
                };
                let Some(number) = v.get("number").and_then(|x| x.as_i64()) else {
                    return write_json_error(stream, 400, "missing or invalid thread number");
                };
                crate::github_intake::mark_thread_seen(&mut conn, repo, number, through)
                    .map(|changed| serde_json::json!({"ok":true,"changed":changed}))
            };
            match result {
                Ok(payload) => {
                    version.fetch_add(1, Ordering::Relaxed);
                    write_response_with_opt_cookie(stream, 200, "OK", "application/json", payload.to_string().as_bytes(), accept_gzip, renew_cookie)
                }
                Err(e) => write_json_error(stream, e.status(), &e.to_string()),
            }
        }
        "/api/operator/github-intake/read" | "/api/operator/github-intake/propose" => {
            if !ws.config.github.intake_enabled {
                return write_json_error(stream, 404, "GitHub intake disabled");
            }
            let Some(id) = v.get("id").and_then(|x| x.as_i64()).filter(|n| *n > 0) else {
                return write_json_error(stream, 400, "missing or invalid intake id");
            };
            let Some(revision) = v.get("revision").and_then(|x| x.as_str()).filter(|s| !s.is_empty()) else {
                return write_json_error(stream, 400, "missing intake revision");
            };
            let result = if path.ends_with("/read") {
                crate::github_intake::mark_read(&mut conn, id, revision)
                    .map(|()| serde_json::json!({"ok":true}))
            } else {
                crate::github_intake::request_owner_proposal(&mut conn, &ws.config.github, id, revision, "operator")
                    .and_then(|p| {
                        // The request is durable even when local mail delivery fails.
                        let _ = crate::github_intake::dispatch_proposal(ws, &conn, p.id);
                        let updated = crate::github_intake::proposal(&conn, p.id)?.unwrap_or(p);
                        Ok(serde_json::json!({"ok":true,"proposal_id":updated.id,"status":updated.status,"pending":updated.status!="requested"}))
                    })
            };
            match result {
                Ok(payload) => {
                    version.fetch_add(1, Ordering::Relaxed);
                    write_response_with_opt_cookie(stream, 200, "OK", "application/json", payload.to_string().as_bytes(), accept_gzip, renew_cookie)
                }
                Err(e) => write_json_error(stream, e.status(), &e.to_string()),
            }
        }
        "/api/operator/read" => {
            let Some(scope) = v.get("scope").and_then(|x| x.as_str()).map(str::trim) else {
                return write_json_error(
                    stream,
                    400,
                    "missing string field 'scope' ('chat', 'notices', or 'notice')",
                );
            };
            match scope {
                "chat" => {
                    let Some(peer) = v
                        .get("peer")
                        .and_then(|x| x.as_str())
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    else {
                        return write_json_error(stream, 400, "missing string field 'peer'");
                    };
                    let Some(up_to) = v.get("up_to_message_id").and_then(|x| x.as_i64()) else {
                        return write_json_error(stream, 400, "missing integer field 'up_to_message_id'");
                    };
                    match operator::advance_read_mark(ws, &conn, "chat", peer, up_to) {
                        Ok((watermark, at, moved)) => {
                            if moved {
                                version.fetch_add(1, Ordering::Relaxed);
                            }
                            let body = serde_json::json!({
                                "ok": true,
                                "scope": "chat",
                                "peer": peer,
                                "watermark": watermark,
                                "at": at,
                            })
                            .to_string();
                            write_response_maybe_gzip(
                                stream,
                                200,
                                "OK",
                                "application/json",
                                body.as_bytes(),
                                accept_gzip,
                            )
                        }
                        Err(e) => write_json_error(stream, 400, &e.to_string()),
                    }
                }
                "notices" => {
                    let Some(up_to) = v.get("up_to_id").and_then(|x| x.as_i64()) else {
                        return write_json_error(stream, 400, "missing integer field 'up_to_id'");
                    };
                    match usage::mark_notices_read_up_to(&conn, up_to) {
                        Ok((marked, at)) => {
                            if marked > 0 {
                                version.fetch_add(1, Ordering::Relaxed);
                            }
                            let body = serde_json::json!({
                                "ok": true,
                                "scope": "notices",
                                "up_to_id": up_to,
                                "marked": marked,
                                "at": at,
                            })
                            .to_string();
                            write_response_maybe_gzip(
                                stream,
                                200,
                                "OK",
                                "application/json",
                                body.as_bytes(),
                                accept_gzip,
                            )
                        }
                        Err(e) => write_json_error(stream, 400, &e.to_string()),
                    }
                }
                "notice" => {
                    let Some(notice_id) = v.get("notice_id").and_then(|x| x.as_i64()) else {
                        return write_json_error(stream, 400, "missing integer field 'notice_id'");
                    };
                    match usage::mark_notice_read(&conn, notice_id) {
                        Ok((marked, at)) => {
                            if marked > 0 {
                                version.fetch_add(1, Ordering::Relaxed);
                            }
                            let body = serde_json::json!({
                                "ok": true,
                                "scope": "notice",
                                "notice_id": notice_id,
                                "marked": marked,
                                "at": at,
                            })
                            .to_string();
                            write_response_maybe_gzip(
                                stream,
                                200,
                                "OK",
                                "application/json",
                                body.as_bytes(),
                                accept_gzip,
                            )
                        }
                        Err(e) => write_json_error(stream, 400, &e.to_string()),
                    }
                }
                "peer_health" => {
                    let Some(peer) = v
                        .get("peer")
                        .and_then(|x| x.as_str())
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    else {
                        return write_json_error(stream, 400, "missing string field 'peer'");
                    };
                    if !ws.config.peers.contains_key(peer) {
                        return write_json_error(stream, 404, &format!("unknown peer '{peer}'"));
                    }
                    let undo = match v.get("undo") {
                        None | Some(serde_json::Value::Null) => false,
                        Some(serde_json::Value::Bool(b)) => *b,
                        Some(_) => {
                            return write_json_error(stream, 400, "field 'undo' must be a boolean");
                        }
                    };
                    if undo {
                        match tmux::clear_peer_health_dismissal(&conn, peer) {
                            Ok(at) => {
                                version.fetch_add(1, Ordering::Relaxed);
                                let body = serde_json::json!({
                                    "ok": true,
                                    "scope": "peer_health",
                                    "peer": peer,
                                    "undo": true,
                                    "at": at,
                                })
                                .to_string();
                                write_response_maybe_gzip(
                                    stream,
                                    200,
                                    "OK",
                                    "application/json",
                                    body.as_bytes(),
                                    accept_gzip,
                                )
                            }
                            Err(e) => write_json_error(stream, 400, &e.to_string()),
                        }
                    } else {
                        let Some(status) = v
                            .get("status")
                            .and_then(|x| x.as_str())
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                        else {
                            return write_json_error(stream, 400, "missing string field 'status'");
                        };
                        let Some(evidence_hash) = v
                            .get("evidence_hash")
                            .and_then(|x| x.as_str())
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                        else {
                            return write_json_error(
                                stream,
                                400,
                                "missing string field 'evidence_hash'",
                            );
                        };
                        match tmux::dismiss_peer_health(&conn, peer, status, evidence_hash) {
                            Ok(at) => {
                                version.fetch_add(1, Ordering::Relaxed);
                                let body = serde_json::json!({
                                    "ok": true,
                                    "scope": "peer_health",
                                    "peer": peer,
                                    "status": status,
                                    "evidence_hash": evidence_hash,
                                    "undo": false,
                                    "at": at,
                                })
                                .to_string();
                                write_response_maybe_gzip(
                                    stream,
                                    200,
                                    "OK",
                                    "application/json",
                                    body.as_bytes(),
                                    accept_gzip,
                                )
                            }
                            Err(e) => write_json_error(stream, 400, &e.to_string()),
                        }
                    }
                }
                _ => write_json_error(
                    stream,
                    400,
                    "invalid 'scope' (expected 'chat', 'notices', 'notice', or 'peer_health')",
                ),
            }
        }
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
                    write_response_maybe_gzip(
                        stream,
                        200,
                        "OK",
                        "application/json",
                        body.as_bytes(),
                        accept_gzip,
                    )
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
                    write_response_maybe_gzip(
                        stream,
                        200,
                        "OK",
                        "application/json",
                        body.as_bytes(),
                        accept_gzip,
                    )
                }
                Err(e) => write_json_error(stream, 400, &e.to_string()),
            }
        }
        "/api/operator/send" | "/api/operator/chat" => {
            let client_id = v
                .get("client_id")
                .and_then(|x| x.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty());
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

            // §9.7: Optional `attachments: [id, ...]` (max 4 uploaded operator attachments)
            let att_ids: Vec<i64> = match v.get("attachments") {
                None | Some(serde_json::Value::Null) => Vec::new(),
                Some(serde_json::Value::Array(arr)) => {
                    let mut ids = Vec::with_capacity(arr.len());
                    for item in arr {
                        let Some(id) = item.as_i64() else {
                            return write_json_error(
                                stream,
                                400,
                                "field 'attachments' must be an array of integer attachment IDs",
                            );
                        };
                        ids.push(id);
                    }
                    ids
                }
                Some(_) => {
                    return write_json_error(
                        stream,
                        400,
                        "field 'attachments' must be an array of integer attachment IDs",
                    );
                }
            };
            let resolved_atts = match artifact::resolve_attachments_for_send(ws, &conn, &att_ids) {
                Ok(v) => v,
                Err(msg) => return write_json_error(stream, 400, &msg),
            };
            let att_views: Vec<crate::models::ChatAttachmentView> =
                resolved_atts.iter().map(|(a, _)| a.clone()).collect();

            // §9.8: Optional `context_refs: [{ "kind": "...", "id": "..." }]` (max 4 unique valid refs)
            let raw_context_refs: Vec<crate::models::ContextRef> = match v.get("context_refs") {
                None | Some(serde_json::Value::Null) => Vec::new(),
                Some(serde_json::Value::Array(arr)) => {
                    let mut out = Vec::with_capacity(arr.len());
                    for entry in arr {
                        let Some(obj) = entry.as_object() else {
                            return write_json_error(
                                stream,
                                400,
                                "field 'context_refs' must be an array of {kind, id} objects",
                            );
                        };
                        let Some(k) = obj.get("kind").and_then(|x| x.as_str()) else {
                            return write_json_error(
                                stream,
                                400,
                                "each context_ref requires string field 'kind'",
                            );
                        };
                        let id_str = match obj.get("id") {
                            Some(serde_json::Value::String(s)) => s.clone(),
                            Some(serde_json::Value::Number(n)) => n.to_string(),
                            _ => {
                                return write_json_error(
                                    stream,
                                    400,
                                    "each context_ref requires string field 'id'",
                                );
                            }
                        };
                        out.push(crate::models::ContextRef {
                            kind: k.to_string(),
                            id: id_str,
                        });
                    }
                    out
                }
                Some(_) => {
                    return write_json_error(
                        stream,
                        400,
                        "field 'context_refs' must be an array of {kind, id} objects",
                    );
                }
            };
            let resolved_ctx =
                match context::parse_and_validate_context_refs(ws, &conn, &raw_context_refs) {
                    Ok(v) => v,
                    Err(msg) => return write_json_error(stream, 400, &msg),
                };
            let canonical_ctx = context::to_canonical_refs(&resolved_ctx);

            if subject.is_empty() && body_txt.is_empty() && resolved_atts.is_empty() {
                return write_json_error(
                    stream,
                    400,
                    "subject, body, or attachments is required",
                );
            }
            let effective_subject = if subject.is_empty() {
                if !body_txt.is_empty() {
                    // Remove secrets from the whole message first, so the cut can't split one (item #160).
                    let clean = sessions::redact_secrets_for_workspace(ws, body_txt);
                    let first = clean.lines().next().unwrap_or("Operator message").trim();
                    first.chars().take(80).collect::<String>()
                } else {
                    artifact::format_attachments_auto_subject(&att_views)
                }
            } else {
                subject.to_string()
            };
            let body_with_atts = if resolved_atts.is_empty() {
                body_txt.to_string()
            } else {
                let att_lines: Vec<String> = resolved_atts
                    .iter()
                    .map(|(att, abs_path)| artifact::format_attachment_delivery_line(att, abs_path))
                    .collect();
                if body_txt.is_empty() {
                    att_lines.join("\n")
                } else {
                    format!("{body_txt}\n\n{}", att_lines.join("\n"))
                }
            };
            let ctx_header = context::format_context_header(&resolved_ctx);
            let delivered_body = if ctx_header.is_empty() {
                body_with_atts
            } else if body_with_atts.is_empty() {
                ctx_header
            } else {
                format!("{ctx_header}\n\n{body_with_atts}")
            };
            let default_kind = if path == "/api/operator/chat" {
                "chat"
            } else {
                "request"
            };
            let kind = v
                .get("kind")
                .and_then(|x| x.as_str())
                .unwrap_or(default_kind);
            let priority = v.get("priority").and_then(|x| x.as_str()).unwrap_or("high");
            let explicit_item_id = v.get("item_id").and_then(|x| x.as_i64());
            let item_id = explicit_item_id.or_else(|| {
                let item_refs: Vec<i64> = resolved_ctx
                    .iter()
                    .filter(|r| r.kind == "item")
                    .filter_map(|r| r.id.parse::<i64>().ok())
                    .collect();
                if item_refs.len() == 1 {
                    Some(item_refs[0])
                } else {
                    None
                }
            });
            let thread_id = v
                .get("thread_id")
                .and_then(|x| x.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let reply_to = v.get("reply_to").and_then(|x| x.as_i64());

            // I7 + §9.8 + Review #109 I5: Atomic insert-first `client_id` claim inside BEGIN IMMEDIATE.
            // Preserve the EXACT legacy pre-v15 hash when `context_refs` is empty so cached plain-send
            // retries across a hot-swap never get a false 409; use structured v2 canonical hash when
            // `context_refs` is non-empty so different contexts are never conflated.
            if let Some(cid) = client_id {
                let req_hash = compute_operator_send_request_hash(
                    to,
                    kind,
                    priority,
                    subject,
                    body_txt,
                    item_id,
                    thread_id,
                    reply_to,
                    &att_ids,
                    &resolved_ctx,
                );
                match operator::claim_send_dedupe(&mut conn, cid, &req_hash) {
                    Ok(operator::SendDedupeClaim::Acquired) => {}
                    Ok(operator::SendDedupeClaim::Cached(cached)) => {
                        return write_response_maybe_gzip(
                            stream,
                            200,
                            "OK",
                            "application/json",
                            cached.as_bytes(),
                            accept_gzip,
                        );
                    }
                    Ok(operator::SendDedupeClaim::Conflict) => {
                        return write_json_error(
                            stream,
                            409,
                            "client_id already used with a different request payload",
                        );
                    }
                    Err(e) => return write_json_error(stream, 500, &e.to_string()),
                }
            }

            match mail::send_mail_with_attachments_and_context(
                ws,
                &conn,
                mail::SendMailInput {
                    from_peer: "operator",
                    to_target: to,
                    kind,
                    priority,
                    subject: &effective_subject,
                    body: &delivered_body,
                    item_id,
                    tier_hint: None,
                    thread_id,
                    artifact_path: None,
                    allow_nudge: true,
                },
                reply_to,
                client_id,
                &att_ids,
                &canonical_ctx,
            ) {
                Ok(res) => {
                    version.fetch_add(1, Ordering::Relaxed);
                    let body = serde_json::to_string(&res)?;
                    if let Some(cid) = client_id {
                        let _ = operator::complete_send_dedupe(&conn, cid, &body);
                    }
                    write_response_maybe_gzip(
                        stream,
                        200,
                        "OK",
                        "application/json",
                        body.as_bytes(),
                        accept_gzip,
                    )
                }
                Err(e) => {
                    if let Some(cid) = client_id {
                        operator::abort_send_dedupe(&conn, cid);
                    }
                    write_json_error(stream, 400, &e.to_string())
                }
            }
        }
        "/api/push/status" => {
            let Some(endpoint) = v.get("endpoint").and_then(|x| x.as_str()) else {
                return write_json_error(stream, 400, "missing 'endpoint'");
            };
            match push::is_subscribed(&conn, endpoint) {
                Ok(subscribed) => {
                    let body = serde_json::json!({ "subscribed": subscribed }).to_string();
                    write_response(stream, 200, "OK", "application/json", body.as_bytes())
                }
                Err(_) => write_json_error(stream, 500, "could not read whether this device is subscribed"),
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

#[derive(Debug, Clone)]
struct PaneMetaRow {
    peer_id: String,
    content_hash: String,
    width: i64,
    height: i64,
    updated_at: String,
}

enum PanesDelta {
    Unchanged,
    MetaOnly {
        updated_at: BTreeMap<String, String>,
        redaction_rev: String,
    },
    Full {
        fingerprint: String,
        updated_at: BTreeMap<String, String>,
        json: String,
    },
}

/// Opaque deterministic revision of the active secret-literal redaction set (never exposes secrets).
fn compute_redaction_rev(literals: &[String]) -> String {
    let mut sorted: Vec<&str> = literals.iter().map(String::as_str).collect();
    sorted.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
    let mut h = DefaultHasher::new();
    sorted.len().hash(&mut h);
    for lit in sorted {
        lit.len().hash(&mut h);
        lit.hash(&mut h);
    }
    format!("{:016x}", h.finish())
}

fn compute_panes_meta_fingerprint(rows: &[PaneMetaRow], redaction_rev: &str) -> String {
    let mut h = DefaultHasher::new();
    redaction_rev.len().hash(&mut h);
    redaction_rev.hash(&mut h);
    rows.len().hash(&mut h);
    for r in rows {
        r.peer_id.len().hash(&mut h);
        r.peer_id.hash(&mut h);
        r.content_hash.len().hash(&mut h);
        r.content_hash.hash(&mut h);
        r.width.hash(&mut h);
        r.height.hash(&mut h);
    }
    format!("{:016x}", h.finish())
}

fn serialize_pane_rows(
    rows: &[PaneSnapshotRecord],
    literals: &[String],
    redaction_rev: &str,
) -> Result<String> {
    let mut panes = BTreeMap::new();
    for rec in rows {
        let mut p = rec.clone();
        p.ansi_content = sessions::redact_secrets_with_literals(&p.ansi_content, literals);
        p.plain_content = sessions::redact_secrets_with_literals(&p.plain_content, literals);
        panes.insert(p.peer_id.clone(), p);
    }
    Ok(serde_json::to_string(&serde_json::json!({
        "server_time": now_iso(),
        "redaction_rev": redaction_rev,
        "panes": panes,
    }))?)
}

fn read_pane_meta(tx: &Transaction<'_>) -> Result<Vec<PaneMetaRow>> {
    let mut stmt = tx.prepare(
        "SELECT peer_id, content_hash, width, height, updated_at
         FROM pane_snapshots ORDER BY peer_id",
    )?;
    let iter = stmt.query_map([], |r| {
        Ok(PaneMetaRow {
            peer_id: r.get(0)?,
            content_hash: r.get(1)?,
            width: r.get(2)?,
            height: r.get(3)?,
            updated_at: r.get(4)?,
        })
    })?;
    let mut out = Vec::new();
    for r in iter {
        out.push(r?);
    }
    Ok(out)
}

/// The panes with their text: every pane, or with `only` just those ids (by the primary key), so one changed console
/// never loads the text of the others (review #1473).
fn read_pane_bodies(tx: &Transaction<'_>, only: Option<&[&str]>) -> Result<Vec<PaneSnapshotRecord>> {
    let filter = match only {
        None => String::new(),
        Some([]) => return Ok(Vec::new()),
        Some(ids) => format!(" WHERE peer_id IN ({})", vec!["?"; ids.len()].join(", ")),
    };
    let mut stmt = tx.prepare(&format!(
        "SELECT peer_id, ansi_content, plain_content, width, height, content_hash, updated_at
         FROM pane_snapshots{filter} ORDER BY peer_id"
    ))?;
    let iter = stmt.query_map(rusqlite::params_from_iter(only.unwrap_or(&[]).iter()), |r| {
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
    let mut out = Vec::new();
    for r in iter {
        out.push(r?);
    }
    Ok(out)
}

/// Two-phase pane check inside ONE SQLite `BEGIN DEFERRED` read transaction:
/// 1. Read lightweight metadata (`peer_id, content_hash, width, height, updated_at`) and hash
///    with the deterministic `redaction_rev` of active secret literals.
/// 2. Only read & redact terminal bodies (`ansi_content, plain_content`) inside that SAME read
///    transaction when a full `event: panes` push is actually required.
fn poll_panes_delta(
    ws: &Workspace,
    last_fp: Option<&str>,
    last_updated_at: Option<&BTreeMap<String, String>>,
) -> Result<PanesDelta> {
    let mut conn = db::open_workspace_db(ws)?;
    let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Deferred)?;
    let meta_rows = read_pane_meta(&tx)?;
    let mut updated_at = BTreeMap::new();
    for m in &meta_rows {
        updated_at.insert(m.peer_id.clone(), m.updated_at.clone());
    }
    let literals = sessions::collect_known_secret_literals(ws);
    let redaction_rev = compute_redaction_rev(&literals);
    let fingerprint = compute_panes_meta_fingerprint(&meta_rows, &redaction_rev);

    if last_fp == Some(fingerprint.as_str()) {
        if last_updated_at == Some(&updated_at) {
            return Ok(PanesDelta::Unchanged);
        }
        return Ok(PanesDelta::MetaOnly {
            updated_at,
            redaction_rev,
        });
    }

    // Full push required: read bodies inside the exact same read transaction so fingerprint and
    // serialized payload can never diverge across concurrent collector writes.
    let body_rows = read_pane_bodies(&tx, None)?;
    let json = serialize_pane_rows(&body_rows, &literals, &redaction_rev)?;
    Ok(PanesDelta::Full {
        fingerprint,
        updated_at,
        json,
    })
}

pub fn build_panes_json(ws: &Workspace) -> Result<String> {
    match poll_panes_delta(ws, None, None)? {
        PanesDelta::Full { json, .. } => Ok(json),
        _ => unreachable!("poll_panes_delta(None, None) always returns Full"),
    }
}

/// `peers=` and `form=` of `/api/panes` and `/api/panes/stream` (contract rev 4 §12-13). `Err` is the 400 text.
fn pane_query(query: Option<&str>) -> std::result::Result<(Option<Vec<String>>, pane_feed::Form), &'static str> {
    let peers = match parse_query_param(query, "peers") {
        Some(v) => Some(pane_feed::parse_peers(&v)?),
        None => None,
    };
    let form = pane_feed::Form::parse(parse_query_param(query, "form").as_deref())?;
    Ok((peers, form))
}

/// What `/api/panes` answers: `None` body when the client's `If-None-Match` already names this tag.
struct PanesAnswer {
    tag: String,
    body: Option<String>,
}

/// `/api/panes[?peers=][&form=]` (contract rev 4 §13): the named panes (all when `peers` is `None`) with the asked
/// form's text, and a tag made from what the page would draw: content hashes, sizes, the redaction revision and the
/// filter. `updated_at` alone does not change it. The text is read only when the tag does not match, in the same read
/// transaction as the tag.
fn build_panes_answer(
    ws: &Workspace,
    peers: Option<&[String]>,
    form: pane_feed::Form,
    if_none_match: &str,
) -> Result<PanesAnswer> {
    let mut conn = db::open_workspace_db(ws)?;
    let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Deferred)?;
    let named = |id: &String| peers.map_or(true, |p| p.contains(id));
    let meta_rows: Vec<PaneMetaRow> = read_pane_meta(&tx)?.into_iter().filter(|m| named(&m.peer_id)).collect();
    let literals = sessions::collect_known_secret_literals(ws);
    let redaction_rev = compute_redaction_rev(&literals);
    let mut h = DefaultHasher::new();
    compute_panes_meta_fingerprint(&meta_rows, &redaction_rev).hash(&mut h);
    form.as_str().hash(&mut h);
    peers.map(|p| p.join(",")).hash(&mut h);
    let tag = format!("{:016x}", h.finish());
    if etag_matches(if_none_match, &tag) {
        return Ok(PanesAnswer { tag, body: None });
    }
    let mut panes = serde_json::Map::new();
    // Only the panes asked for are read: the ids that exist among the named ones (all of them without `peers`).
    let ids: Vec<&str> = meta_rows.iter().map(|m| m.peer_id.as_str()).collect();
    for mut rec in read_pane_bodies(&tx, peers.map(|_| ids.as_slice()))? {
        rec.ansi_content = sessions::redact_secrets_with_literals(&rec.ansi_content, &literals);
        rec.plain_content = sessions::redact_secrets_with_literals(&rec.plain_content, &literals);
        let id = rec.peer_id.clone();
        let mut v = serde_json::to_value(rec)?;
        if let Some(o) = v.as_object_mut() {
            if !form.ansi() {
                o.remove("ansi_content");
            }
            if !form.plain() {
                o.remove("plain_content");
            }
        }
        panes.insert(id, v);
    }
    let body = serde_json::to_string(&serde_json::json!({
        "server_time": now_iso(),
        "redaction_rev": redaction_rev,
        "panes": panes,
    }))?;
    Ok(PanesAnswer { tag, body: Some(body) })
}

/// `GET /api/panes`: the answer above with `ETag`, `If-None-Match` -> 304, and `Cache-Control: no-store` always
/// (console text is never kept on the device's disk, so the page sends the tag of the copy it holds in memory).
fn serve_panes(
    stream: &mut TcpStream,
    ws: &Workspace,
    query: Option<&str>,
    if_none_match: &str,
    accept_gzip: bool,
    cookie: Option<&str>,
) -> Result<()> {
    let (peers, form) = match pane_query(query) {
        Ok(q) => q,
        Err(msg) => return write_json_error(stream, 400, msg),
    };
    let answer = match build_panes_answer(ws, peers.as_deref(), form, if_none_match) {
        Ok(a) => a,
        Err(e) => return write_json_error(stream, 500, &e.to_string()),
    };
    let etag = format!("W/\"{}\"", answer.tag);
    let mut h = CacheHeaders { etag: Some(&etag), cache_control: "no-store", encoding: None, vary_encoding: true, cookie };
    let Some(body) = answer.body else {
        return write_cacheable(stream, 304, "application/json", b"", &h);
    };
    if accept_gzip && body.len() >= 512 {
        let mut enc = GzEncoder::new(Vec::new(), Compression::fast());
        if enc.write_all(body.as_bytes()).is_ok() {
            if let Ok(gz) = enc.finish() {
                if gz.len() < body.len() {
                    h.encoding = Some("gzip");
                    return write_cacheable(stream, 200, "application/json", &gz, &h);
                }
            }
        }
    }
    write_cacheable(stream, 200, "application/json", body.as_bytes(), &h)
}

/// One pass of `/api/panes/stream` (contract rev 4 §12): the SSE frames to send now for the named peers, given what
/// this stream sent before (`sent`, `sent_rev`), which it updates. Metadata first; the text is read and redacted
/// only for panes whose screen changed, inside the same read transaction.
fn pane_feed_pass(
    ws: &Workspace,
    peers: &[String],
    form: pane_feed::Form,
    sent: &mut BTreeMap<String, pane_feed::PaneText>,
    sent_rev: &mut Option<String>,
) -> Result<Vec<String>> {
    let mut conn = db::open_workspace_db(ws)?;
    let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Deferred)?;
    let meta_rows: Vec<PaneMetaRow> = read_pane_meta(&tx)?.into_iter().filter(|m| peers.contains(&m.peer_id)).collect();
    let literals = sessions::collect_known_secret_literals(ws);
    let redaction_rev = compute_redaction_rev(&literals);
    // A new redaction set: nothing sent before can be built on, so every named pane goes whole.
    let rev_changed = sent_rev.as_deref() != Some(redaction_rev.as_str());
    let screen_changed =
        |m: &PaneMetaRow| rev_changed || !sent.get(&m.peer_id).is_some_and(|s| s.same_screen(&m.content_hash, m.width, m.height));
    let changed: BTreeSet<&str> = meta_rows.iter().filter(|m| screen_changed(m)).map(|m| m.peer_id.as_str()).collect();
    let changed_ids: Vec<&str> = changed.iter().copied().collect();
    let bodies = read_pane_bodies(&tx, Some(&changed_ids))?; // only the changed panes' text is loaded
    // Nothing below can fail, so `sent` is either left as it was (an error above) or matches the frames returned.
    let mut frames = Vec::new();

    let present: BTreeSet<&str> = meta_rows.iter().map(|m| m.peer_id.as_str()).collect();
    let gone: Vec<String> = sent.keys().filter(|p| !present.contains(p.as_str())).cloned().collect();
    for peer in gone {
        sent.remove(&peer);
        frames.push(format!("event: pane_gone\ndata: {}\n\n", serde_json::json!({ "peer_id": peer })));
    }
    for rec in bodies {
        let cur = pane_feed::PaneText {
            content_hash: rec.content_hash,
            width: rec.width,
            height: rec.height,
            updated_at: rec.updated_at,
            ansi: if form.ansi() { sessions::redact_secrets_with_literals(&rec.ansi_content, &literals) } else { String::new() },
            plain: if form.plain() { sessions::redact_secrets_with_literals(&rec.plain_content, &literals) } else { String::new() },
        };
        let prev = if rev_changed { None } else { sent.get(&rec.peer_id) };
        let (name, data) = pane_feed::event(&rec.peer_id, prev, &cur, form, &redaction_rev);
        frames.push(format!("event: {name}\ndata: {data}\n\n"));
        sent.insert(rec.peer_id, cur);
    }
    let mut meta_only: BTreeMap<String, String> = BTreeMap::new();
    for m in meta_rows.iter().filter(|m| !changed.contains(m.peer_id.as_str())) {
        if let Some(s) = sent.get_mut(&m.peer_id) {
            if s.updated_at != m.updated_at {
                s.updated_at = m.updated_at.clone();
                meta_only.insert(m.peer_id.clone(), m.updated_at.clone());
            }
        }
    }
    if !meta_only.is_empty() {
        let meta = serde_json::json!({ "updated_at": meta_only, "redaction_rev": redaction_rev });
        frames.push(format!("event: panes_meta\ndata: {meta}\n\n"));
    }
    *sent_rev = Some(redaction_rev);
    Ok(frames)
}

/// `GET /api/panes/stream?peers=&form=` (contract rev 4 §12, #534): the consoles a page has on screen, whole once
/// and then as line deltas. Same authentication and session re-checks as `/api/stream`.
fn handle_panes_sse_stream(
    stream: &mut TcpStream,
    ws: &Workspace,
    stop: &Arc<AtomicBool>,
    peers: &[String],
    form: pane_feed::Form,
    renew_cookie: Option<&str>,
    sse_auth: Option<&SseStreamAuth>,
) -> Result<()> {
    let _ = stream.set_write_timeout(Some(Duration::from_secs(10)));
    let cookie_line = renew_cookie
        .map(|c| format!("Set-Cookie: {c}\r\n"))
        .unwrap_or_default();
    let headers = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\n{cookie_line}Connection: keep-alive\r\n\r\n"
    );
    stream.write_all(headers.as_bytes())?;
    stream.flush()?;

    let mut sent: BTreeMap<String, pane_feed::PaneText> = BTreeMap::new();
    let mut sent_rev: Option<String> = None;
    let mut ready = false;
    let mut quiet = 0u64;
    let mut failed = 0u32;
    while !stop.load(Ordering::Relaxed) {
        if !sse_session_still_active(ws, sse_auth) {
            break;
        }
        // A pass that cannot read the panes sends nothing. After a few in a row the stream is closed, so the page
        // sees an error and falls back to reading /api/panes, instead of waiting on keepalives (review #1473).
        let mut frames = match pane_feed_pass(ws, peers, form, &mut sent, &mut sent_rev) {
            Ok(frames) => {
                failed = 0;
                frames
            }
            Err(_) => {
                failed += 1;
                if failed >= pane_feed::MAX_FAILED_PASSES {
                    break;
                }
                Vec::new()
            }
        };
        if !ready && sent_rev.is_some() {
            ready = true;
            let have: Vec<&String> = sent.keys().collect();
            frames.push(format!("event: ready\ndata: {}\n\n", serde_json::json!({ "peers": have })));
        }
        if !frames.is_empty() {
            // The text was read after the check above: check again before any of it is written.
            if !sse_session_still_active(ws, sse_auth) {
                break;
            }
            quiet = 0;
            if stream.write_all(frames.concat().as_bytes()).is_err() || stream.flush().is_err() {
                break;
            }
        } else {
            quiet += 1;
            if quiet % 5 == 0 && (stream.write_all(b": keepalive\n\n").is_err() || stream.flush().is_err()) {
                break;
            }
        }
        thread::sleep(Duration::from_millis(1200));
    }
    Ok(())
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
            "SELECT seq, COALESCE(granted_resources_json, resources_json), owner, state, created_at, granted_at, released_at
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
    let secret_literals = sessions::collect_known_secret_literals(ws);
    let mut out = Vec::new();
    for (id, cfg) in &ws.config.peers {
        let Ok(r) = tmux::get_peer_record(conn, id) else {
            continue;
        };
        let unacked: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM messages WHERE to_peer = ?1 AND acked_at IS NULL",
                params![id],
                |row| row.get(0),
            )
            .unwrap_or(0);
        let (waking_unacked, oldest): (i64, Option<String>) = conn
            .query_row(
                &format!(
                    "SELECT COUNT(*), MIN(created_at) FROM messages WHERE to_peer = ?1 AND acked_at IS NULL AND read_at IS NULL AND {}",
                    mail::SQL_WAKING_MAIL_PREDICATE
                ),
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
        let status_evidence = r
            .status_evidence
            .map(|s| sessions::redact_secrets_with_literals(&s, &secret_literals));
        let status_evidence_hash = tmux::compute_status_evidence_hash(status_evidence.as_deref());
        let status_dismissed = tmux::is_peer_status_dismissed(
            &r.status,
            status_evidence_hash.as_deref(),
            r.status_dismissed_status.as_deref(),
            r.status_dismissed_hash.as_deref(),
        );
        out.push(tmux::PeerHealth {
            id: r.id,
            vendor: cfg.vendor.clone(),
            role: r.role,
            cli: cfg.cli.clone(),
            model: cfg.model.clone(),
            supported_tiers: cfg.effective_supported_tiers(),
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
            waking_unacked_count: waking_unacked,
            oldest_unacked_age_secs: oldest_age,
            oldest_unacked_created_at: oldest,
            last_heartbeat_at: r.last_heartbeat_at,
            last_nudge_at: r.last_nudge_at,
            nudge_count: r.nudge_count,
            active_item_id: r.active_item_id,
            diagnostic: r.note,
            status_evidence,
            status_evidence_hash,
            status_dismissed,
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

fn load_token_series(ws: &Workspace, conn: &Connection, hours: i64) -> Result<Vec<TokenBucket>> {
    let since = (Utc::now() - ChronoDuration::hours(hours))
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let mut stmt = conn.prepare(
        "SELECT substr(created_at, 1, 14) || printf('%02d', (CAST(substr(created_at, 15, 2) AS INTEGER) / 5) * 5) || ':00Z' AS bucket,
                peer_id, model,
                COALESCE(SUM(input_tokens), 0),
                COALESCE(SUM(cache_read_tokens), 0),
                COALESCE(SUM(cache_write_tokens), 0),
                COALESCE(SUM(output_tokens), 0),
                COALESCE(SUM(CASE WHEN is_subagent = 1 THEN input_tokens ELSE 0 END), 0),
                COALESCE(SUM(CASE WHEN is_subagent = 1 THEN cache_read_tokens ELSE 0 END), 0),
                COALESCE(SUM(CASE WHEN is_subagent = 1 THEN cache_write_tokens ELSE 0 END), 0),
                COALESCE(SUM(CASE WHEN is_subagent = 1 THEN output_tokens ELSE 0 END), 0)
         FROM token_deltas
         WHERE created_at >= ?1
         GROUP BY bucket, peer_id, model
         ORDER BY bucket ASC, peer_id ASC",
    )?;
    #[derive(Default)]
    struct BucketAcc {
        total_tokens: i64,
        input_tokens: i64,
        output_tokens: i64,
        subagent_tokens: i64,
        total_usd: f64,
        input_usd: f64,
        output_usd: f64,
        subagent_usd: f64,
    }
    let mut agg: std::collections::BTreeMap<(String, String), BucketAcc> =
        std::collections::BTreeMap::new();
    let rows = stmt.query_map(params![since], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, String>(2)?,
            r.get::<_, i64>(3)?,
            r.get::<_, i64>(4)?,
            r.get::<_, i64>(5)?,
            r.get::<_, i64>(6)?,
            r.get::<_, i64>(7)?,
            r.get::<_, i64>(8)?,
            r.get::<_, i64>(9)?,
            r.get::<_, i64>(10)?,
        ))
    })?;
    for r in rows {
        let (bucket, peer_id, model, inp, cr, cw, outp, s_inp, s_cr, s_cw, s_outp) = r?;
        let def_model = ws.config.peers.get(&peer_id).map(|p| p.model.as_str());
        let in_tok = inp + cr + cw;
        let tot_tok = in_tok + outp;
        let sub_tok = s_inp + s_cr + s_cw + s_outp;
        let in_usd = usage::token_cost_usd(&peer_id, &model, def_model, inp, cr, cw, 0);
        let out_usd = usage::token_cost_usd(&peer_id, &model, def_model, 0, 0, 0, outp);
        let tot_usd = in_usd + out_usd;
        let sub_usd = usage::token_cost_usd(&peer_id, &model, def_model, s_inp, s_cr, s_cw, s_outp);
        let entry = agg.entry((bucket, peer_id)).or_default();
        entry.total_tokens += tot_tok;
        entry.input_tokens += in_tok;
        entry.output_tokens += outp;
        entry.subagent_tokens += sub_tok;
        entry.total_usd += tot_usd;
        entry.input_usd += in_usd;
        entry.output_usd += out_usd;
        entry.subagent_usd += sub_usd;
    }
    let round2 = |v: f64| (v * 100.0).round() / 100.0;
    let out = agg
        .into_iter()
        .map(|((bucket, peer_id), a)| TokenBucket {
            bucket,
            peer_id,
            total_tokens: a.total_tokens,
            input_tokens: a.input_tokens,
            output_tokens: a.output_tokens,
            subagent_tokens: a.subagent_tokens,
            total_usd: round2(a.total_usd),
            input_usd: round2(a.input_usd),
            output_usd: round2(a.output_usd),
            subagent_usd: round2(a.subagent_usd),
        })
        .collect();
    Ok(out)
}

// Preserve the existing recent, raw sample contract for GPU tile sparklines
// and older clients. The longer chart has its own compact series below.
fn load_gpu_series(conn: &Connection, limit: i64) -> Result<Vec<GpuSnapshotRecord>> {
    let mut stmt = conn.prepare(
        "SELECT id, host, gpu_index, name, util_pct, mem_used_mb, mem_total_mb, temp_c, power_w, created_at
         FROM gpu_snapshots ORDER BY id DESC LIMIT ?1",
    )?;
    let rows = stmt.query_map(params![limit], |r| Ok(GpuSnapshotRecord {
        id: r.get(0)?, host: r.get(1)?, gpu_index: r.get(2)?, name: r.get(3)?,
        util_pct: r.get(4)?, mem_used_mb: r.get(5)?, mem_total_mb: r.get(6)?, temp_c: r.get(7)?,
        power_w: r.get(8)?, created_at: r.get(9)?,
    }))?;
    let mut out = rows.collect::<rusqlite::Result<Vec<_>>>()?;
    out.reverse();
    Ok(out)
}

/// Four hours of observed per-device minute averages and peaks for the main
/// chart, independent of the recent raw data used by GPU tiles.
/// The GPU history series, computed at most once a minute inside `peerswarm serve` (#528, SQLite audit finding 3: the
/// query costs about 60 ms and only whole minutes are charted). Elsewhere it is always fresh.
fn gpu_history_series_cached(ws: &Workspace, conn: &Connection) -> Result<Arc<Vec<GpuSeriesBucket>>> {
    let now = Utc::now();
    if !crate::serve_cache::enabled() {
        return Ok(Arc::new(load_gpu_history_series(conn, now)?));
    }
    type Slot = Option<(std::path::PathBuf, i64, Arc<Vec<GpuSeriesBucket>>)>;
    static CACHE: std::sync::Mutex<Slot> = std::sync::Mutex::new(None);
    let minute = now.timestamp().div_euclid(60);
    let mut slot = CACHE.lock().unwrap_or_else(|e| e.into_inner());
    if let Some((db, m, rows)) = slot.as_ref() {
        if *db == ws.db_path && *m == minute {
            return Ok(Arc::clone(rows));
        }
    }
    let rows = Arc::new(load_gpu_history_series(conn, now)?);
    *slot = Some((ws.db_path.clone(), minute, Arc::clone(&rows)));
    Ok(rows)
}

fn load_gpu_history_series(conn: &Connection, now: DateTime<Utc>) -> Result<Vec<GpuSeriesBucket>> {
    let cutoff = (now - ChronoDuration::hours(4)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let until = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let mut stmt = conn.prepare(
        "WITH samples AS (
           SELECT host, gpu_index, util_pct, strftime('%Y-%m-%dT%H:%M:00Z', created_at) AS minute
           FROM gpu_snapshots WHERE created_at >= ?1 AND created_at <= ?2
         )
         SELECT host, gpu_index, MAX(minute, ?1), ROUND(AVG(util_pct), 2), MAX(util_pct)
         FROM samples WHERE minute IS NOT NULL
         GROUP BY host, gpu_index, minute ORDER BY minute, host, gpu_index",
    )?;
    let rows = stmt.query_map(params![cutoff, until], |r| {
        Ok(GpuSeriesBucket { host: r.get(0)?, gpu_index: r.get(1)?, created_at: r.get(2)?,
            util_pct: r.get(3)?, util_peak_pct: r.get(4)? })
    })?;
    let mut out = Vec::new();
    for r in rows {
        out.push(r?);
    }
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
        "HTTP/1.1 {status} {reason}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(header.as_bytes())?;
    stream.write_all(body)?;
    stream.flush()?;
    Ok(())
}

/// The literal in `dashboard.html` that the server replaces with [`StaticAssets::version`] (contract §7).
pub const ASSET_VERSION_PLACEHOLDER: &str = "__PEERSWARM_ASSET_V__";

/// One built-in file, prepared once: its bytes, gzip-9 (empty when it doesn't help), brotli-11 once computed, and a
/// content hash for the ETag.
struct StaticAsset {
    raw: Vec<u8>,
    gz: Vec<u8>,
    br: OnceLock<Vec<u8>>,
    hash: String,
    content_type: &'static str,
    compressible: bool,
}

impl StaticAsset {
    fn new(raw: Vec<u8>, content_type: &'static str, compressible: bool) -> Self {
        let gz = if compressible {
            let mut enc = GzEncoder::new(Vec::new(), Compression::best());
            let ok = enc.write_all(&raw).is_ok();
            enc.finish().ok().filter(|g| ok && g.len() < raw.len()).unwrap_or_default()
        } else {
            Vec::new()
        };
        let hash = short_sha256(&raw, 16);
        StaticAsset { raw, gz, br: OnceLock::new(), hash, content_type, compressible }
    }
}

struct StaticAssets {
    html: StaticAsset,
    sw: StaticAsset,
    icon180: StaticAsset,
    icon192: StaticAsset,
    icon512: StaticAsset,
    /// 12 hex of the built-in files: `?v=<version>` on an icon makes it immutable.
    version: String,
}

fn short_sha256(raw: &[u8], hex_len: usize) -> String {
    use sha2::{Digest, Sha256};
    let d = Sha256::digest(raw);
    d.iter().map(|b| format!("{b:02x}")).collect::<String>()[..hex_len].to_string()
}

fn static_assets() -> &'static StaticAssets {
    static ASSETS: OnceLock<StaticAssets> = OnceLock::new();
    ASSETS.get_or_init(|| {
        let mut all = Vec::new();
        for part in [DASHBOARD_HTML.as_bytes(), SW_JS.as_bytes(), ICON_180_PNG, ICON_192_PNG, ICON_512_PNG] {
            all.extend_from_slice(&(part.len() as u64).to_le_bytes());
            all.extend_from_slice(part);
        }
        let version = short_sha256(&all, 12);
        let html = DASHBOARD_HTML.replace(ASSET_VERSION_PLACEHOLDER, &version);
        StaticAssets {
            html: StaticAsset::new(html.into_bytes(), "text/html; charset=utf-8", true),
            sw: StaticAsset::new(SW_JS.as_bytes().to_vec(), "application/javascript; charset=utf-8", true),
            icon180: StaticAsset::new(ICON_180_PNG.to_vec(), "image/png", false),
            icon192: StaticAsset::new(ICON_192_PNG.to_vec(), "image/png", false),
            icon512: StaticAsset::new(ICON_512_PNG.to_vec(), "image/png", false),
            version,
        }
    })
}

fn brotli11(raw: &[u8]) -> Vec<u8> {
    let params = brotli::enc::BrotliEncoderParams { quality: 11, lgwin: 22, ..Default::default() };
    let mut out = Vec::new();
    match brotli::BrotliCompress(&mut &raw[..], &mut out, &params) {
        Ok(_) if out.len() < raw.len() => out,
        _ => Vec::new(),
    }
}

/// Precompress the page and the service worker with brotli; called once in the background by `run_server`. Requests
/// never wait for it: until it is done they get gzip-9.
fn precompress_static_assets() {
    let a = static_assets();
    for asset in [&a.html, &a.sw] {
        let _ = asset.br.get_or_init(|| brotli11(&asset.raw));
    }
}

/// Built-in PWA files (contract §7): ETag + 304, `no-cache` for the page, the service worker and the manifest, a day
/// (or a year with a matching `?v=`) for icons, precompressed bodies.
#[allow(clippy::too_many_arguments)]
fn serve_static_asset(
    stream: &mut TcpStream,
    ws: &Workspace,
    path: &str,
    query: Option<&str>,
    accept_gzip: bool,
    accept_br: bool,
    if_none_match: &str,
) -> Result<()> {
    let a = static_assets();
    let versioned = parse_query_param(query, "v").is_some_and(|v| v == a.version);
    let long_lived = if versioned { "public, max-age=31536000, immutable" } else { "public, max-age=86400" };
    let manifest;
    let (asset, cache_control): (&StaticAsset, &str) = match path {
        "/" | "/index.html" => (&a.html, "no-cache"),
        "/sw.js" => (&a.sw, "no-cache"),
        "/icon-180.png" | "/apple-touch-icon.png" => (&a.icon180, long_lived),
        "/icon-192.png" => (&a.icon192, long_lived),
        "/icon-512.png" => (&a.icon512, long_lived),
        "/manifest.webmanifest" => {
            let icon = |n: u32| format!("/icon-{n}.png?v={}", a.version);
            let body = serde_json::json!({
                "name": format!("PeerSwarm · {}", ws.config.project.name),
                "short_name": "PeerSwarm",
                "description": "Multi-vendor AI swarm Mission Control & Operator Inbox",
                "start_url": "/",
                "scope": "/",
                "display": "standalone",
                "background_color": "#070b16",
                "theme_color": "#070b16",
                "icons": [
                    { "src": icon(192), "sizes": "192x192", "type": "image/png", "purpose": "any maskable" },
                    { "src": icon(512), "sizes": "512x512", "type": "image/png", "purpose": "any maskable" }
                ]
            })
            .to_string();
            manifest = StaticAsset::new(body.into_bytes(), "application/manifest+json; charset=utf-8", true);
            // It carries the workspace's name, which `?v=` (the built-in files) does not cover: always revalidated, by
            // its ETag (#543, review #1495 finding 9).
            (&manifest, "no-cache")
        }
        _ => return write_response(stream, 404, "Not Found", "text/plain", b"Not Found"),
    };
    let etag = format!("W/\"{}\"", asset.hash);
    let mut h = CacheHeaders { etag: Some(&etag), cache_control, encoding: None, vary_encoding: asset.compressible, cookie: None };
    if etag_matches(if_none_match, &asset.hash) {
        return write_cacheable(stream, 304, asset.content_type, b"", &h);
    }
    if let Some(br) = asset.br.get().filter(|b| accept_br && !b.is_empty()) {
        h.encoding = Some("br");
        return write_cacheable(stream, 200, asset.content_type, br, &h);
    }
    if accept_gzip && !asset.gz.is_empty() {
        h.encoding = Some("gzip");
        return write_cacheable(stream, 200, asset.content_type, &asset.gz, &h);
    }
    write_cacheable(stream, 200, asset.content_type, &asset.raw, &h)
}

fn write_response_with_opt_cookie(
    stream: &mut TcpStream,
    status: u16,
    reason: &str,
    content_type: &str,
    body: &[u8],
    accept_gzip: bool,
    set_cookie: Option<&str>,
) -> Result<()> {
    let cookie_line = set_cookie
        .map(|c| format!("Set-Cookie: {c}\r\n"))
        .unwrap_or_default();
    if accept_gzip && body.len() >= 512 {
        let mut enc = GzEncoder::new(Vec::new(), Compression::fast());
        if enc.write_all(body).is_ok() {
            if let Ok(compressed) = enc.finish() {
                if compressed.len() < body.len() {
                    let header = format!(
                        "HTTP/1.1 {status} {reason}\r\nContent-Type: {content_type}\r\nContent-Encoding: gzip\r\nVary: Accept-Encoding\r\nContent-Length: {}\r\nCache-Control: no-store\r\n{cookie_line}Connection: close\r\n\r\n",
                        compressed.len()
                    );
                    stream.write_all(header.as_bytes())?;
                    stream.write_all(&compressed)?;
                    stream.flush()?;
                    return Ok(());
                }
            }
        }
    }
    let header = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nCache-Control: no-store\r\n{cookie_line}Connection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(header.as_bytes())?;
    stream.write_all(body)?;
    stream.flush()?;
    Ok(())
}

fn write_response_maybe_gzip(
    stream: &mut TcpStream,
    status: u16,
    reason: &str,
    content_type: &str,
    body: &[u8],
    accept_gzip: bool,
) -> Result<()> {
    write_response_with_opt_cookie(stream, status, reason, content_type, body, accept_gzip, None)
}

fn status_reason(status: u16) -> &'static str {
    match status {
        200 => "OK",
        201 => "Created",
        304 => "Not Modified",
        202 => "Accepted",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        409 => "Conflict",
        410 => "Gone",
        413 => "Payload Too Large",
        415 => "Unsupported Media Type",
        422 => "Unprocessable Entity",
        429 => "Too Many Requests",
        502 => "Bad Gateway",
        503 => "Service Unavailable",
        504 => "Gateway Timeout",
        _ => "Internal Server Error",
    }
}

fn write_upload_error(stream: &mut TcpStream, err: &artifact::UploadError) -> Result<()> {
    let body = err.to_json_string();
    let reason = status_reason(err.status);
    let header = format!(
        "HTTP/1.1 {} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n",
        err.status,
        body.len()
    );
    stream.write_all(header.as_bytes())?;
    stream.write_all(body.as_bytes())?;
    stream.flush()?;
    Ok(())
}

const MAX_CHUNK_SIZE_LINE_BYTES: usize = 256;
const MAX_CHUNK_TRAILERS_BYTES: usize = 8 * 1024;

/// Read a single strict CRLF-terminated line bounded to at most `max_line_bytes` (including `\r\n`).
/// Fails closed with `400 Bad Request` on premature EOF, missing `\r\n`, or oversize line.
fn read_bounded_crlf_line<R: BufRead>(
    reader: &mut R,
    max_line_bytes: usize,
) -> std::result::Result<Vec<u8>, artifact::UploadError> {
    let mut out = Vec::new();
    loop {
        let buf = reader.fill_buf().map_err(|e| {
            artifact::UploadError::new(400, "bad_request", format!("truncated chunked framing: {e}"))
        })?;
        if buf.is_empty() {
            return Err(artifact::UploadError::new(
                400,
                "bad_request",
                "unexpected EOF in chunked framing",
            ));
        }
        if let Some(nl_pos) = buf.iter().position(|&b| b == b'\n') {
            let take = nl_pos + 1;
            if out.len().saturating_add(take) > max_line_bytes {
                return Err(artifact::UploadError::new(
                    400,
                    "bad_request",
                    "chunked framing line exceeds maximum length",
                ));
            }
            out.extend_from_slice(&buf[..take]);
            reader.consume(take);
            if out.len() < 2 || out[out.len() - 2] != b'\r' {
                return Err(artifact::UploadError::new(
                    400,
                    "bad_request",
                    "chunked framing line missing CRLF terminator",
                ));
            }
            out.truncate(out.len() - 2);
            return Ok(out);
        }
        let avail = buf.len();
        if out.len().saturating_add(avail) > max_line_bytes {
            return Err(artifact::UploadError::new(
                400,
                "bad_request",
                "chunked framing line exceeds maximum length",
            ));
        }
        out.extend_from_slice(buf);
        reader.consume(avail);
    }
}

/// Stream-read a binary upload body strictly capped at `max_bytes` (supports both `Content-Length`
/// and `Transfer-Encoding: chunked`) so oversized bodies fail fast with `413 Payload Too Large`
/// without ever buffering more than `max_bytes`, and malformed chunked framing fails closed with
/// `400 Bad Request` (§9.7, Review #85 I3).
fn read_bounded_upload_body_from_reader<R: BufRead>(
    reader: &mut R,
    content_length_opt: Option<usize>,
    content_length_invalid: bool,
    transfer_encoding: &str,
    max_bytes: usize,
) -> std::result::Result<Vec<u8>, artifact::UploadError> {
    if content_length_invalid {
        return Err(artifact::UploadError::new(
            400,
            "bad_request",
            "invalid Content-Length header",
        ));
    }
    let te_trim = transfer_encoding.trim();
    if !te_trim.is_empty() {
        let is_chunked = te_trim
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .collect::<Vec<_>>()
            == ["chunked"];
        if !is_chunked {
            return Err(artifact::UploadError::new(
                400,
                "bad_request",
                "unsupported Transfer-Encoding header",
            ));
        }
        if content_length_opt.is_some() {
            return Err(artifact::UploadError::new(
                400,
                "bad_request",
                "ambiguous request with both Transfer-Encoding and Content-Length",
            ));
        }

        let mut out = Vec::new();
        loop {
            let line = read_bounded_crlf_line(reader, MAX_CHUNK_SIZE_LINE_BYTES)?;
            if line.iter().any(|&b| b == b'\r' || b == 0) {
                return Err(artifact::UploadError::new(
                    400,
                    "bad_request",
                    "invalid control byte in chunk size header",
                ));
            }
            let line_str = std::str::from_utf8(&line).map_err(|_| {
                artifact::UploadError::new(400, "bad_request", "non-UTF-8 chunk size header")
            })?;
            let size_hex = match line_str.split_once(';') {
                Some((before, _ext)) => before.trim_end_matches([' ', '\t']),
                None => line_str,
            };
            if size_hex.is_empty() || !size_hex.bytes().all(|b| b.is_ascii_hexdigit()) {
                return Err(artifact::UploadError::new(
                    400,
                    "bad_request",
                    "invalid chunk size header",
                ));
            }
            let chunk_len = match usize::from_str_radix(size_hex, 16) {
                Ok(v) => v,
                Err(_) => {
                    return Err(artifact::UploadError::new(
                        413,
                        "payload_too_large",
                        "attachment exceeds 25 MiB limit",
                    ));
                }
            };
            if chunk_len == 0 {
                // Consume bounded CRLF-terminated trailer section ending in an empty CRLF line.
                let mut trailer_bytes = 0usize;
                loop {
                    let remaining_budget = MAX_CHUNK_TRAILERS_BYTES.saturating_sub(trailer_bytes);
                    if remaining_budget < 2 {
                        return Err(artifact::UploadError::new(
                            400,
                            "bad_request",
                            "chunked trailer section exceeds maximum size",
                        ));
                    }
                    let tline = read_bounded_crlf_line(reader, remaining_budget)?;
                    trailer_bytes = trailer_bytes.saturating_add(tline.len() + 2);
                    if tline.is_empty() {
                        return Ok(out);
                    }
                    if tline.iter().any(|&b| b == b'\r' || b == 0) || !tline.contains(&b':') {
                        return Err(artifact::UploadError::new(
                            400,
                            "bad_request",
                            "malformed chunked trailer header",
                        ));
                    }
                }
            }
            if chunk_len > max_bytes || out.len().saturating_add(chunk_len) > max_bytes {
                return Err(artifact::UploadError::new(
                    413,
                    "payload_too_large",
                    "attachment exceeds 25 MiB limit",
                ));
            }
            let mut rem = chunk_len;
            let mut tmp = [0u8; 32 * 1024];
            while rem > 0 {
                let want = rem.min(tmp.len());
                reader.read_exact(&mut tmp[..want]).map_err(|e| {
                    artifact::UploadError::new(
                        400,
                        "bad_request",
                        format!("truncated chunk payload: {e}"),
                    )
                })?;
                out.extend_from_slice(&tmp[..want]);
                rem -= want;
            }
            let mut crlf = [0u8; 2];
            reader.read_exact(&mut crlf).map_err(|e| {
                artifact::UploadError::new(
                    400,
                    "bad_request",
                    format!("truncated chunk payload terminator: {e}"),
                )
            })?;
            if crlf != *b"\r\n" {
                return Err(artifact::UploadError::new(
                    400,
                    "bad_request",
                    "missing CRLF terminator after chunk payload",
                ));
            }
        }
    }

    let Some(cl) = content_length_opt else {
        return Err(artifact::UploadError::new(
            400,
            "bad_request",
            "missing Content-Length header",
        ));
    };
    if cl > max_bytes {
        return Err(artifact::UploadError::new(
            413,
            "payload_too_large",
            "attachment exceeds 25 MiB limit",
        ));
    }
    let mut out = Vec::with_capacity(cl.min(64 * 1024));
    let mut rem = cl;
    let mut tmp = [0u8; 64 * 1024];
    while rem > 0 {
        let want = rem.min(tmp.len());
        reader.read_exact(&mut tmp[..want]).map_err(|e| {
            artifact::UploadError::new(400, "bad_request", format!("truncated upload body: {e}"))
        })?;
        out.extend_from_slice(&tmp[..want]);
        rem -= want;
    }
    Ok(out)
}

fn read_bounded_upload_body(
    reader: &mut impl BufRead,
    content_length_opt: Option<usize>,
    content_length_invalid: bool,
    transfer_encoding: &str,
    max_bytes: usize,
) -> std::result::Result<Vec<u8>, artifact::UploadError> {
    read_bounded_upload_body_from_reader(
        reader,
        content_length_opt,
        content_length_invalid,
        transfer_encoding,
        max_bytes,
    )
}

fn handle_get_operator_attachment(
    stream: &mut TcpStream,
    ws: &Workspace,
    id_raw: &str,
    query: Option<&str>,
    renew_cookie: Option<&str>,
) -> Result<()> {
    let clean_id = id_raw.trim().trim_end_matches('/');
    if clean_id.is_empty() || clean_id.contains('/') {
        return write_json_error(stream, 404, "attachment not found");
    }
    let Ok(id) = clean_id.parse::<i64>() else {
        return write_json_error(stream, 404, "attachment not found");
    };
    if id <= 0 {
        return write_json_error(stream, 404, "attachment not found");
    }
    let conn = db::open_workspace_db(ws)?;
    let Some(view) = artifact::get_operator_attachment(&conn, id)? else {
        return write_json_error(stream, 404, "attachment not found");
    };
    let Some(abs_path) = summarizer::resolve_safe_artifact_path(ws, &view.path) else {
        return write_json_error(stream, 404, "attachment file not found");
    };

    let (bytes, content_type, disposition): (Vec<u8>, String, String) =
        match view.category.as_str() {
            "image" => {
                let raw_w = parse_query_param(query, "w").and_then(|s| s.parse::<u32>().ok());
                let bytes = match artifact::quantize_thumb_width(raw_w) {
                    Some(bucket_w) => artifact::get_or_build_image_thumbnail(&abs_path, &view, bucket_w)
                        .unwrap_or_else(|_| std::fs::read(&abs_path).unwrap_or_default()),
                    None => std::fs::read(&abs_path)?,
                };
                let (ct, ext) = if view.mime == "image/jpeg" {
                    ("image/jpeg", "jpg")
                } else {
                    ("image/png", "png")
                };
                let disp = format!(
                    "inline; filename=\"{}\"",
                    artifact::ascii_safe_disposition_filename(&view.name, "image", ext)
                );
                (bytes, ct.to_string(), disp)
            }
            "text" => {
                let bytes = std::fs::read(&abs_path)?;
                let inline = parse_bool_param(query, "inline");
                let disp = if inline {
                    "inline".to_string()
                } else {
                    format!(
                        "attachment; filename=\"{}\"",
                        artifact::ascii_safe_disposition_filename(&view.name, "text", "txt")
                    )
                };
                // ALWAYS text/plain; charset=utf-8 — never text/html or application/javascript!
                (bytes, "text/plain; charset=utf-8".to_string(), disp)
            }
            "pdf" => {
                let bytes = std::fs::read(&abs_path)?;
                let disp = format!(
                    "attachment; filename=\"{}\"",
                    artifact::ascii_safe_disposition_filename(&view.name, "pdf", "pdf")
                );
                (bytes, "application/pdf".to_string(), disp)
            }
            _ => {
                let bytes = std::fs::read(&abs_path)?;
                let ext = if view.path.to_ascii_lowercase().ends_with(".tar.gz") {
                    "tar.gz"
                } else {
                    std::path::Path::new(&view.path)
                        .extension()
                        .and_then(|s| s.to_str())
                        .unwrap_or("bin")
                };
                let disp = format!(
                    "attachment; filename=\"{}\"",
                    artifact::ascii_safe_disposition_filename(&view.name, "archive", ext)
                );
                (bytes, "application/octet-stream".to_string(), disp)
            }
        };

    let cookie_line = renew_cookie
        .map(|c| format!("Set-Cookie: {c}\r\n"))
        .unwrap_or_default();
    let header = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Disposition: {disposition}\r\nX-Content-Type-Options: nosniff\r\nCache-Control: private, no-store\r\nContent-Security-Policy: default-src 'none'; sandbox\r\n{cookie_line}Content-Length: {}\r\nConnection: close\r\n\r\n",
        bytes.len()
    );
    stream.write_all(header.as_bytes())?;
    stream.write_all(&bytes)?;
    stream.flush()?;
    Ok(())
}

/// "Lock and sign out all devices" (#116), for every logout route. A lock that could not be saved is answered
/// `500 lock_failed` with the cookie left alone, so the page never takes it for a lock.
fn write_lock_response(
    stream: &mut TcpStream,
    conn: &rusqlite::Connection,
    caller: &auth::CallerAuth,
    origin_ctx: &auth::RequestOriginContext,
    has_session_header: bool,
    accept_gzip: bool,
) -> Result<()> {
    // A lock signs out every device, so a cookie alone never starts one: guard CSRF on every route.
    if caller.session.is_some() && caller.token_valid != Some(true) && !has_session_header {
        return write_auth_error(
            stream,
            &auth::AuthError::new(
                403,
                "session_header_required",
                "missing required X-PeerSwarm-Session: 1 header",
            ),
        );
    }
    match auth::logout(conn, caller, origin_ctx) {
        Ok((resp, clear_cookie)) => {
            let body = resp.to_string();
            write_response_with_opt_cookie(
                stream,
                200,
                "OK",
                "application/json",
                body.as_bytes(),
                accept_gzip,
                clear_cookie.as_deref(),
            )
        }
        Err(e) => {
            // The reason stays on the host (the answer to the browser does not carry it).
            eprintln!("peerswarm serve: lock failed, nothing was changed: {e:#}");
            write_auth_error(
                stream,
                &auth::AuthError::new(
                    500,
                    "lock_failed",
                    "The lock could not be saved. Nothing was changed: sessions that worked before still work.",
                ),
            )
        }
    }
}

/// `POST /api/operator/prompt/alerts` (current/recent alerts with redacted trigger evidence) and `.../seen` (acknowledge),
/// items #153/#270. Both need a signed-in browser session and its CSRF header. The operator token isn't enough.
/// POST keeps evidence out of every cache and the read-only proxy.
#[allow(clippy::too_many_arguments)]
fn handle_prompt_post(
    stream: &mut TcpStream,
    ws: &Workspace,
    conn: &Connection,
    caller: &auth::CallerAuth,
    has_session_header: bool,
    seen: bool,
    body: &[u8],
    renew_cookie: Option<&str>,
) -> Result<()> {
    let signed_out = || auth::AuthError::new(401, "session_required", "Sign in on this device to see or mark alerts.");
    let Some(session) = caller.session_token_hash.as_deref().filter(|_| caller.session.is_some()) else {
        return write_auth_error(stream, &signed_out());
    };
    if !has_session_header {
        return write_auth_error(
            stream,
            &auth::AuthError::new(403, "session_header_required", "missing required X-PeerSwarm-Session: 1 header"),
        );
    }
    let body: serde_json::Value = serde_json::from_slice(body).unwrap_or_default();
    let Some(peer) = body["peer"].as_str().filter(|p| ws.config.peers.contains_key(*p)) else {
        return write_auth_error(stream, &auth::AuthError::new(404, "unknown_peer", "unknown coordinator"));
    };
    let active = |c: &Connection| prompt_alerts::session_is_active(ws, c, session);
    let answer = if seen {
        let Some(id) = body["id"].as_str().filter(|id| !id.is_empty()) else {
            return write_auth_error(stream, &auth::AuthError::new(400, "bad_request", "missing alert id"));
        };
        let result = prompt_alerts::mark_seen(ws, conn, peer, id, Utc::now().timestamp(), active);
        let log = match &result {
            Ok(prompt_alerts::Seen::Saved(_)) => "Seen saved",
            Ok(prompt_alerts::Seen::Already(_)) => "Seen was already saved",
            Ok(prompt_alerts::Seen::Changed) => "Seen not saved, because that isn't a current alert for the same process or a retained ended alert",
            Ok(prompt_alerts::Seen::SignedOut) => "Seen not saved, because the session ended",
            Err(_) => "Seen not saved, because of an error",
        };
        db::append_swarm_log(ws, "INFO", "prompt-alert", &format!("'{peer}': {log}"));
        match result {
            Ok(prompt_alerts::Seen::Saved(at)) => serde_json::json!({ "ok": true, "code": "seen", "seen_at": prompt_alerts::iso(at) }),
            Ok(prompt_alerts::Seen::Already(at)) => serde_json::json!({ "ok": true, "code": "already_seen", "seen_at": prompt_alerts::iso(at) }),
            Ok(prompt_alerts::Seen::Changed) => {
                return write_auth_error(stream, &auth::AuthError::new(409, "prompt_changed", "That alert has changed or ended. Check again."));
            }
            Ok(prompt_alerts::Seen::SignedOut) => return write_auth_error(stream, &signed_out()),
            Err(_) => return write_auth_error(stream, &auth::AuthError::new(500, "seen_failed", "Seen could not be saved. Nothing changed.")),
        }
    } else {
        match prompt_alerts::alerts_json(ws, conn, peer) {
            Ok(alerts) => alerts,
            Err(_) => return write_auth_error(stream, &auth::AuthError::new(500, "alerts_failed", "The alerts could not be read.")),
        }
    };
    if !seen && !active(conn) {
        return write_auth_error(stream, &signed_out());
    }
    write_response_with_opt_cookie(stream, 200, "OK", "application/json", answer.to_string().as_bytes(), false, renew_cookie)
}

fn write_auth_error(stream: &mut TcpStream, err: &auth::AuthError) -> Result<()> {
    let body = err.to_json_string();
    let reason = status_reason(err.status);
    let retry_line = err
        .retry_after_secs
        .map(|s| format!("Retry-After: {s}\r\n"))
        .unwrap_or_default();
    let header = format!(
        "HTTP/1.1 {} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nCache-Control: no-store\r\n{retry_line}Connection: close\r\n\r\n",
        err.status,
        body.len()
    );
    stream.write_all(header.as_bytes())?;
    stream.write_all(body.as_bytes())?;
    stream.flush()?;
    Ok(())
}

fn write_terminal_reply(
    stream: &mut TcpStream,
    reply: std::result::Result<serde_json::Value, auth::AuthError>,
    accept_gzip: bool,
    renew_cookie: Option<&str>,
) -> Result<()> {
    match reply {
        Ok(v) => write_response_with_opt_cookie(stream, 200, "OK", "application/json", v.to_string().as_bytes(), accept_gzip, renew_cookie),
        Err(err) => write_auth_error(stream, &err),
    }
}

fn parse_bool_param(query: Option<&str>, key: &str) -> bool {
    parse_query_param(query, key)
        .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
        .unwrap_or(false)
}

fn write_json_error(stream: &mut TcpStream, status: u16, msg: &str) -> Result<()> {
    let body = serde_json::json!({ "error": msg }).to_string();
    let reason = status_reason(status);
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

fn compute_operator_send_request_hash(
    to: &str,
    kind: &str,
    priority: &str,
    subject: &str,
    body_txt: &str,
    item_id: Option<i64>,
    thread_id: Option<&str>,
    reply_to: Option<i64>,
    att_ids: &[i64],
    resolved_ctx: &[crate::models::ContextRefView],
) -> String {
    if resolved_ctx.is_empty() {
        // Exact legacy pre-v15 hash preserved byte-for-byte for plain no-context retries.
        summarizer::content_hash(&format!(
            "{to}|{kind}|{priority}|{subject}|{body_txt}|{thread_id:?}|{reply_to:?}|{att_ids:?}"
        ))
    } else {
        // Review #110 I1: Canonical typed JSON serialization with explicit "v2:" domain tag
        // so free-form field boundaries (|, \0, \n, quotes) can never collide.
        #[derive(Serialize)]
        struct CanonicalSendPayloadV2<'a> {
            to: &'a str,
            kind: &'a str,
            priority: &'a str,
            subject: &'a str,
            body: &'a str,
            item_id: Option<i64>,
            thread_id: Option<&'a str>,
            reply_to: Option<i64>,
            attachments: &'a [i64],
            context_refs: Vec<(&'a str, &'a str)>,
        }
        let payload = CanonicalSendPayloadV2 {
            to,
            kind,
            priority,
            subject,
            body: body_txt,
            item_id,
            thread_id,
            reply_to,
            attachments: att_ids,
            context_refs: resolved_ctx
                .iter()
                .map(|r| (r.kind.as_str(), r.id.as_str()))
                .collect(),
        };
        let encoded = serde_json::to_string(&payload).unwrap_or_default();
        summarizer::content_hash(&format!("v2:{encoded}"))
    }
}

fn hostname_string() -> String {
    std::fs::read_to_string("/etc/hostname")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "localhost".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    /// #585: a cleanup job queued, starting or ending, and a lease ticket taken, granted or released, move the change
    /// fingerprint, so the Hosts page's sweep icons and in-use marks reach an open stream without waiting for the collector.
    #[test]
    fn job_and_ticket_transitions_move_the_change_fingerprint() {
        let tmp = tempfile::tempdir().unwrap();
        let conn = db::open_db(&tmp.path().join("fp.db")).unwrap();
        let mut seen = vec![change_fingerprint(&conn)];
        let mut step = |sql: &str| {
            conn.execute(sql, []).unwrap();
            let fp = change_fingerprint(&conn);
            assert!(!seen.contains(&fp), "{sql} did not change the fingerprint");
            seen.push(fp);
        };
        step("INSERT INTO jobs (name, unit_name, workdir, command, log_path, exit_file, status, started_at) VALUES ('host-gc-apply-kakapo-r1', 'u1', '.', 'x', 'l', 'e', 'queued', 'a')");
        step("UPDATE jobs SET status = 'running' WHERE unit_name = 'u1'");
        step("UPDATE jobs SET status = 'succeeded', finished_at = 'b' WHERE unit_name = 'u1'");
        step("INSERT INTO resource_tickets (resources_json, state, pid, pid_start_ticks, created_at) VALUES ('[\"sparks\"]', 'queued', 1, 1, 'a')");
        step("UPDATE resource_tickets SET state = 'held', granted_at = 'b'");
        step("UPDATE resource_tickets SET state = 'released', released_at = 'c'");
        step("INSERT INTO github_inbox (thread_id, repo, subject_type, number, subject_title, kind, html_url, latest_ext_author, latest_ext_ts, latest_ext_revision, latest_ext_excerpt, status, is_new, seq, updated_at) VALUES ('t1', 'o/r', 'PullRequest', 1, 'T', 'outbound_pr_review', 'https://github.com/o/r/pull/1', 'ext', '2026-12-31T00:00:00Z', 'rev1', 'hi', 'new', 1, 1, '2026-12-31T00:00:00Z')");
        step("UPDATE github_inbox SET status = 'dismissed', is_new = 0, seq = 2 WHERE thread_id = 't1'");
        step("INSERT INTO github_inbox_rules (repo, author_login, author_id, scope, enabled, guidance, created_at, updated_at, updated_by) VALUES ('o/r', 'ext', 123, 'outbound_pr', 1, 'fix it', '2026-12-31T00:00:00Z', '2026-12-31T00:00:00Z', 'cli')");
        step("INSERT OR REPLACE INTO schema_meta (key, value) VALUES ('gh_inbox_poll_status', 'missing_scope')");
    }

    /// #543 (reviews #1495 finding 8, #1496 finding 2): `/api/history` pages come from SQLite (status, cursor, order and
    /// limit in the query) and are exactly the pages the old in-memory filter made, ties on `updated_at` included.
    #[test]
    fn history_pages_from_sql_match_the_in_memory_filter() {
        let tmp = tempfile::tempdir().unwrap();
        let conn = db::open_db(&tmp.path().join("history.db")).unwrap();
        let statuses = ["open", "done", "cancelled", "in_progress", "blocked"];
        let merge_statuses = ["pending", "merged", "rejected", "testing", "approved"];
        for id in 1..=157i64 {
            // Few distinct times, so many rows tie on `updated_at` and the id decides; some times sort before others
            // only bytewise ("2026-12-09T10:00:00Z" < "2026-12-09T10:00:00.5Z").
            let at = format!("2026-12-{:02}T10:00:00{}", 1 + (id * 7) % 9, ["Z", ".5Z", "+08:00"][(id % 3) as usize]);
            conn.execute(
                "INSERT INTO items (id, title, status, created_at, updated_at) VALUES (?1, 't', ?2, ?3, ?3)",
                rusqlite::params![id, statuses[(id % 5) as usize], at],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO merges (id, branch, submitted_by, status, created_at, updated_at) VALUES (?1, 'b', 'agy', ?2, ?3, ?3)",
                rusqlite::params![id, merge_statuses[(id % 5) as usize], at],
            )
            .unwrap();
        }
        let all_items = pm::list_items(&conn, &pm::ItemFilter { include_closed: true, ..Default::default() }).unwrap();
        let all_merges = merge::list_merges(&conn, Some("all")).unwrap();
        let old = |rows: Vec<(String, i64, String)>, keep: &[&str], before: Option<(&str, i64)>, limit: usize| {
            let mut rows: Vec<(String, i64)> = rows
                .into_iter()
                .filter(|(_, _, st)| keep.contains(&st.as_str()))
                .filter(|(at, id, _)| before.is_none_or(|(b_at, b_id)| (at.as_str(), *id) < (b_at, b_id)))
                .map(|(at, id, _)| (at, id))
                .collect();
            rows.sort_by(|a, b| newest_first((&a.0, a.1), (&b.0, b.1)));
            rows.truncate(limit);
            rows
        };
        let items = || all_items.iter().map(|i| (i.updated_at.clone(), i.id, i.status.clone())).collect::<Vec<_>>();
        let merges = || all_merges.iter().map(|m| (m.updated_at.clone(), m.id, m.status.clone())).collect::<Vec<_>>();
        let mut checked = 0;
        for limit in [1usize, 4, 13, 201] {
            for (name, keep) in [("items", &CLOSED_ITEM_STATUSES), ("merges", &FINISHED_MERGE_STATUSES)] {
                // Walk every page from the start, each cursor taken from the last row of the page before.
                let mut before: Option<(String, i64)> = None;
                loop {
                    let b = before.as_ref().map(|(at, id)| (at.as_str(), *id));
                    let got: Vec<(String, i64)> = if name == "items" {
                        pm::list_items_page(&conn, keep, b, limit).unwrap().into_iter().map(|i| (i.updated_at, i.id)).collect()
                    } else {
                        merge::list_merges_page(&conn, keep, b, limit).unwrap().into_iter().map(|m| (m.updated_at, m.id)).collect()
                    };
                    let want = old(if name == "items" { items() } else { merges() }, keep, b, limit);
                    assert_eq!(got, want, "{name} limit={limit} before={before:?}");
                    checked += got.len();
                    match got.last() {
                        Some(last) if got.len() == limit => before = Some(last.clone()),
                        _ => break,
                    }
                }
            }
        }
        assert!(checked > 4 * 2 * 50, "every page of both kinds at every limit: {checked}");
    }

    /// #543 (review #1495 finding 7): a failed build does not use up the change that called for it.
    #[test]
    fn a_failed_stream_build_is_retried_on_the_next_pass() {
        let mut marks = StreamMarks::default();
        let cur = (1, "fp-1", 0);
        assert!(marks.due(cur));
        assert_eq!(marks.look(cur, || Err::<u8, _>(anyhow::anyhow!("database is locked"))), None);
        assert!(marks.due(cur), "the change is still pending after a failed build");
        assert_eq!(marks.look(cur, || Ok(7)), Some(7));
        assert!(!marks.due(cur), "read once it succeeded");
        assert!(marks.due((1, "fp-2", 0)) && marks.due((2, "fp-1", 0)) && marks.due((1, "fp-1", 3)));
    }

    /// #543 (review #1510 finding 1): a read called for by new chat or the first pass, with the marks unchanged,
    /// stays owed after it fails, and is no longer owed once one succeeds.
    #[test]
    fn a_failed_stream_build_with_unchanged_marks_stays_owed() {
        let mut marks = StreamMarks::default();
        let cur = (1, "fp-1", 0);
        assert_eq!(marks.look(cur, || Ok(())), Some(()));
        assert!(!marks.due(cur), "nothing moved");
        // New chat (or the first pass) calls for a read although no mark moved; the build fails.
        assert_eq!(marks.look(cur, || Err::<(), _>(anyhow::anyhow!("database is locked"))), None);
        assert!(marks.due(cur), "the failed read is still owed on the next pass, with no new chat");
        assert_eq!(marks.look(cur, || Ok(())), Some(()));
        assert!(!marks.due(cur));
    }

    #[test]
    fn etags_encodings_and_history_cursors_parse_strictly() {
        let h = "0123456789abcdef";
        for header in ["W/\"0123456789abcdef\"", "\"0123456789abcdef\"", "\"x\", W/\"0123456789abcdef\"", "*"] {
            assert!(etag_matches(header, h), "{header}");
        }
        for header in ["", "W/\"0123456789abcdee\"", "\"0123456789abcdef0\""] {
            assert!(!etag_matches(header, h), "{header}");
        }
        assert!(!etag_matches("*", ""), "an empty hash never matches");
        assert!(accepts_coding("gzip, deflate, br", "br") && accepts_coding("gzip, deflate, br", "gzip"));
        assert!(!accepts_coding("gzip;q=0, br", "gzip") && accepts_coding("gzip;q=0.5", "gzip"));
        assert!(!accepts_coding("x-gzip", "gzip") && !accepts_coding("brotli", "br"));
        let c = history_cursor("2026-12-01T10:00:00Z", 412);
        assert_eq!(parse_history_cursor(&c), Some(("2026-12-01T10:00:00Z".to_string(), 412)));
        assert_eq!(parse_history_cursor("2026-12-01T10:00:00Z"), None);
        assert_eq!(parse_history_cursor("a~b"), None);
        for bad in ["~1", "x2026~1", "2026-12-01T10:00:00Z~0", "2026-12-01T10:00:00Z~-3", "2026 12~1", "2026';--~1", &format!("{}~1", "1".repeat(41))] {
            assert_eq!(parse_history_cursor(bad), None, "{bad}");
        }
        assert_eq!(status_reason(304), "Not Modified");
    }

    #[test]
    fn static_assets_are_prepared_once_with_the_version_in_the_page() {
        let a = static_assets();
        assert_eq!(a.version.len(), 12);
        assert!(!String::from_utf8_lossy(&a.html.raw).contains(ASSET_VERSION_PLACEHOLDER));
        assert!(!a.html.gz.is_empty() && a.html.gz.len() * 2 < a.html.raw.len(), "gzip-9 of the page");
        assert!(a.icon192.gz.is_empty(), "PNGs are not recompressed");
        assert_eq!(a.html.hash.len(), 16);
        assert_ne!(a.html.hash, a.sw.hash);
        let br = brotli11(&a.sw.raw);
        assert!(!br.is_empty() && br.len() < a.sw.raw.len());
        let mut back = Vec::new();
        brotli::BrotliDecompress(&mut &br[..], &mut back).unwrap();
        assert_eq!(back, a.sw.raw);
    }

    /// Summaries use a loopback provider here. With `--no-summarizer`, neither background thread starts.
    #[test]
    fn no_summarizer_starts_no_background_model_work() {
        use clap::Parser;
        let serve = |args: &[&str]| match crate::cli::Cli::try_parse_from([&["peerswarm", "serve"], args].concat()).unwrap().command {
            crate::cli::Commands::Serve { no_summarizer, .. } => no_summarizer,
            _ => unreachable!(),
        };
        assert_eq!((serve(&[]), serve(&["--no-summarizer"])), (false, true), "off unless it's asked for");

        let start = |enable_background_models: bool| {
            let tmp = tempfile::tempdir().unwrap();
            let provider = TcpListener::bind("127.0.0.1:0").unwrap();
            provider.set_nonblocking(true).unwrap();
            std::fs::write(tmp.path().join("example.key"), "example").unwrap();
            std::fs::write(
                tmp.path().join("peerswarm.toml"),
                format!(
                    "[project]\nname = \"t\"\nmaster = \"agy\"\nstate_dir = \"peerswarm.state\"\n[summarizer]\nenabled = true\napi_base = \"http://{}\"\nmodel = \"m\"\n\
                     api_key_env = \"\"\napi_key_file = \"{}\"\n[ocr]\nenabled = false\n[ocr.vendors.example]\n[peers.agy]\ncli = \"agy\"\nvendor = \"example\"\nmodel = \"m\"\n",
                    provider.local_addr().unwrap(),
                    tmp.path().join("example.key").display()
                ),
            )
            .unwrap();
            crate::tmux::enable_process_test_tmux_isolation(); // no live pane, so there's no screen to check
            let ws = Workspace::discover(Some(tmp.path())).unwrap();
            crate::state::init_workspace(&ws, true).unwrap();
            let conn = db::open_workspace_db(&ws).unwrap();
            conn.execute("INSERT INTO items(title, body, status, created_at, updated_at) VALUES('Example', 'An example.', 'in_progress', ?1, ?1)", [now_iso()]).unwrap();
            let (stop, version) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicU64::new(1)));
            let opts = ServeOptions {
                bind: String::new(), port: 0, enable_usage_probe: false, enable_auto_failover: false, enable_watchdog: false,
                enable_gh_watch: false, enable_background_models,
            };
            spawn_background_models(&ws, &opts, &stop, &version);
            (tmp, conn, provider, stop)
        };
        let (_off_dir, off_conn, off_provider, off_stop) = start(false);
        let (_on_dir, on_conn, on_provider, on_stop) = start(true);
        // Wait until both of the normal server's threads have shown that they run.
        let (mut called, deadline) = (false, Instant::now() + Duration::from_secs(20));
        while !(called && crate::ocr::is_worker_alive(&on_conn)) {
            assert!(Instant::now() < deadline, "without the option, both threads start: called={called}");
            called |= on_provider.accept().is_ok();
            thread::sleep(Duration::from_millis(20));
        }
        assert!(off_provider.accept().is_err() && !crate::ocr::is_worker_alive(&off_conn));
        for stop in [on_stop, off_stop] {
            stop.store(true, Ordering::Relaxed);
        }
    }

    #[test]
    fn gpu_series_covers_four_hours_per_device_without_filling_gaps() {
        let tmp = tempfile::tempdir().unwrap();
        let conn = db::open_db(&tmp.path().join("gpu-series.db")).unwrap();
        let now = DateTime::parse_from_rfc3339("2026-11-30T12:00:30Z").unwrap().with_timezone(&Utc);
        let add = |host: &str, gpu: i64, age_secs: i64, util: f64| {
            let at = (now - ChronoDuration::seconds(age_secs)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
            conn.execute("INSERT INTO gpu_snapshots(host,gpu_index,name,util_pct,mem_used_mb,mem_total_mb,temp_c,power_w,created_at)
                VALUES(?1,?2,'fixture',?3,100,1000,50,75,?4)", params![host,gpu,util,at]).unwrap();
        };
        // Cutoff minute is partial; outside-window and future samples are excluded.
        add("raptor", 0, 14401, 99.0);
        add("raptor", 0, 14400, 20.0);
        add("raptor", 0, 14385, 80.0);
        add("spark", 0, 14390, 90.0);
        add("raptor", 0, -1, 99.0);
        for minute in 0..=239 {
            add("raptor", 0, minute * 60, 50.0);
            if minute != 100 { add("spark", 0, minute * 60, 25.0); }
        }
        let raw_before = load_gpu_series(&conn, 120).unwrap();
        let rows = load_gpu_history_series(&conn, now).unwrap();
        assert_eq!(rows.len(), 481);
        let oldest = rows.iter().filter(|r| r.created_at == "2026-11-30T08:00:30Z").collect::<Vec<_>>();
        assert_eq!(oldest.len(), 2);
        assert_eq!(oldest[0].util_pct, 50.0);
        assert_eq!(oldest[0].util_peak_pct, 80.0);
        assert_eq!(oldest[1].util_pct, 90.0);
        assert!(rows.iter().all(|r| r.created_at.as_str() >= "2026-11-30T08:00:30Z" && r.created_at.as_str() <= "2026-11-30T12:00:30Z"));
        assert!(!rows.iter().any(|r| r.host == "spark" && r.created_at == "2026-11-30T10:20:00Z"));
        assert!(rows.windows(2).all(|pair| pair[0].created_at <= pair[1].created_at));
        let serialized = serde_json::to_value(&rows[0]).unwrap();
        assert_eq!(serialized["util_pct"], 50.0);
        assert_eq!(serialized["util_peak_pct"], 80.0);
        // A server restart reads persisted samples; no in-memory counter or
        // fabricated zeros fill the earlier interval.
        let reopened = db::open_db(&tmp.path().join("gpu-series.db")).unwrap();
        assert_eq!(load_gpu_history_series(&reopened, now).unwrap().len(), rows.len());
        assert_eq!(raw_before.len(), 120);
        let raw_after = load_gpu_series(&reopened, 120).unwrap();
        assert_eq!(serde_json::to_value(raw_before).unwrap(), serde_json::to_value(raw_after).unwrap());
    }

    fn read_chunked(raw: &[u8], max_bytes: usize) -> std::result::Result<Vec<u8>, artifact::UploadError> {
        let mut reader = BufReader::new(Cursor::new(raw));
        read_bounded_upload_body_from_reader(&mut reader, None, false, "chunked", max_bytes)
    }

    #[test]
    fn test_chunked_upload_parser_strict_framing_and_bounds() {
        // 1. Valid multi-chunk with extension and valid trailer
        let ok = read_chunked(
            b"4;ext=val\r\nRust\r\n5\r\nRocks\r\n0\r\nX-Trailer: ok\r\n\r\n",
            64,
        )
        .unwrap();
        assert_eq!(ok, b"RustRocks");

        // 2. Malformed chunk sizes (non-hex, leading space, sign, empty) -> 400
        for bad in [
            b"xyz\r\n0\r\n\r\n".as_slice(),
            b" 4\r\ntest\r\n0\r\n\r\n".as_slice(),
            b"+4\r\ntest\r\n0\r\n\r\n".as_slice(),
            b"\r\n0\r\n\r\n".as_slice(),
        ] {
            let err = read_chunked(bad, 64).unwrap_err();
            assert_eq!(err.status, 400, "expected 400 for malformed chunk size");
        }

        // 3. Oversize chunk size line (>256 bytes) -> 400
        let mut long_line = vec![b'0'; 300];
        long_line.extend_from_slice(b"\r\n\r\n");
        assert_eq!(read_chunked(&long_line, 64).unwrap_err().status, 400);

        // 4. Missing CRLF after chunk header (bare LF) -> 400
        assert_eq!(read_chunked(b"4\ntest\r\n0\r\n\r\n", 64).unwrap_err().status, 400);

        // 5. Missing CRLF after chunk payload -> 400
        assert_eq!(read_chunked(b"4\r\ntestXX0\r\n\r\n", 64).unwrap_err().status, 400);
        assert_eq!(read_chunked(b"4\r\ntest\n0\r\n\r\n", 64).unwrap_err().status, 400);

        // 6. Premature EOF (mid-payload, missing terminator, missing final CRLF) -> 400
        assert_eq!(read_chunked(b"4\r\nte", 64).unwrap_err().status, 400);
        assert_eq!(read_chunked(b"4\r\ntest\r\n", 64).unwrap_err().status, 400);
        assert_eq!(read_chunked(b"4\r\ntest\r\n0\r\n", 64).unwrap_err().status, 400);

        // 7. Oversize trailer section (>8 KiB) -> 400
        let mut big_trailer = b"0\r\n".to_vec();
        for _ in 0..200 {
            big_trailer.extend_from_slice(b"X-Pad: 01234567890123456789012345678901234567890123456789\r\n");
        }
        big_trailer.extend_from_slice(b"\r\n");
        assert_eq!(read_chunked(&big_trailer, 64).unwrap_err().status, 400);

        // 8. Cumulative decoded payload overflow -> 413 Payload Too Large
        assert_eq!(
            read_chunked(b"5\r\nhello\r\n6\r\nworld!\r\n0\r\n\r\n", 10)
                .unwrap_err()
                .status,
            413
        );
    }

    #[test]
    fn test_operator_send_request_hash_legacy_compat_and_context_distinction() {
        let legacy_expected = summarizer::content_hash(
            "claude|chat|high||hello|None|None|[]",
        );
        let plain = compute_operator_send_request_hash(
            "claude", "chat", "high", "", "hello", None, None, None, &[], &[],
        );
        assert_eq!(
            plain, legacy_expected,
            "plain no-context send MUST keep exact pre-v15 dedup hash"
        );

        let ctx_a = vec![crate::models::ContextRefView {
            kind: "item".into(),
            id: "1".into(),
            label: None,
            status: None,
            path: None,
        }];
        let ctx_b = vec![crate::models::ContextRefView {
            kind: "item".into(),
            id: "2".into(),
            label: None,
            status: None,
            path: None,
        }];
        let h_a = compute_operator_send_request_hash(
            "claude", "chat", "high", "", "hello", Some(1), None, None, &[], &ctx_a,
        );
        let h_b = compute_operator_send_request_hash(
            "claude", "chat", "high", "", "hello", Some(2), None, None, &[], &ctx_b,
        );
        assert_ne!(plain, h_a);
        assert_ne!(h_a, h_b);

        // Delimiter boundary shifts across free-form subject/body MUST produce distinct v2 hashes (Review #110 I1)
        for (s1, b1, s2, b2) in [
            ("a|b", "c", "a", "b|c"),
            ("a\0b", "c", "a", "b\0c"),
            ("a\nb", "c", "a", "b\nc"),
        ] {
            let h1 = compute_operator_send_request_hash(
                "claude", "chat", "high", s1, b1, Some(1), None, None, &[], &ctx_a,
            );
            let h2 = compute_operator_send_request_hash(
                "claude", "chat", "high", s2, b2, Some(1), None, None, &[], &ctx_a,
            );
            assert_ne!(
                h1, h2,
                "boundary shift ({s1:?},{b1:?}) vs ({s2:?},{b2:?}) must not collide"
            );
        }
    }

    #[test]
    fn test_snapshot_content_hash_ignores_only_the_root_snapshot_id() {
        let hash = |id: Option<&str>, nested: &str, status: &str| {
            let mut v = serde_json::json!({ "items": [{ "id": 1, "status": status, "snapshot_id": nested }], "ocr": { "snapshot_id": nested } });
            if let Some(id) = id {
                v["snapshot_id"] = serde_json::json!(id);
            }
            snapshot_content_hash(&v)
        };
        let base = hash(None, "x", "open");
        assert_eq!(base, hash(Some("aaaaaaaaaaaa:1"), "x", "open"));
        assert_eq!(base, hash(Some("bbbbbbbbbbbb:2"), "x", "open"));
        assert_ne!(base, hash(None, "y", "open"), "a nested field with the same name is data");
        assert_ne!(hash(Some("aaaaaaaaaaaa:1"), "x", "open"), hash(Some("aaaaaaaaaaaa:1"), "x", "done"));
    }

    #[test]
    fn test_snapshot_content_hash_ignores_clock_only_ticks() {
        let base = serde_json::json!({
            "server_time": "2026-12-01T10:00:00Z",
            "budget": { "generated_at": "2026-12-01T10:00:00Z", "cluster": { "active_wip_items": 2 } },
            "peers": [{ "id": "agy", "status": "busy", "oldest_unacked_age_secs": 120 }],
            "ocr": { "providers": [{ "cooldown": { "remaining_secs": 44 } }] },
            "colab": { "orphans": [{ "age_secs": 125 }] },
            "items": [{ "id": 1, "status": "open" }],
        });
        let clock_tick = serde_json::json!({
            "server_time": "2026-12-01T10:00:03Z",
            "budget": { "generated_at": "2026-12-01T10:00:03Z", "cluster": { "active_wip_items": 2 } },
            "peers": [{ "id": "agy", "status": "busy", "oldest_unacked_age_secs": 123 }],
            "ocr": { "providers": [{ "cooldown": { "remaining_secs": 41 } }] },
            "colab": { "orphans": [{ "age_secs": 128 }] },
            "items": [{ "id": 1, "status": "open" }],
        });
        assert_eq!(
            snapshot_content_hash(&base),
            snapshot_content_hash(&clock_tick),
            "pure wall-clock progression must not change snapshot content hash"
        );

        // Self-referential `snapshot_hash` field must not alter the content hash.
        let mut with_self_hash = base.clone();
        with_self_hash["snapshot_hash"] = serde_json::json!("deadbeefcafebabe");
        assert_eq!(
            snapshot_content_hash(&base),
            snapshot_content_hash(&with_self_hash),
            "embedded snapshot_hash must be excluded from content hash"
        );

        // Strict > 900 boundary: 900 stays in the non-alert bucket, 901 enters the alert bucket.
        let mut at_900 = base.clone();
        at_900["peers"][0]["oldest_unacked_age_secs"] = serde_json::json!(900);
        assert_eq!(
            snapshot_content_hash(&base),
            snapshot_content_hash(&at_900),
            "age == 900 must stay in the non-alert bucket matching UI `> 900` predicate"
        );

        let mut at_901 = base.clone();
        at_901["peers"][0]["oldest_unacked_age_secs"] = serde_json::json!(901);
        assert_ne!(
            snapshot_content_hash(&at_900),
            snapshot_content_hash(&at_901),
            "crossing strict 900 -> 901 unread-mail alert threshold must invalidate hash"
        );

        let mut next_alert_minute = at_901.clone();
        next_alert_minute["peers"][0]["oldest_unacked_age_secs"] = serde_json::json!(965);
        assert_ne!(
            snapshot_content_hash(&at_901),
            snapshot_content_hash(&next_alert_minute),
            "minute progression above 900s must invalidate hash"
        );

        let mut status_changed = base.clone();
        status_changed["items"][0]["status"] = serde_json::json!("done");
        assert_ne!(
            snapshot_content_hash(&base),
            snapshot_content_hash(&status_changed),
            "real state change must invalidate snapshot content hash"
        );
    }

    #[test]
    fn test_534_pane_bodies_are_read_only_for_the_ids_asked() {
        let mut conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE pane_snapshots (peer_id TEXT PRIMARY KEY, ansi_content TEXT NOT NULL, plain_content TEXT NOT NULL,
               width INTEGER NOT NULL, height INTEGER NOT NULL, content_hash TEXT NOT NULL, updated_at TEXT NOT NULL);
             INSERT INTO pane_snapshots VALUES ('agy', 'a-ansi', 'a-plain', 80, 50, 'ha', 't1'), ('claude', 'c-ansi', 'c-plain', 80, 50, 'hc', 't2'),
               ('codex', 'x-ansi', 'x-plain', 120, 40, 'hx', 't3');",
        )
        .unwrap();
        let tx = conn.transaction().unwrap();
        let ids = |rows: &[PaneSnapshotRecord]| rows.iter().map(|r| r.peer_id.clone()).collect::<Vec<_>>();
        assert_eq!(ids(&read_pane_bodies(&tx, None).unwrap()), ["agy", "claude", "codex"]);
        let one = read_pane_bodies(&tx, Some(&["claude"])).unwrap();
        assert_eq!(ids(&one), ["claude"]);
        assert_eq!((one[0].ansi_content.as_str(), one[0].plain_content.as_str(), one[0].content_hash.as_str()), ("c-ansi", "c-plain", "hc"));
        assert_eq!(ids(&read_pane_bodies(&tx, Some(&["codex", "agy", "nobody", "a' OR 1=1 --"])).unwrap()), ["agy", "codex"]);
        assert!(read_pane_bodies(&tx, Some(&[])).unwrap().is_empty(), "no id asked: no row, and no query");
        // The query itself names only the ids asked (by the primary key), not every row.
        let plan: String = tx
            .query_row("EXPLAIN QUERY PLAN SELECT ansi_content FROM pane_snapshots WHERE peer_id IN (?1) ORDER BY peer_id", ["claude"], |r| r.get(3))
            .unwrap();
        assert!(plan.contains("SEARCH") && !plan.contains("SCAN"), "{plan}");
    }

    #[test]
    fn test_panes_fingerprint_invalidates_on_redaction_literals() {
        let rows = vec![PaneMetaRow {
            peer_id: "agy".to_string(),
            content_hash: "raw-hash-1".to_string(),
            width: 120,
            height: 40,
            updated_at: "2026-12-01T10:00:00Z".to_string(),
        }];
        let rev_none = compute_redaction_rev(&[]);
        let rev_one = compute_redaction_rev(&["sk-test-1234567890".to_string()]);
        let rev_two_a = compute_redaction_rev(&[
            "sk-test-1234567890".to_string(),
            "ghp_anothersecret1".to_string(),
        ]);
        // Equal-length literals supplied in reverse order must hash identically (deterministic tie-breaker).
        let rev_two_b = compute_redaction_rev(&[
            "ghp_anothersecret1".to_string(),
            "sk-test-1234567890".to_string(),
        ]);
        assert_eq!(rev_two_a, rev_two_b, "equal-length literals in different input order must yield identical redaction_rev");

        let fp_none = compute_panes_meta_fingerprint(&rows, &rev_none);
        let fp_one = compute_panes_meta_fingerprint(&rows, &rev_one);
        let fp_two = compute_panes_meta_fingerprint(&rows, &rev_two_a);
        assert_ne!(fp_none, fp_one, "reloading a secret literal must invalidate pane fingerprint");
        assert_ne!(fp_one, fp_two, "changing secret literal set must invalidate pane fingerprint");
        // Pure updated_at refresh with identical raw hash and literals must preserve fingerprint.
        let mut rows_newer = rows.clone();
        rows_newer[0].updated_at = "2026-12-01T10:00:03Z".to_string();
        assert_eq!(fp_one, compute_panes_meta_fingerprint(&rows_newer, &rev_one));
    }

    #[test]
    fn test_load_token_series_5m_buckets_and_input_output_split() {
        let dir = tempfile::tempdir().unwrap();
        let toml = r#"[project]
name = "tok-series"
state_dir = "peerswarm.state"
master = "agy"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-high"

[peers.codex]
cli = "codex"
vendor = "openai"
model = "gpt-6.2-sol"
"#;
        std::fs::write(dir.path().join("peerswarm.toml"), toml).unwrap();
        let ws = crate::config::Workspace::load_from_root(dir.path().to_path_buf()).unwrap();
        std::fs::create_dir_all(&ws.work_dir).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();

        // Place two deltas into adjacent 5-minute buckets (:00 and :05) within the last hour.
        let base_hr = (Utc::now() - ChronoDuration::minutes(30))
            .format("%Y-%m-%dT%H")
            .to_string();
        let t_a = format!("{base_hr}:02:15Z");
        let t_b = format!("{base_hr}:04:50Z");
        let t_c = format!("{base_hr}:07:12Z");

        conn.execute(
            "INSERT INTO token_deltas
                (peer_id, account_id, model, session_id, is_subagent,
                 input_tokens, cache_read_tokens, cache_write_tokens, output_tokens, thinking_tokens, created_at)
             VALUES
                ('codex', 'default', 'gpt-6.2-sol', 's1', 1, 100000, 900000, 0, 50000, 10000, ?1),
                ('codex', 'default', 'gpt-6.2-sol', 's1', 0, 200000, 0, 0, 10000, 0, ?2),
                ('codex', 'default', 'gpt-6.2-sol', 's1', 1, 50000, 50000, 0, 25000, 5000, ?3)",
            params![t_a, t_b, t_c],
        )
        .unwrap();

        let series = load_token_series(&ws, &conn, 12).unwrap();
        assert_eq!(series.len(), 2, "expected 2 distinct 5-minute buckets: {series:?}");
        assert_eq!(series[0].bucket, format!("{base_hr}:00:00Z"));
        assert_eq!(series[1].bucket, format!("{base_hr}:05:00Z"));

        assert_eq!(series[0].input_tokens, 1_200_000);
        assert_eq!(series[0].output_tokens, 60_000);
        assert_eq!(series[0].total_tokens, 1_260_000);
        assert!(series[0].input_usd > 0.0);
        assert!(series[0].output_usd > 0.0);
        assert!(
            ((series[0].input_usd + series[0].output_usd) - series[0].total_usd).abs() <= 0.02,
            "usd split must sum to total: {:?}",
            series[0]
        );

        assert_eq!(series[1].input_tokens, 100_000);
        assert_eq!(series[1].output_tokens, 25_000);
        assert_eq!(series[1].total_tokens, 125_000);
    }

    #[test]
    fn watch_held_change_logs_only_on_transitions() {
        let dir = tempfile::tempdir().unwrap();
        let toml = r#"[project]
name = "watch-log-test"
state_dir = "peerswarm.state"
master = "agy"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"
"#;
        std::fs::write(dir.path().join("peerswarm.toml"), toml).unwrap();
        let ws = crate::config::Workspace::load_from_root(dir.path().to_path_buf()).unwrap();
        std::fs::create_dir_all(&ws.work_dir).unwrap();

        let mut prev = std::collections::BTreeMap::new();
        let empty = crate::watch::WatchEvalSummary::default();
        // Steady empty state logs nothing.
        log_watch_held_change(&ws, &empty, Some(&mut prev));
        assert!(!ws.swarm_log_path.exists());

        // Transition to breaker-held logs once as WARN; repeating identical state logs nothing.
        let mut held = crate::watch::WatchEvalSummary::default();
        held.held_reasons.insert("breaker_open".to_string(), 2);
        log_watch_held_change(&ws, &held, Some(&mut prev));
        log_watch_held_change(&ws, &held, Some(&mut prev));
        let log1 = std::fs::read_to_string(&ws.swarm_log_path).unwrap();
        let lines1: Vec<&str> = log1.lines().collect();
        assert_eq!(lines1.len(), 1, "{log1}");
        assert!(lines1[0].contains("[WARN ] [watch] Watch eval holding 2 watch(es): breaker_open=2"), "{log1}");

        // Clearing back to empty logs once as INFO; steady empty logs nothing more.
        log_watch_held_change(&ws, &empty, Some(&mut prev));
        log_watch_held_change(&ws, &empty, Some(&mut prev));
        let log2 = std::fs::read_to_string(&ws.swarm_log_path).unwrap();
        let lines2: Vec<&str> = log2.lines().collect();
        assert_eq!(lines2.len(), 2, "{log2}");
        assert!(lines2[1].contains("[INFO ] [watch] Watch holds cleared (0 held)"), "{log2}");
    }
}
