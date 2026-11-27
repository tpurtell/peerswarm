use crate::config::{expand_env_value, AccountConfig, PeerConfig, Workspace};
use crate::db::log_event;
use crate::models::{now_iso, PeerRecord};
use crate::proc_util::{is_process_alive, process_tree};
use crate::state::SessionsStore;
use anyhow::{bail, Context, Result};
use regex::Regex;
use rusqlite::{params, Connection, OptionalExtension};
use serde::Serialize;
use std::process::Command;
use std::sync::OnceLock;
use std::thread;
use std::time::Duration;

#[derive(Debug, Clone, Serialize)]
pub struct PeerHealth {
    pub id: String,
    pub vendor: String,
    pub role: String,
    pub cli: String,
    pub model: String,
    pub active_account_id: Option<String>,
    pub tmux_target: String,
    pub pane_alive: bool,
    pub pane_pid: Option<i64>,
    pub child_count: usize,
    pub waiter_alive: bool,
    pub status: String,
    pub breaker_state: String,
    pub breaker_reason: Option<String>,
    pub unacked_count: i64,
    pub oldest_unacked_age_secs: Option<i64>,
    pub last_heartbeat_at: Option<String>,
    pub last_nudge_at: Option<String>,
    pub nudge_count: i64,
    pub active_item_id: Option<i64>,
    pub diagnostic: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct LaunchPlan {
    pub peer_id: String,
    pub cli: String,
    pub account_id: String,
    pub tmux_target: String,
    pub worktree: String,
    pub session_id: String,
    pub resumed: bool,
    pub argv: Vec<String>,
    pub post_start_commands: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct NudgeOutcome {
    pub peer_id: String,
    pub nudged: bool,
    pub reason: String,
}

fn tmux_cmd(args: &[&str]) -> Result<std::process::Output> {
    Command::new("tmux")
        .args(args)
        .output()
        .with_context(|| format!("failed executing tmux {:?}", args))
}

pub fn tmux_available() -> bool {
    Command::new("tmux")
        .arg("-V")
        .output()
        .map(|o| o.status.success())
        .unwrap_or(false)
}

pub fn build_launch_plan(
    ws: &Workspace,
    peer_id: &str,
    peer: &PeerConfig,
    account: Option<&AccountConfig>,
    sessions: &mut SessionsStore,
    fresh: bool,
) -> LaunchPlan {
    let worktree = ws.peer_main_worktree(peer_id);
    let wt_path = if worktree.exists() {
        worktree
    } else {
        ws.repo_root.clone()
    };

    let existing_session = if fresh {
        None
    } else {
        peer.session_id
            .clone()
            .or_else(|| sessions.peers.get(peer_id).cloned())
    };
    let resumed = existing_session.is_some();
    let session_id = existing_session.unwrap_or_else(|| uuid::Uuid::new_v4().to_string());

    let account_id = account
        .map(|a| a.id.clone())
        .unwrap_or_else(|| "default".to_string());
    let exe = account
        .and_then(|a| a.executable.clone())
        .or_else(|| peer.executable.clone())
        .unwrap_or_else(|| peer.cli.clone());
    let mut argv = vec![exe];

    let mut add_dirs: Vec<String> = vec![
        ws.repo_root.display().to_string(),
        ws.state_dir.display().to_string(),
    ];
    for extra in &peer.add_dirs {
        let p = if extra.starts_with('/') {
            extra.clone()
        } else {
            ws.repo_root.join(extra).display().to_string()
        };
        if !add_dirs.contains(&p) {
            add_dirs.push(p);
        }
    }

    match peer.cli.as_str() {
        "agy" => {
            if resumed {
                // If an explicit Antigravity conversation ID was pinned/recorded, resume it;
                // otherwise continue the most recent conversation in this worktree.
                if peer.session_id.is_some() {
                    argv.extend(["--conversation".to_string(), session_id.clone()]);
                } else {
                    argv.push("--continue".to_string());
                }
            }
            if !peer.model.is_empty() {
                argv.extend(["--model".to_string(), peer.model.clone()]);
            }
            if let Some(eff) = &peer.effort {
                // Only pass --effort if the model ID does not already embed an effort suffix
                let has_suffix = ["-low", "-medium", "-high", "-xhigh", "-max"]
                    .iter()
                    .any(|s| peer.model.ends_with(s));
                if !has_suffix {
                    argv.extend(["--effort".to_string(), eff.clone()]);
                }
            }
            if peer.yolo {
                argv.push("--dangerously-skip-permissions".to_string());
            }
            if peer.remote_control {
                argv.push("--remote-control".to_string());
            }
            for d in &add_dirs {
                argv.extend(["--add-dir".to_string(), d.clone()]);
            }
            argv.extend(peer.extra_args.clone());
        }
        "claude" => {
            if resumed {
                argv.extend(["--resume".to_string(), session_id.clone()]);
            } else {
                argv.extend(["--session-id".to_string(), session_id.clone()]);
                let display_name = peer
                    .remote_control_name
                    .clone()
                    .unwrap_or_else(|| format!("{}-{peer_id}", ws.config.project.name));
                argv.extend(["--name".to_string(), display_name]);
            }
            if !peer.model.is_empty() {
                argv.extend(["--model".to_string(), peer.model.clone()]);
            }
            if let Some(eff) = &peer.effort {
                argv.extend(["--effort".to_string(), eff.clone()]);
            }
            if peer.yolo {
                argv.push("--dangerously-skip-permissions".to_string());
            }
            if peer.remote_control {
                argv.push("--remote-control".to_string());
                if let Some(rc_name) = &peer.remote_control_name {
                    argv.push(rc_name.clone());
                }
            }
            for d in &add_dirs {
                argv.extend(["--add-dir".to_string(), d.clone()]);
            }
            argv.extend(peer.extra_args.clone());
        }
        "codex" => {
            if resumed {
                argv.push("resume".to_string());
                if peer.session_id.is_some() {
                    argv.push(session_id.clone());
                } else {
                    argv.push("--last".to_string());
                }
            }
            if !peer.model.is_empty() {
                argv.extend(["-m".to_string(), peer.model.clone()]);
            }
            if let Some(eff) = &peer.effort {
                argv.extend(["-c".to_string(), format!("model_reasoning_effort=\"{eff}\"")]);
            }
            if peer.yolo {
                argv.push("--dangerously-bypass-approvals-and-sandbox".to_string());
            }
            argv.extend(["-C".to_string(), wt_path.display().to_string()]);
            for d in &add_dirs {
                argv.extend(["--add-dir".to_string(), d.clone()]);
            }
            argv.extend(peer.extra_args.clone());
        }
        _ => {
            argv.extend(peer.extra_args.clone());
        }
    }

    if let Some(acc) = account {
        argv.extend(acc.extra_args.clone());
    }

    let mut post_cmds = peer.post_start_commands.clone();
    if let Some(act) = &peer.activate_prompt {
        if !act.trim().is_empty() {
            post_cmds.push(act.clone());
        }
    }

    LaunchPlan {
        peer_id: peer_id.to_string(),
        cli: peer.cli.clone(),
        account_id,
        tmux_target: ws.tmux_target_for(peer_id),
        worktree: wt_path.display().to_string(),
        session_id,
        resumed,
        argv,
        post_start_commands: post_cmds,
    }
}

pub fn launch_peers(
    ws: &Workspace,
    conn: &Connection,
    peer_filter: Option<&str>,
    fresh: bool,
    dry_run: bool,
    send_activate: bool,
    no_dashboard: bool,
) -> Result<Vec<LaunchPlan>> {
    if !dry_run && !tmux_available() {
        bail!("tmux is required on PATH to launch peerswarm coordinators");
    }
    let mut sessions = SessionsStore::load(&ws.sessions_path);
    let peer_ids: Vec<String> = match peer_filter {
        Some(id) => {
            if !ws.config.peers.contains_key(id) {
                bail!("unknown peer '{}'", id);
            }
            vec![id.to_string()]
        }
        None => {
            // Launch master first so window 0 is the master coordinator
            let mut ids = vec![ws.config.project.master.clone()];
            for k in ws.config.peers.keys() {
                if k != &ws.config.project.master {
                    ids.push(k.clone());
                }
            }
            ids
        }
    };

    let mut plans = Vec::new();
    for peer_id in &peer_ids {
        let peer = &ws.config.peers[peer_id];
        let active_acc_id = crate::accounts::active_account_id(conn, peer_id)?;
        let active_acc = peer.find_account(&active_acc_id);
        let mut plan = build_launch_plan(
            ws,
            peer_id,
            peer,
            active_acc.as_ref(),
            &mut sessions,
            fresh,
        );
        if send_activate && peer.activate_prompt.is_none() {
            plan.post_start_commands.push(format!(
                "activate peerswarm (peer id: {peer_id}; run `peerswarm activate --peer {peer_id}`)"
            ));
        }
        plans.push(plan);
    }

    if dry_run {
        return Ok(plans);
    }

    for plan in &plans {
        let peer = &ws.config.peers[&plan.peer_id];
        let active_acc = peer.find_account(&plan.account_id);
        let (sess_name, win_name) = ws.tmux_session_for(&plan.peer_id);
        let shell_cmd = render_shell_command(ws, &plan.peer_id, peer, active_acc.as_ref(), &plan.argv);

        let session_exists = tmux_cmd(&["has-session", "-t", &sess_name])
            .map(|o| o.status.success())
            .unwrap_or(false);

        if !session_exists {
            let mut args: Vec<String> = vec![
                "new-session".into(),
                "-d".into(),
                "-s".into(),
                sess_name.clone(),
                "-c".into(),
                plan.worktree.clone(),
            ];
            if let Some(w) = &win_name {
                args.push("-n".into());
                args.push(w.clone());
            }
            args.push(shell_cmd.clone());
            let arg_refs: Vec<&str> = args.iter().map(String::as_str).collect();
            let out = tmux_cmd(&arg_refs)?;
            if !out.status.success() {
                bail!(
                    "tmux new-session failed for {}: {}",
                    plan.peer_id,
                    String::from_utf8_lossy(&out.stderr).trim()
                );
            }
            if ws.config.tmux.remain_on_exit {
                let _ = tmux_cmd(&["set-option", "-t", &sess_name, "remain-on-exit", "on"]);
            }
        } else if let Some(w) = &win_name {
            let target = format!("{sess_name}:{w}");
            let win_exists = tmux_cmd(&["list-windows", "-t", &sess_name, "-F", "#{window_name}"])
                .map(|o| {
                    o.status.success()
                        && String::from_utf8_lossy(&o.stdout)
                            .lines()
                            .any(|line| line.trim() == w)
                })
                .unwrap_or(false);
            if win_exists {
                // If pane is dead, respawn it; if already alive, leave running and warn
                let pane_dead = pane_info(&target).map(|(d, _)| d).unwrap_or(true);
                if pane_dead {
                    let out = tmux_cmd(&[
                        "respawn-pane",
                        "-k",
                        "-t",
                        &target,
                        "-c",
                        &plan.worktree,
                        &shell_cmd,
                    ])?;
                    if !out.status.success() {
                        bail!(
                            "tmux respawn-pane failed for {}: {}",
                            plan.peer_id,
                            String::from_utf8_lossy(&out.stderr).trim()
                        );
                    }
                } else {
                    eprintln!(
                        "peerswarm: {} is already alive in tmux target {}; skipping launch (use `peerswarm stop --peer {}` first to relaunch)",
                        plan.peer_id, target, plan.peer_id
                    );
                    continue;
                }
            } else {
                let out = tmux_cmd(&[
                    "new-window",
                    "-d",
                    "-t",
                    &sess_name,
                    "-n",
                    w,
                    "-c",
                    &plan.worktree,
                    &shell_cmd,
                ])?;
                if !out.status.success() {
                    bail!(
                        "tmux new-window failed for {}: {}",
                        plan.peer_id,
                        String::from_utf8_lossy(&out.stderr).trim()
                    );
                }
            }
        } else {
            // Separate sessions layout and session exists
            let pane_dead = pane_info(&sess_name).map(|(d, _)| d).unwrap_or(true);
            if pane_dead {
                let _ = tmux_cmd(&[
                    "respawn-pane",
                    "-k",
                    "-t",
                    &sess_name,
                    "-c",
                    &plan.worktree,
                    &shell_cmd,
                ]);
            } else {
                eprintln!(
                    "peerswarm: {} is already alive in tmux session {}; skipping launch",
                    plan.peer_id, sess_name
                );
                continue;
            }
        }

        sessions
            .peers
            .insert(plan.peer_id.clone(), plan.session_id.clone());
        let pane_pid = pane_info(&plan.tmux_target).and_then(|(dead, pid)| (!dead).then_some(pid));
        conn.execute(
            "UPDATE peers SET
                session_id = ?1,
                tmux_target = ?2,
                pane_pid = ?3,
                status = 'starting',
                breaker_state = 'closed',
                breaker_reason = NULL,
                breaker_tripped_at = NULL,
                last_seen_at = ?4
             WHERE id = ?5",
            params![
                plan.session_id,
                plan.tmux_target,
                pane_pid,
                now_iso(),
                plan.peer_id
            ],
        )?;
        log_event(
            conn,
            "peer.launch",
            &plan.peer_id,
            &format!(
                "Launched {} ({}) in tmux target {}",
                plan.peer_id, plan.cli, plan.tmux_target
            ),
            None,
        )?;
    }

    sessions.save(&ws.sessions_path)?;

    // Send post-start commands (e.g. /remote-control or initial activate prompt)
    let has_post = plans.iter().any(|p| !p.post_start_commands.is_empty());
    if has_post {
        thread::sleep(Duration::from_millis(ws.config.tmux.post_start_delay_ms));
        for plan in &plans {
            if plan.post_start_commands.is_empty() {
                continue;
            }
            for cmd in &plan.post_start_commands {
                send_tmux_line(&plan.tmux_target, cmd)?;
                thread::sleep(Duration::from_millis(1200));
            }
        }
    }

    // Auto-start persistent collector + read-only LAN web dashboard whenever the swarm launches
    if !no_dashboard && ws.config.dashboard.enabled {
        if let Err(err) = ensure_dashboard_window(ws) {
            eprintln!("peerswarm: warning: failed starting dashboard window: {err:#}");
        }
    }

    Ok(plans)
}

/// Relaunch an already-configured peer pane on its current active account (preserving `--resume`).
/// Returns `true` if a live tmux pane was respawned, `false` if no tmux session existed yet.
pub fn relaunch_peer_with_active_account(
    ws: &Workspace,
    conn: &Connection,
    peer_id: &str,
) -> Result<bool> {
    if !tmux_available() {
        return Ok(false);
    }
    let peer = ws
        .config
        .peers
        .get(peer_id)
        .ok_or_else(|| anyhow::anyhow!("unknown peer '{peer_id}'"))?;
    let target = ws.tmux_target_for(peer_id);
    if pane_info(&target).is_none() {
        return Ok(false);
    }

    let mut sessions = SessionsStore::load(&ws.sessions_path);
    let active_acc_id = crate::accounts::active_account_id(conn, peer_id)?;
    let active_acc = peer.find_account(&active_acc_id);
    let plan = build_launch_plan(ws, peer_id, peer, active_acc.as_ref(), &mut sessions, false);
    let shell_cmd = render_shell_command(ws, peer_id, peer, active_acc.as_ref(), &plan.argv);

    let out = tmux_cmd(&[
        "respawn-pane",
        "-k",
        "-t",
        &target,
        "-c",
        &plan.worktree,
        &shell_cmd,
    ])?;
    if !out.status.success() {
        bail!(
            "tmux respawn-pane failed for {} while switching to {}: {}",
            peer_id,
            active_acc_id,
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }

    sessions
        .peers
        .insert(plan.peer_id.clone(), plan.session_id.clone());
    sessions.save(&ws.sessions_path)?;

    let pane_pid = pane_info(&target).and_then(|(dead, pid)| (!dead).then_some(pid));
    conn.execute(
        "UPDATE peers SET
            session_id = ?1,
            pane_pid = ?2,
            active_account_id = ?3,
            status = 'starting',
            last_seen_at = ?4
         WHERE id = ?5",
        params![plan.session_id, pane_pid, active_acc_id, now_iso(), peer_id],
    )?;

    Ok(true)
}

pub fn ensure_dashboard_window(ws: &Workspace) -> Result<()> {
    if !tmux_available() {
        return Ok(());
    }
    let (sess, win) = ws.dashboard_tmux_session();
    let target = ws.dashboard_tmux_target();
    if let Some((dead, _)) = pane_info(&target) {
        if !dead {
            return Ok(()); // already running
        }
    }

    let exe = std::env::current_exe()
        .map(|p| p.display().to_string())
        .unwrap_or_else(|_| "peerswarm".to_string());
    let inner = format!(
        "export PEERSWARM_ROOT={}; exec {} serve --bind {} --port {}",
        shell_quote(&ws.repo_root.display().to_string()),
        shell_quote(&exe),
        shell_quote(&ws.config.dashboard.bind),
        ws.config.dashboard.port
    );
    let shell_cmd = format!("bash -lc {}", shell_quote(&inner));
    let workdir = ws.repo_root.display().to_string();

    let session_exists = tmux_cmd(&["has-session", "-t", &sess])
        .map(|o| o.status.success())
        .unwrap_or(false);

    if !session_exists {
        let mut args = vec![
            "new-session".to_string(),
            "-d".to_string(),
            "-s".to_string(),
            sess.clone(),
            "-c".to_string(),
            workdir,
        ];
        if let Some(w) = &win {
            args.push("-n".to_string());
            args.push(w.clone());
        }
        args.push(shell_cmd);
        let refs: Vec<&str> = args.iter().map(String::as_str).collect();
        let out = tmux_cmd(&refs)?;
        if !out.status.success() {
            bail!(
                "tmux new-session failed for dashboard: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            );
        }
    } else if let Some(w) = &win {
        if pane_info(&target).is_some() {
            let _ = tmux_cmd(&["respawn-pane", "-k", "-t", &target, "-c", &workdir, &shell_cmd]);
        } else {
            let out = tmux_cmd(&[
                "new-window",
                "-d",
                "-t",
                &sess,
                "-n",
                w,
                "-c",
                &workdir,
                &shell_cmd,
            ])?;
            if !out.status.success() {
                bail!(
                    "tmux new-window failed for dashboard: {}",
                    String::from_utf8_lossy(&out.stderr).trim()
                );
            }
        }
    } else {
        let _ = tmux_cmd(&["respawn-pane", "-k", "-t", &sess, "-c", &workdir, &shell_cmd]);
    }
    Ok(())
}

pub fn stop_peers(
    ws: &Workspace,
    conn: &Connection,
    peer_filter: Option<&str>,
    kill_session: bool,
) -> Result<Vec<String>> {
    let ids: Vec<String> = match peer_filter {
        Some(id) => {
            if !ws.config.peers.contains_key(id) {
                bail!("unknown peer '{}'", id);
            }
            vec![id.to_string()]
        }
        None => ws.config.peers.keys().cloned().collect(),
    };
    let mut stopped = Vec::new();
    for id in ids {
        let target = ws.tmux_target_for(&id);
        let (sess, win) = ws.tmux_session_for(&id);
        if kill_session || win.is_none() {
            let _ = tmux_cmd(&["kill-session", "-t", &sess]);
        } else {
            let _ = tmux_cmd(&["kill-window", "-t", &target]);
        }
        conn.execute(
            "UPDATE peers SET status = 'dead', pane_pid = NULL, waiter_pid = NULL WHERE id = ?1",
            params![id],
        )?;
        log_event(conn, "peer.stop", &id, &format!("Stopped tmux target {target}"), None)?;
        stopped.push(id);
    }
    if peer_filter.is_none() {
        let (dsess, dwin) = ws.dashboard_tmux_session();
        if kill_session || dwin.is_none() {
            let _ = tmux_cmd(&["kill-session", "-t", &dsess]);
        } else {
            let _ = tmux_cmd(&["kill-window", "-t", &ws.dashboard_tmux_target()]);
        }
    }
    Ok(stopped)
}

pub fn attach_peer(ws: &Workspace, peer_id: Option<&str>) -> Result<()> {
    let target_peer = peer_id.unwrap_or(&ws.config.project.master);
    let (sess, win) = ws.tmux_session_for(target_peer);
    if let Some(w) = win {
        let _ = tmux_cmd(&["select-window", "-t", &format!("{sess}:{w}")]);
    }
    let status = Command::new("tmux")
        .args(["attach-session", "-t", &sess])
        .status()
        .context("failed running tmux attach-session")?;
    if !status.success() {
        bail!("tmux attach-session -t {} failed (is the swarm launched?)", sess);
    }
    Ok(())
}

pub fn pane_info(target: &str) -> Option<(bool, i64)> {
    let out = tmux_cmd(&["display-message", "-p", "-t", target, "#{pane_dead}:#{pane_pid}"]).ok()?;
    if !out.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&out.stdout);
    let (dead_s, pid_s) = text.trim().split_once(':')?;
    let dead = dead_s == "1";
    let pid = pid_s.parse::<i64>().ok()?;
    Some((dead, pid))
}

pub fn capture_pane(target: &str, lines: usize) -> Result<String> {
    let start = format!("-{lines}");
    let out = tmux_cmd(&["capture-pane", "-p", "-J", "-t", target, "-S", &start])?;
    if !out.status.success() {
        bail!(
            "tmux capture-pane failed for {}: {}",
            target,
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    Ok(strip_ansi(&String::from_utf8_lossy(&out.stdout)))
}

/// Capture read-only live terminal screen preserving ANSI color escape sequences (`-e`)
/// and exact pane dimensions, without attaching or resizing tmux.
pub fn capture_pane_ansi(target: &str, lines: usize) -> Result<(String, String, i64, i64)> {
    let dims = tmux_cmd(&["display-message", "-p", "-t", target, "#{pane_width}:#{pane_height}"])
        .ok()
        .filter(|o| o.status.success())
        .and_then(|o| {
            let s = String::from_utf8_lossy(&o.stdout);
            let (w, h) = s.trim().split_once(':')?;
            Some((w.parse::<i64>().ok()?, h.parse::<i64>().ok()?))
        })
        .unwrap_or((140, 45));
    let start = format!("-{lines}");
    let out = tmux_cmd(&["capture-pane", "-e", "-p", "-t", target, "-S", &start])?;
    if !out.status.success() {
        bail!(
            "tmux capture-pane -e failed for {}: {}",
            target,
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    let ansi = String::from_utf8_lossy(&out.stdout).to_string();
    let plain = strip_ansi(&ansi);
    Ok((ansi, plain, dims.0, dims.1))
}

pub fn send_tmux_key(target: &str, key: &str) -> Result<()> {
    let out = tmux_cmd(&["send-keys", "-t", target, key])?;
    if !out.status.success() {
        bail!(
            "tmux send-keys {} failed for {}: {}",
            key,
            target,
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    Ok(())
}

pub fn send_tmux_line(target: &str, text: &str) -> Result<()> {
    // Use literal `-l` so special characters aren't interpreted as tmux key names, then Enter.
    let single_line = text.replace('\r', "").replace('\n', " ");
    let out = tmux_cmd(&["send-keys", "-t", target, "-l", &single_line])?;
    if !out.status.success() {
        bail!(
            "tmux send-keys failed for {}: {}",
            target,
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    thread::sleep(Duration::from_millis(80));
    let out2 = tmux_cmd(&["send-keys", "-t", target, "Enter"])?;
    if !out2.status.success() {
        bail!(
            "tmux send-keys Enter failed for {}: {}",
            target,
            String::from_utf8_lossy(&out2.stderr).trim()
        );
    }
    Ok(())
}

pub fn strip_ansi(input: &str) -> String {
    static ANSI_RE: OnceLock<Regex> = OnceLock::new();
    let re = ANSI_RE.get_or_init(|| {
        Regex::new(r"\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)|\x1b\[[0-?]*[ -/]*[@-~]|\x1b[@-_]")
            .expect("valid ANSI regex")
    });
    re.replace_all(input, "").replace('\r', "").replace('\0', "")
}

/// Classify raw sanitized TUI screen output for agy / claude / codex.
/// Incorporates TUI quirks observed in production (e.g. Antigravity mode redraws,
/// braille spinners, background command rows, quota vs transient 429/503 distinctions).
pub fn classify_screen(cli: &str, raw_screen: &str) -> (&'static str, Option<String>) {
    let cleaned = strip_ansi(raw_screen);
    let lines: Vec<&str> = cleaned
        .lines()
        .map(str::trim_end)
        .filter(|l| !l.trim().is_empty())
        .collect();
    if lines.is_empty() {
        return ("starting", Some("empty pane output".to_string()));
    }

    let tail_n = lines.len().min(30);
    let tail_lines = &lines[lines.len() - tail_n..];
    let tail = tail_lines.join("\n");
    let bottom4 = lines[lines.len().saturating_sub(4)..].join("\n");
    let bottom2 = lines[lines.len().saturating_sub(2)..].join("\n");

    static QUOTA_RE: OnceLock<Regex> = OnceLock::new();
    let quota_re = QUOTA_RE.get_or_init(|| {
        Regex::new(r"(?i)usage_limit_reached|weekly limit|hit your (?:usage |)limit|quota exceeded|out of (?:usage|quota|credits)|insufficient_quota|credit balance|spending (?:cap|limit)|billing hard limit|authentication failed|not signed in|please (?:log ?in|sign in)|session expired|invalid_api_key").unwrap()
    });
    if let Some(m) = quota_re.find(&tail) {
        return (
            "quota_exhausted",
            Some(format!("detected limit/auth error: {}", m.as_str())),
        );
    }

    static RATE_RE: OnceLock<Regex> = OnceLock::new();
    let rate_re = RATE_RE.get_or_init(|| {
        Regex::new(r"(?i)\b(?:429|503)\b|UNAVAILABLE\s*\(code 503\)|eligibility check failed:\s*UNAVAILABLE|rate limit|at capacity|overloaded|too many requests").unwrap()
    });
    if let Some(m) = rate_re.find(&tail) {
        return (
            "rate_limited",
            Some(format!("detected transient capacity/rate limit: {}", m.as_str())),
        );
    }

    static PROMPT_RE: OnceLock<Regex> = OnceLock::new();
    let prompt_re = PROMPT_RE.get_or_init(|| {
        Regex::new(r#"^\s*(?:>\s*$|[❯›](?:[\s\u{a0}]*|[\s\u{a0}]+(?:Try\s+"|Ask\s+Codex).*)$)"#)
            .unwrap()
    });
    let prompt_scan_start = lines.len().saturating_sub(12);
    let prompt_at = (prompt_scan_start..lines.len())
        .rev()
        .find(|&i| prompt_re.is_match(lines[i]));

    static SPINNER_RE: OnceLock<Regex> = OnceLock::new();
    let spinner_re = SPINNER_RE.get_or_init(|| Regex::new(r"^\s*[⠁-⣿]").unwrap());
    static BUSY_RE: OnceLock<Regex> = OnceLock::new();
    let busy_re = BUSY_RE.get_or_init(|| {
        Regex::new(r"(?i)esc to (?:cancel|interrupt)|escape to interrupt|ctrl\+c to interrupt|\b[1-9][0-9]* queued\b|edit queued messages|\b[1-9][0-9]* commands? still running\b|^\s*[⠀-⣿]*(?:Waiting for response|Thinking|Working|Responding|Running command|Loading|Churning|Brewing|Reasoning)").unwrap()
    });
    static AGY_BG_RE: OnceLock<Regex> = OnceLock::new();
    let agy_bg_re = AGY_BG_RE
        .get_or_init(|| Regex::new(r"^\s*● \[[0-9]{1,2}:[0-9]{2}:[0-9]{2}\] .*\brunning$").unwrap());

    let spinner_window_start = prompt_at.map(|p| p.saturating_sub(8)).unwrap_or_else(|| lines.len().saturating_sub(6));
    let has_spinner = lines[spinner_window_start..]
        .iter()
        .any(|l| spinner_re.is_match(l));
    let has_agy_bg = cli == "agy"
        && prompt_at
            .map(|p| lines[p + 1..].iter().any(|l| agy_bg_re.is_match(l)))
            .unwrap_or(false);

    if has_spinner || has_agy_bg || busy_re.is_match(&bottom4) || busy_re.is_match(&bottom2) {
        return ("busy", None);
    }

    static TRUST_RE: OnceLock<Regex> = OnceLock::new();
    let trust_re = TRUST_RE.get_or_init(|| {
        Regex::new(r"(?i)do you trust the contents|quick safety check|yes,\s*i trust this folder|permission required|allow this tool|approve\?|press enter to confirm").unwrap()
    });
    if trust_re.is_match(&tail) {
        return ("asking", Some("waiting on interactive trust/approval prompt".to_string()));
    }

    if prompt_at.is_some() {
        return ("idle", None);
    }

    ("starting", Some("no prompt or busy indicator matched".to_string()))
}

pub fn get_peer_record(conn: &Connection, peer_id: &str) -> Result<PeerRecord> {
    conn.query_row(
        "SELECT id, vendor, role, status, breaker_state, breaker_reason, breaker_tripped_at,
                session_id, tmux_target, pane_pid, waiter_pid, waiter_start_ticks,
                last_heartbeat_at, last_seen_at, last_nudge_at, nudge_count, active_item_id,
                active_account_id, note
         FROM peers WHERE id = ?1",
        params![peer_id],
        |r| {
            Ok(PeerRecord {
                id: r.get(0)?,
                vendor: r.get(1)?,
                role: r.get(2)?,
                status: r.get(3)?,
                breaker_state: r.get(4)?,
                breaker_reason: r.get(5)?,
                breaker_tripped_at: r.get(6)?,
                session_id: r.get(7)?,
                tmux_target: r.get(8)?,
                pane_pid: r.get(9)?,
                waiter_pid: r.get(10)?,
                waiter_start_ticks: r.get(11)?,
                last_heartbeat_at: r.get(12)?,
                last_seen_at: r.get(13)?,
                last_nudge_at: r.get(14)?,
                nudge_count: r.get(15)?,
                active_item_id: r.get(16)?,
                active_account_id: r.get(17)?,
                note: r.get(18)?,
            })
        },
    )
    .optional()?
    .ok_or_else(|| anyhow::anyhow!("peer '{}' not found", peer_id))
}

pub fn probe_peer_health(ws: &Workspace, conn: &Connection, peer_id: &str) -> Result<PeerHealth> {
    let peer_cfg = ws
        .config
        .peers
        .get(peer_id)
        .ok_or_else(|| anyhow::anyhow!("unknown peer '{}'", peer_id))?;
    let rec = get_peer_record(conn, peer_id)?;
    let target = rec
        .tmux_target
        .clone()
        .unwrap_or_else(|| ws.tmux_target_for(peer_id));

    let waiter_alive = match (rec.waiter_pid, rec.waiter_start_ticks) {
        (Some(pid), Some(ticks)) => is_process_alive(pid, ticks),
        (Some(pid), None) => is_process_alive(pid, 0),
        _ => false,
    };

    let (unacked_count, oldest_created): (i64, Option<String>) = conn.query_row(
        "SELECT COUNT(*), MIN(created_at) FROM messages WHERE to_peer = ?1 AND acked_at IS NULL",
        params![peer_id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    let oldest_unacked_age_secs = oldest_created
        .as_deref()
        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
        .map(|dt| (chrono::Utc::now() - dt.with_timezone(&chrono::Utc)).num_seconds().max(0));

    let (pane_alive, pane_pid, child_count, mut status, mut diagnostic) =
        if let Some((dead, pid)) = pane_info(&target) {
            if dead {
                (false, Some(pid), 0, "dead".to_string(), Some("tmux pane exited".to_string()))
            } else {
                let tree = process_tree(pid);
                let children = tree.len().saturating_sub(1);
                let screen = capture_pane(&target, 120).unwrap_or_default();
                let (cls, diag) = classify_screen(&peer_cfg.cli, &screen);
                (true, Some(pid), children, cls.to_string(), diag)
            }
        } else {
            (
                false,
                None,
                0,
                "dead".to_string(),
                Some("tmux target not running".to_string()),
            )
        };

    if waiter_alive && !matches!(status.as_str(), "quota_exhausted" | "rate_limited") {
        status = "waiting".to_string();
        if !pane_alive {
            // Peer may be running outside tmux in tests or direct CLI invocation
            diagnostic = Some("active peerswarm wait process detected".to_string());
        }
    }

    // Circuit-breaker evaluation: prevent hammer-spamming dead, out-of-budget, or overwhelmed peers
    let mut breaker_state = rec.breaker_state.clone();
    let mut breaker_reason = rec.breaker_reason.clone();
    let mut breaker_tripped_at = rec.breaker_tripped_at.clone();

    let trip_reason: Option<String> = if status == "quota_exhausted" {
        Some(diagnostic.clone().unwrap_or_else(|| "quota or auth exhausted".to_string()))
    } else if !pane_alive && !waiter_alive {
        Some("peer tmux pane is not running".to_string())
    } else if unacked_count >= ws.config.health.max_unacked_depth {
        Some(format!(
            "unacked inbox depth {} >= threshold {}",
            unacked_count, ws.config.health.max_unacked_depth
        ))
    } else if let Some(age) = oldest_unacked_age_secs {
        if age >= ws.config.health.max_unacked_age_secs && status != "busy" {
            Some(format!(
                "oldest unacked message is {}s old (>= {}s) while peer is {}",
                age, ws.config.health.max_unacked_age_secs, status
            ))
        } else {
            None
        }
    } else {
        None
    };

    if let Some(reason) = trip_reason {
        if breaker_state != "open" {
            breaker_state = "open".to_string();
            breaker_tripped_at = Some(now_iso());
            let _ = log_event(
                conn,
                "peer.breaker_open",
                peer_id,
                &format!("Circuit breaker opened for {peer_id}: {reason}"),
                None,
            );
        }
        breaker_reason = Some(reason);
    } else if breaker_state == "open"
        && matches!(status.as_str(), "idle" | "busy" | "waiting")
        && unacked_count < ws.config.health.max_unacked_depth
    {
        // Auto-recover breaker once peer is healthy and queue drained
        breaker_state = "closed".to_string();
        breaker_reason = None;
        breaker_tripped_at = None;
        let _ = log_event(
            conn,
            "peer.breaker_closed",
            peer_id,
            &format!("Circuit breaker auto-closed for {peer_id} (status={status})"),
            None,
        );
    }

    conn.execute(
        "UPDATE peers SET
            status = ?1,
            pane_pid = ?2,
            breaker_state = ?3,
            breaker_reason = ?4,
            breaker_tripped_at = ?5,
            last_seen_at = ?6
         WHERE id = ?7",
        params![
            status,
            pane_pid,
            breaker_state,
            breaker_reason,
            breaker_tripped_at,
            now_iso(),
            peer_id
        ],
    )?;

    Ok(PeerHealth {
        id: peer_id.to_string(),
        vendor: peer_cfg.vendor.clone(),
        role: rec.role,
        cli: peer_cfg.cli.clone(),
        model: peer_cfg.model.clone(),
        active_account_id: rec.active_account_id,
        tmux_target: target,
        pane_alive,
        pane_pid,
        child_count,
        waiter_alive,
        status,
        breaker_state,
        breaker_reason,
        unacked_count,
        oldest_unacked_age_secs,
        last_heartbeat_at: rec.last_heartbeat_at,
        last_nudge_at: rec.last_nudge_at,
        nudge_count: rec.nudge_count,
        active_item_id: rec.active_item_id,
        diagnostic,
    })
}

pub fn probe_all_peers(ws: &Workspace, conn: &Connection) -> Result<Vec<PeerHealth>> {
    let mut out = Vec::new();
    for id in ws.config.peers.keys() {
        out.push(probe_peer_health(ws, conn, id)?);
    }
    Ok(out)
}

pub fn maybe_nudge_peer(
    ws: &Workspace,
    conn: &Connection,
    peer_id: &str,
    message: Option<&str>,
    force: bool,
) -> Result<NudgeOutcome> {
    let health = probe_peer_health(ws, conn, peer_id)?;

    if !force {
        if health.breaker_state == "open" {
            return Ok(NudgeOutcome {
                peer_id: peer_id.to_string(),
                nudged: false,
                reason: format!(
                    "circuit breaker is OPEN ({})",
                    health.breaker_reason.unwrap_or_default()
                ),
            });
        }
        if health.waiter_alive {
            return Ok(NudgeOutcome {
                peer_id: peer_id.to_string(),
                nudged: false,
                reason: "peer has an active `peerswarm wait` listener (wakes automatically via SQLite)".to_string(),
            });
        }
        if !health.pane_alive {
            return Ok(NudgeOutcome {
                peer_id: peer_id.to_string(),
                nudged: false,
                reason: "peer tmux pane is not alive".to_string(),
            });
        }
        if health.status != "idle" {
            return Ok(NudgeOutcome {
                peer_id: peer_id.to_string(),
                nudged: false,
                reason: format!("peer is '{}' (only idle peers are auto-nudged)", health.status),
            });
        }
        if let Some(last) = &health.last_nudge_at {
            if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(last) {
                let elapsed = (chrono::Utc::now() - dt.with_timezone(&chrono::Utc)).num_seconds();
                if elapsed < ws.config.health.nudge_cooldown_secs as i64 {
                    return Ok(NudgeOutcome {
                        peer_id: peer_id.to_string(),
                        nudged: false,
                        reason: format!(
                            "nudge cooldown active ({}s / {}s)",
                            elapsed, ws.config.health.nudge_cooldown_secs
                        ),
                    });
                }
            }
        }
    }

    if !health.pane_alive {
        bail!("cannot nudge {}: tmux target {} is not running", peer_id, health.tmux_target);
    }

    let text = message
        .map(str::to_string)
        .unwrap_or_else(|| {
            format!(
                "You have {} unread peerswarm message(s). Run `peerswarm mail inbox --peer {peer_id} --unread`.",
                health.unacked_count.max(1)
            )
        });
    send_tmux_line(&health.tmux_target, &text)?;

    conn.execute(
        "UPDATE peers SET last_nudge_at = ?1, nudge_count = nudge_count + 1 WHERE id = ?2",
        params![now_iso(), peer_id],
    )?;
    log_event(
        conn,
        "peer.nudge",
        peer_id,
        &format!("Sent tmux nudge to {peer_id}"),
        None,
    )?;

    Ok(NudgeOutcome {
        peer_id: peer_id.to_string(),
        nudged: true,
        reason: "sent tmux idle nudge".to_string(),
    })
}

pub fn reset_breaker(conn: &Connection, peer_id: &str) -> Result<()> {
    let changed = conn.execute(
        "UPDATE peers SET breaker_state = 'closed', breaker_reason = NULL, breaker_tripped_at = NULL WHERE id = ?1",
        params![peer_id],
    )?;
    if changed == 0 {
        bail!("peer '{}' not found", peer_id);
    }
    log_event(
        conn,
        "peer.breaker_reset",
        "operator",
        &format!("Manually reset circuit breaker for {peer_id}"),
        None,
    )?;
    Ok(())
}

pub fn record_heartbeat(conn: &Connection, peer_id: &str, note: Option<&str>) -> Result<()> {
    let now = now_iso();
    let changed = conn.execute(
        "UPDATE peers SET
            last_heartbeat_at = ?1,
            last_seen_at = ?1,
            note = COALESCE(?2, note),
            breaker_state = CASE WHEN status NOT IN ('quota_exhausted') THEN 'closed' ELSE breaker_state END
         WHERE id = ?3",
        params![now, note, peer_id],
    )?;
    if changed == 0 {
        bail!("peer '{}' not found", peer_id);
    }
    Ok(())
}

pub fn set_session_id(ws: &Workspace, conn: &Connection, peer_id: &str, session_id: &str) -> Result<()> {
    let changed = conn.execute(
        "UPDATE peers SET session_id = ?1 WHERE id = ?2",
        params![session_id, peer_id],
    )?;
    if changed == 0 {
        bail!("peer '{}' not found", peer_id);
    }
    let mut store = SessionsStore::load(&ws.sessions_path);
    store.peers.insert(peer_id.to_string(), session_id.to_string());
    store.save(&ws.sessions_path)?;
    Ok(())
}

fn render_shell_command(
    ws: &Workspace,
    peer_id: &str,
    peer: &PeerConfig,
    account: Option<&AccountConfig>,
    argv: &[String],
) -> String {
    let mut parts = Vec::new();
    parts.push(format!(
        "export PEERSWARM_ROOT={}",
        shell_quote(&ws.repo_root.display().to_string())
    ));
    parts.push(format!("export PEERSWARM_PEER={}", shell_quote(peer_id)));
    parts.push(format!(
        "export PEERSWARM_CACHES={}",
        shell_quote(&ws.caches_dir.display().to_string())
    ));
    if let Some(acc) = account {
        parts.push(format!(
            "export PEERSWARM_ACCOUNT={}",
            shell_quote(&acc.id)
        ));
    }
    // Ensure peerswarm binary directory is on PATH inside the pane
    if let Ok(exe) = std::env::current_exe() {
        if let Some(dir) = exe.parent() {
            parts.push(format!(
                "export PATH={}:$PATH",
                shell_quote(&dir.display().to_string())
            ));
        }
    }
    for (k, v) in &peer.env {
        parts.push(format!(
            "export {}={}",
            k,
            shell_quote(&expand_env_value(v))
        ));
    }
    if let Some(acc) = account {
        if !acc.unset_env.is_empty() {
            parts.push(format!("unset {}", acc.unset_env.join(" ")));
        }
        for (k, v) in &acc.env {
            parts.push(format!(
                "export {}={}",
                k,
                shell_quote(&expand_env_value(v))
            ));
        }
    }
    let cmd_str = argv
        .iter()
        .map(|a| shell_quote(a))
        .collect::<Vec<_>>()
        .join(" ");
    parts.push(format!("exec {cmd_str}"));
    let inner = parts.join("; ");
    format!("bash -lc {}", shell_quote(&inner))
}

pub fn shell_quote(s: &str) -> String {
    if s.is_empty() {
        return "''".to_string();
    }
    if s.chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '/' | '.' | '_' | '-' | ':' | '=' | '@' | '+'))
    {
        return s.to_string();
    }
    format!("'{}'", s.replace('\'', "'\\''"))
}
