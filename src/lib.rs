pub mod accounts;
pub mod alert_key;
pub mod artifact;
pub mod audit;
pub mod auth;
#[cfg(test)]
#[allow(dead_code)]
pub(crate) mod build_git_hints;
pub mod cli;
pub mod colab;
pub mod completions;
pub mod config;
pub mod context;
pub mod db;
pub mod docker_teardown;
mod ephemeral;
pub mod exclusive_hosts;
pub mod gc;
pub mod host_detail;
pub mod host_gc;
pub mod host_health;
pub mod github;
pub mod github_inbox;
pub mod github_intake;
mod github_pr_proof;
pub mod jobs;
pub mod mail;
pub mod media;
pub mod merge;
pub mod models;
pub mod ocr;
pub mod operator;
pub mod own_pr;
pub mod pane_feed;
pub mod pm;
pub mod proc_util;
pub mod prompt_alerts;
pub mod push;
pub mod questions;
pub mod resource;
pub mod review;
pub mod schedule;
pub mod server;
pub mod serve_cache;
pub mod server_watch;
pub mod session_rotation;
pub mod sessions;
pub mod situations;
pub mod snapshot_hub;
pub mod state;
pub mod summarizer;
pub mod storage;
pub mod telemetry_cadence;
pub(crate) mod terminal;
pub mod tmux;
pub mod usage;
pub mod watch;
pub mod worker_compat;

use anyhow::{bail, Context, Result};
use cli::*;
use config::Workspace;
use serde::Serialize;
use std::path::Path;

pub fn resolve_peer_arg(explicit: Option<String>) -> Result<String> {
    if let Some(p) = explicit {
        return Ok(p);
    }
    if let Ok(env_p) = std::env::var("PEERSWARM_PEER") {
        if !env_p.trim().is_empty() {
            return Ok(env_p);
        }
    }
    bail!("missing --peer (or set PEERSWARM_PEER in environment)")
}

fn read_text_arg(inline: Option<String>, file: Option<&Path>) -> Result<Option<String>> {
    if let Some(path) = file {
        return Ok(Some(std::fs::read_to_string(path)?));
    }
    Ok(inline)
}

fn run_worker(ws: &Workspace, json_mode: bool, command: Commands) -> Result<i32> {
    match command {
        Commands::Resource { cmd } => match cmd {
            ResourceCmd::Exec(a) => {
                let owner = a
                    .owner
                    .or_else(|| std::env::var("PEERSWARM_PEER").ok().filter(|s| !s.is_empty()))
                    .or_else(|| std::env::var("USER").ok())
                    .unwrap_or_else(|| "unknown".to_string());
                resource::exec_with_locks_worker(
                    ws,
                    resource::ExecOptions {
                        locks: a.locks,
                        prefer: a.prefer.as_deref(),
                        pool_allow: a.pool_allow,
                        exclusive: a.exclusive,
                        wait_secs: a.wait,
                        wait_deadline: None,
                        max_run_secs: a.max_run,
                        no_backfill: a.no_backfill,
                        stop_grace_secs: a.stop_grace,
                        is_gate: a.gate,
                        preflight: a.preflight.as_deref(),
                        preflight_at_grant: a.preflight_at_grant,
                        preflight_timeout_secs: a.preflight_timeout,
                        owner: &owner,
                        task: a.task.as_deref(),
                        branch: a.branch.as_deref(),
                        sha: a.sha.as_deref(),
                        nice: a.nice,
                        wait_fenced: a.wait_fenced,
                        allow_drained: a.allow_drained,
                        command: a.command,
                    },
                )
            }
            ResourceCmd::Hold(a) => {
                if a.locks.is_empty() && a.pool.is_none() {
                    bail!("provide --locks or --pool");
                }
                let owner = a
                    .owner
                    .or_else(|| std::env::var("PEERSWARM_PEER").ok().filter(|s| !s.is_empty()))
                    .or_else(|| std::env::var("USER").ok())
                    .unwrap_or_else(|| "unknown".to_string());
                resource::hold_locks_worker(
                    ws,
                    resource::HoldOptions {
                        locks: a.locks,
                        pool: a.pool.as_deref(),
                        prefer: a.prefer.as_deref(),
                        pool_allow: a.pool_allow,
                        fallback: a.fallback,
                        probe_ssh: a.probe_ssh,
                        exclusive: a.exclusive,
                        wait_secs: a.wait,
                        wait_deadline: None,
                        max_run_secs: a.max_run,
                        stop_grace_secs: a.stop_grace,
                        is_gate: a.gate,
                        ready_file: a.ready_file.as_deref(),
                        container: a.container.as_deref(),
                        owner: &owner,
                        task: a.task.as_deref(),
                        branch: a.branch.as_deref(),
                        sha: a.sha.as_deref(),
                        wait_fenced: a.wait_fenced,
                        allow_drained: a.allow_drained,
                    },
                )
            }
            ResourceCmd::Canonical { locks } => {
                let canon = ws.canonicalize_resources(&locks)?;
                if json_mode {
                    println!("{}", serde_json::to_string_pretty(&canon)?);
                } else {
                    println!("{}", canon.join(","));
                }
                Ok(0)
            }
            ResourceCmd::Status => {
                ws.ensure_coordinator("resource status")?;
                unreachable!()
            }
            ResourceCmd::ExclusiveHosts { .. } => {
                ws.ensure_coordinator("resource exclusive-hosts")?;
                unreachable!()
            }
            ResourceCmd::Pick { .. } => {
                ws.ensure_coordinator("resource pick")?;
                unreachable!()
            }
            ResourceCmd::Reap => {
                ws.ensure_coordinator("resource reap")?;
                unreachable!()
            }
            ResourceCmd::Release { .. } => {
                ws.ensure_coordinator("resource release")?;
                unreachable!()
            }
            ResourceCmd::Drop { .. } => {
                ws.ensure_coordinator("resource drop")?;
                unreachable!()
            }
            ResourceCmd::PoolMode { .. } => {
                ws.ensure_coordinator("resource pool-mode")?;
                unreachable!()
            }
            ResourceCmd::Drain { .. } => {
                ws.ensure_coordinator("resource drain")?;
                unreachable!()
            }
            ResourceCmd::Undrain { .. } => {
                ws.ensure_coordinator("resource undrain")?;
                unreachable!()
            }
        },
        Commands::Init { .. } => {
            ws.ensure_coordinator("init")?;
            unreachable!()
        }
        Commands::Activate { .. } => {
            ws.ensure_coordinator("activate")?;
            unreachable!()
        }
        Commands::Status { .. } => {
            ws.ensure_coordinator("status")?;
            unreachable!()
        }
        Commands::Launch { .. } => {
            ws.ensure_coordinator("launch")?;
            unreachable!()
        }
        Commands::Restart { .. } => {
            ws.ensure_coordinator("restart")?;
            unreachable!()
        }
        Commands::Stop { .. } => {
            ws.ensure_coordinator("stop")?;
            unreachable!()
        }
        Commands::Attach { .. } => {
            ws.ensure_coordinator("attach")?;
            unreachable!()
        }
        Commands::Logs { .. } => {
            ws.ensure_coordinator("logs")?;
            unreachable!()
        }
        Commands::Peer { .. } => {
            ws.ensure_coordinator("peer")?;
            unreachable!()
        }
        Commands::Mail { .. } => {
            ws.ensure_coordinator("mail")?;
            unreachable!()
        }
        Commands::Wait { .. } => {
            ws.ensure_coordinator("wait")?;
            unreachable!()
        }
        Commands::Milestone { .. } => {
            ws.ensure_coordinator("milestone")?;
            unreachable!()
        }
        Commands::Item { .. } => {
            ws.ensure_coordinator("item")?;
            unreachable!()
        }
        Commands::Merge { .. } => {
            ws.ensure_coordinator("merge")?;
            unreachable!()
        }
        Commands::Review { .. } => {
            ws.ensure_coordinator("review")?;
            unreachable!()
        }
        Commands::Worktree { .. } => {
            ws.ensure_coordinator("worktree")?;
            unreachable!()
        }
        Commands::Artifact { .. } => {
            ws.ensure_coordinator("artifact")?;
            unreachable!()
        }
        Commands::Gh { .. } => {
            ws.ensure_coordinator("gh")?;
            unreachable!()
        }
        Commands::Disk { .. } => {
            ws.ensure_coordinator("disk")?;
            unreachable!()
        }
        Commands::HostHealth { .. } => {
            ws.ensure_coordinator("host-health")?;
            unreachable!()
        }
        Commands::Budget { .. } => {
            ws.ensure_coordinator("budget")?;
            unreachable!()
        }
        Commands::Account { .. } => {
            ws.ensure_coordinator("account")?;
            unreachable!()
        }
        Commands::Schedule { .. } => {
            ws.ensure_coordinator("schedule")?;
            unreachable!()
        }
        Commands::Audit { .. } => {
            ws.ensure_coordinator("audit")?;
            unreachable!()
        }
        Commands::Watch { .. } => {
            ws.ensure_coordinator("watch")?;
            unreachable!()
        }
        Commands::Job { .. } => {
            ws.ensure_coordinator("job")?;
            unreachable!()
        }
        Commands::Colab { .. } => {
            ws.ensure_coordinator("colab")?;
            unreachable!()
        }
        Commands::Serve { .. } => {
            ws.ensure_coordinator("serve")?;
            unreachable!()
        }
        Commands::ServerWatch { .. } => {
            ws.ensure_coordinator("server-watch")?;
            unreachable!()
        }
        Commands::Ask { .. } => {
            ws.ensure_coordinator("ask")?;
            unreachable!()
        }
        Commands::Auth { .. } => {
            ws.ensure_coordinator("auth")?;
            unreachable!()
        }
        Commands::Gc { .. } => {
            ws.ensure_coordinator("gc")?;
            unreachable!()
        }
        Commands::WorkerCompat { .. } => {
            unreachable!("worker-compat is handled before Workspace::discover")
        }
    }
}

fn token_changed_text(l: &auth::LockOutcome) -> String {
    format!(
        "Rotated Operator Token and locked: revoked {} active session(s) and turned off phone alerts on {} device(s). \
         Passkeys are kept: check the list and remove any you don't recognize.",
        l.sessions_revoked, l.push_removed
    )
}

pub fn run(cli: Cli) -> Result<i32> {
    // Council #36 Pre-B1: `worker-compat` is 100% read-only and must NEVER call Workspace::discover,
    // read config files, run `git`, or open/touch/create `peerswarm.db` (works anywhere!).
    if let Commands::WorkerCompat {
        verify_protocol,
        require_features,
        verify_line,
    } = cli.command
    {
        return worker_compat::run_worker_compat_cli(
            verify_protocol,
            &require_features,
            verify_line,
        );
    }

    let ws = Workspace::discover(cli.root.as_deref())?;
    let json_mode = cli.json;

    // Review #168 (I1): If test tmux isolation is enabled, fail closed BEFORE opening
    // `peerswarm.db` whenever the workspace or state_dir is outside a private 0700 test temp dir.
    tmux::validate_workspace_for_test_tmux_isolation(&ws)?;

    // Hard Council #36 Phase B invariant: a worker host MUST NEVER create or open a local
    // `peerswarm.db`. Only worker-mode `resource exec`, `resource hold`, and pure `resource canonical`
    // are permitted on a worker; every coordinator command fails closed immediately.
    if ws.is_worker() {
        return run_worker(&ws, json_mode, cli.command);
    }

    match cli.command {
        Commands::Init { skip_worktrees } => {
            let report = state::init_workspace(&ws, skip_worktrees)?;
            if json_mode {
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                println!("Initialized peerswarm for project '{}'", ws.config.project.name);
                println!("  state dir:  {}", report.state_dir);
                println!("  sqlite db:  {}", report.db_path);
                println!("  caches dir: {}", report.caches_dir);
                println!("  data dir:   {}", report.data_dir);
                for wt in &report.created_worktrees {
                    println!("  + worktree: {wt}");
                }
                for wt in &report.existing_worktrees {
                    println!("  = worktree: {wt} (existing)");
                }
            }
            Ok(0)
        }

        Commands::Activate { peer } => {
            let peer_id = resolve_peer_arg(peer)?;
            if !ws.config.peers.contains_key(&peer_id) {
                bail!(
                    "unknown peer '{}' (configured: {})",
                    peer_id,
                    ws.config.peers.keys().cloned().collect::<Vec<_>>().join(", ")
                );
            }
            let mut conn = db::open_workspace_db(&ws)?;
            tmux::record_heartbeat(&conn, &peer_id, Some("activated"))?;
            let peers = tmux::probe_all_peers(&ws, &conn)?;
            let unread = mail::inbox(&conn, &peer_id, true, 50)?;
            let active_ms = pm::active_milestone(&conn)?;
            let my_items = pm::list_items(
                &conn,
                &pm::ItemFilter {
                    owner: Some(&peer_id),
                    ..Default::default()
                },
            )?;
            let all_open_items = pm::list_items(&conn, &pm::ItemFilter::default())?;
            let merges = merge::list_merges(&conn, None)?;
            let my_reviews = review::list_reviews(
                &conn,
                &review::ReviewFilter {
                    reviewer: Some(&peer_id),
                    ..Default::default()
                },
            )?;
            let resources = resource::resource_status(&ws, &mut conn)?;
            let budget = usage::compute_budget_report(&ws, &conn)?;
            let running_jobs = jobs::list_jobs(&ws, &conn, false, None, None, false)?;
            let recent_subagents = usage::list_subagents(&conn, Some(&peer_id), 15)?;
            let peer_cfg = &ws.config.peers[&peer_id];
            let is_master = peer_id == ws.config.project.master;

            #[derive(Serialize)]
            struct ActivateSnapshot<'a> {
                project: &'a str,
                peer_id: &'a str,
                role: &'a str,
                master: &'a str,
                integration_branch: &'a str,
                worktree: String,
                caches_dir: String,
                tiers: &'a config::TierModels,
                active_milestone: Option<models::Milestone>,
                unread_mail: Vec<models::MailMessage>,
                pending_reviews: Vec<models::ReviewRecord>,
                my_items: Vec<models::WorkItem>,
                open_items_count: usize,
                pending_merges: Vec<models::MergeEntry>,
                running_jobs: Vec<models::JobRecord>,
                recent_subagents: Vec<models::SubagentRecord>,
                active_watches: Vec<watch::WakeWatchRecord>,
                peers: Vec<tmux::PeerHealth>,
                resources: resource::ResourceStatusReport,
                budget: usage::BudgetReport,
            }

            let active_watches = watch::list_watches(&conn, Some(&peer_id), Some("armed"), 20)
                .unwrap_or_default();

            let snap = ActivateSnapshot {
                project: &ws.config.project.name,
                peer_id: &peer_id,
                role: if is_master { "master" } else { "coordinator" },
                master: &ws.config.project.master,
                integration_branch: &ws.config.project.integration_branch,
                worktree: ws.peer_main_worktree(&peer_id).display().to_string(),
                caches_dir: ws.caches_dir.display().to_string(),
                tiers: &peer_cfg.tiers,
                active_milestone: active_ms.clone(),
                unread_mail: unread.clone(),
                pending_reviews: my_reviews.clone(),
                my_items: my_items.clone(),
                open_items_count: all_open_items.len(),
                pending_merges: merges.clone(),
                running_jobs: running_jobs.clone(),
                recent_subagents: recent_subagents.clone(),
                active_watches: active_watches.clone(),
                peers: peers.clone(),
                resources: resources.clone(),
                budget: budget.clone(),
            };

            if json_mode {
                println!("{}", serde_json::to_string_pretty(&snap)?);
            } else {
                println!(
                    "=== PeerSwarm Activated: {} ({} / {}) ===",
                    peer_id,
                    snap.role.to_uppercase(),
                    peer_cfg.vendor
                );
                println!(
                    "Project: {} | Master: {} | Integration branch: {}",
                    ws.config.project.name,
                    ws.config.project.master,
                    ws.config.project.integration_branch
                );
                println!("Your worktree: {}", snap.worktree);
                println!("Shared caches: {}", snap.caches_dir);
                let fast_label = if peer_cfg.supports_tier("fast") {
                    peer_cfg.tiers.fast.as_deref().unwrap_or(&peer_cfg.model)
                } else {
                    "-"
                };
                let std_label = if peer_cfg.supports_tier("standard") {
                    peer_cfg.tiers.standard.as_deref().unwrap_or(&peer_cfg.model)
                } else {
                    "-"
                };
                let prem_label = if peer_cfg.supports_tier("premium") {
                    peer_cfg.tiers.premium.as_deref().unwrap_or(&peer_cfg.model)
                } else {
                    "-"
                };
                println!(
                    "Your subagent tiers: fast={} | standard={} | premium={} (pick purely by task fit — NEVER downgrade model tier based on remaining quota)",
                    fast_label,
                    std_label,
                    prem_label,
                );
                if peer_cfg.is_tier_restricted() {
                    let allowed = peer_cfg.effective_supported_tiers().join(", ");
                    println!(
                        "  TIER CAPABILITY RESTRICTION: You are configured ONLY for tier(s): [{}]. Do NOT claim or take standard/premium work outside your supported tiers.",
                        allowed
                    );
                }
                if peer_cfg.cli == "agy" {
                    println!(
                        "  Agy invoke_subagent mapping: Model=\"inherit\" (default) -> {} | Model=\"pro\" -> gemini-4-hydrogen-tiered-xhigh",
                        peer_cfg.model
                    );
                }
                let mut sibling_peers: Vec<&str> = ws
                    .config
                    .peers
                    .keys()
                    .map(String::as_str)
                    .filter(|p| *p != peer_id.as_str())
                    .collect();
                sibling_peers.sort();
                if !sibling_peers.is_empty() {
                    println!(
                        "Peer-mail pre-authorization: Pre-authorized to send local `peerswarm mail send` replies, review/merge handoffs, and item/duel coordinates (commit SHAs, branch/worktree/entry paths, checksums) directly to sibling peers ({}) without operator approval. NEVER ask permission in local terminal scrollback, `request_user_input*`, or `message_user` — operator does not monitor your console: use `peerswarm mail send --from {peer_id} --to operator --kind chat` for major milestones, unexpected blockers, or operator replies (skip routine job/review ticks), and ALWAYS use `peerswarm ask create` for genuine human decisions.",
                        sibling_peers.join(", ")
                    );
                }
                if let Some(ms) = &active_ms {
                    println!("Active milestone: #{} '{}' ({})", ms.id, ms.title, ms.status);
                } else {
                    println!("Active milestone: (none set)");
                }
                println!("\n-- Peer Health ({}) --", peers.len());
                print_peer_table(&peers);
                println!("\n-- Unread Mail for {} ({}) --", peer_id, unread.len());
                if unread.is_empty() {
                    println!("  (none)");
                } else {
                    for m in &unread {
                        println!(
                            "  #{} [{}|{}] from={} subj={:?}{}",
                            m.id,
                            m.priority,
                            m.kind,
                            m.from_peer,
                            m.subject,
                            m.item_id.map(|i| format!(" item=#{i}")).unwrap_or_default()
                        );
                    }
                }
                println!("\n-- Pending Reviews Assigned to {} ({}) --", peer_id, my_reviews.len());
                if my_reviews.is_empty() {
                    println!("  (none)");
                } else {
                    for rv in &my_reviews {
                        let ocr_tag = if rv.review_engine == "ocr" {
                            format!(
                                " [OCR {} — automated]",
                                rv.ocr_status.as_deref().unwrap_or("queued")
                            )
                        } else if rv.ocr_status.as_deref() == Some("fallback") {
                            " [OCR fallback]".to_string()
                        } else {
                            String::new()
                        };
                        println!(
                            "  #{} [{}|{}|R{}|tier={}] from={} {}{}{}",
                            rv.id,
                            rv.kind,
                            rv.status,
                            rv.round,
                            rv.requested_tier,
                            rv.author_peer,
                            rv.branch.as_deref().unwrap_or(rv.artifact_path.as_deref().unwrap_or("-")),
                            rv.merge_id.map(|m| format!(" merge=#{m}")).unwrap_or_default(),
                            ocr_tag
                        );
                    }
                }
                println!("\n-- Assigned Open Items ({} / {} total open) --", my_items.len(), all_open_items.len());
                if my_items.is_empty() {
                    println!("  (none assigned to {peer_id})");
                } else {
                    for it in &my_items {
                        println!(
                            "  #{} [{}|{}|{}|tier={}] {}",
                            it.id, it.status, it.priority, it.kind, it.tier, it.title
                        );
                    }
                }
                println!("\n-- Merge Queue ({}) --", merges.len());
                if merges.is_empty() {
                    println!("  (empty)");
                } else {
                    for mg in &merges {
                        println!(
                            "  #{} [{}|{}|rev={}] {} -> {} (by {}){}",
                            mg.id,
                            mg.status,
                            mg.review_tier,
                            mg.reviewer_peer.as_deref().unwrap_or("-"),
                            mg.branch,
                            mg.base_branch,
                            mg.submitted_by,
                            mg.item_id.map(|i| format!(" item=#{i}")).unwrap_or_default()
                        );
                    }
                }
                let busy_res: Vec<_> = resources
                    .resources
                    .iter()
                    .filter(|r| r.held_slots > 0 || !r.queued.is_empty())
                    .collect();
                println!("\n-- Busy/Queued Resources ({}) --", busy_res.len());
                if busy_res.is_empty() {
                    println!("  (all resources idle)");
                } else {
                    for r in busy_res {
                        println!(
                            "  {}: {}/{} held, {} queued",
                            r.name,
                            r.held_slots,
                            r.capacity,
                            r.queued.len()
                        );
                    }
                }
                println!("\n-- Running Durable Jobs ({}) --", running_jobs.len());
                if running_jobs.is_empty() {
                    println!("  (none)");
                } else {
                    for j in &running_jobs {
                        println!(
                            "  #{} [{}|{}] {} (peer={} unit={} log={})",
                            j.id,
                            j.status,
                            j.host,
                            j.name,
                            j.peer_id.as_deref().unwrap_or("-"),
                            j.unit_name,
                            j.log_path
                        );
                    }
                }
                let active_subs: Vec<_> = recent_subagents
                    .iter()
                    .filter(|s| s.status == "running")
                    .collect();
                if !active_subs.is_empty() {
                    println!("\n-- Recently Active Subagents for {} ({}) --", peer_id, active_subs.len());
                    for s in active_subs {
                        println!("  [{}] {} ({}) tokens={}", s.role, s.name, s.model, usage::fmt_tokens(s.total_tokens));
                    }
                }
                if !active_watches.is_empty() {
                    println!(
                        "\n{}",
                        watch::render_active_watches_section(&conn, &peer_id, chrono::Utc::now())
                            .trim_end()
                    );
                }
                println!("\n-- Subscription Budgets & Cluster Advice --");
                print_budget_brief(&budget);
                if let Ok(steward) = schedule::select_duty_steward(&ws, &conn, &[]) {
                    if steward.should_offload_master() {
                        println!(
                            "\nDuty steward: {} ({}) — official master '{}' is {}; ordinary `--to steward`/`--to master --kind request` follow-ups and routine merge landings offload automatically (use `--to master --kind decision` for binding master rulings).",
                            steward.peer_id,
                            steward.reason,
                            steward.official_master,
                            steward.master_routing_status
                        );
                    } else {
                        println!(
                            "\nDuty steward: {} ({}) | Official master: {} ({}) — use `--kind status` for quiet FYI/ACK updates and `--to steward` to share ordinary follow-ups.",
                            steward.peer_id,
                            steward.reason,
                            steward.official_master,
                            steward.master_routing_status
                        );
                    }
                }
                println!("\nNext: read/ack any unread mail, resume owned work (delegating bulk work to native subagents in `peerswarm worktree create --peer {peer_id} --task <slug>`), or wait reactively via `peerswarm wait --peer {peer_id}{}`.",
                    if is_master { " --merges" } else { "" }
                );
            }
            Ok(0)
        }

        Commands::Status { no_probe } => {
            let mut conn = db::open_workspace_db(&ws)?;
            let peers = if no_probe {
                ws.config
                    .peers
                    .keys()
                    .filter_map(|id| tmux::get_peer_record(&conn, id).ok())
                    .map(|r| {
                        let cfg = &ws.config.peers[&r.id];
                        let unacked: i64 = conn
                            .query_row(
                                "SELECT COUNT(*) FROM messages WHERE to_peer = ?1 AND acked_at IS NULL",
                                rusqlite::params![r.id],
                                |row| row.get(0),
                            )
                            .unwrap_or(0);
                        let waking_unacked: i64 = conn
                            .query_row(
                                &format!(
                                    "SELECT COUNT(*) FROM messages WHERE to_peer = ?1 AND acked_at IS NULL AND read_at IS NULL AND {}",
                                    mail::SQL_WAKING_MAIL_PREDICATE
                                ),
                                rusqlite::params![r.id],
                                |row| row.get(0),
                            )
                            .unwrap_or(0);
                        let status_evidence = r.status_evidence.clone();
                        let status_evidence_hash =
                            tmux::compute_status_evidence_hash(status_evidence.as_deref());
                        let status_dismissed = tmux::is_peer_status_dismissed(
                            &r.status,
                            status_evidence_hash.as_deref(),
                            r.status_dismissed_status.as_deref(),
                            r.status_dismissed_hash.as_deref(),
                        );
                        tmux::PeerHealth {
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
                            tmux_target: r.tmux_target.unwrap_or_default(),
                            pane_alive: r.status != "dead",
                            pane_pid: r.pane_pid,
                            child_count: 0,
                            waiter_alive: r.waiter_pid.is_some(),
                            status: r.status,
                            breaker_state: r.breaker_state,
                            breaker_reason: r.breaker_reason,
                            unacked_count: unacked,
                            waking_unacked_count: waking_unacked,
                            oldest_unacked_age_secs: None,
                            oldest_unacked_created_at: None,
                            last_heartbeat_at: r.last_heartbeat_at,
                            last_nudge_at: r.last_nudge_at,
                            nudge_count: r.nudge_count,
                            active_item_id: r.active_item_id,
                            diagnostic: r.note,
                            status_evidence,
                            status_evidence_hash,
                            status_dismissed,
                        }
                    })
                    .collect()
            } else {
                tmux::probe_all_peers(&ws, &conn)?
            };
            let active_ms = pm::active_milestone(&conn)?;
            let open_items = pm::list_items(&conn, &pm::ItemFilter::default())?;
            let merges = merge::list_merges(&conn, None)?;
            let open_reviews = review::list_reviews(&conn, &review::ReviewFilter::default())?;
            let res = resource::resource_status(&ws, &mut conn)?;
            let budget = usage::compute_budget_report(&ws, &conn)?;
            let events = db::recent_events(&conn, 10)?;

            #[derive(Serialize)]
            struct SwarmStatus {
                project: String,
                master: String,
                active_milestone: Option<models::Milestone>,
                peers: Vec<tmux::PeerHealth>,
                budget: usage::BudgetReport,
                open_items: Vec<models::WorkItem>,
                merges: Vec<models::MergeEntry>,
                open_reviews: Vec<models::ReviewRecord>,
                resources: resource::ResourceStatusReport,
                recent_events: Vec<models::EventRecord>,
            }
            let report = SwarmStatus {
                project: ws.config.project.name.clone(),
                master: ws.config.project.master.clone(),
                active_milestone: active_ms,
                peers,
                budget,
                open_items,
                merges,
                open_reviews,
                resources: res,
                recent_events: events,
            };

            if json_mode {
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                println!(
                    "=== PeerSwarm Status: {} (master: {}) ===",
                    report.project, report.master
                );
                if let Some(m) = &report.active_milestone {
                    println!("Milestone: #{} '{}' ({})", m.id, m.title, m.status);
                }
                if let Ok(Some(pulse)) = summarizer::get_summary(&conn, "pulse", "live") {
                    println!("Swarm Pulse: {} — {}", pulse.short_title, pulse.summary);
                }
                println!("\nPeers:");
                print_peer_table(&report.peers);
                println!("\nBudgets & Cluster:");
                print_budget_brief(&report.budget);
                println!("\nOpen Items ({}):", report.open_items.len());
                for it in report.open_items.iter().take(20) {
                    println!(
                        "  #{} [{}|{}|{}|tier={}|owner={}] {}",
                        it.id,
                        it.status,
                        it.priority,
                        it.kind,
                        it.tier,
                        it.owner_peer.as_deref().unwrap_or("-"),
                        it.title
                    );
                }
                println!("\nMerge Queue ({}):", report.merges.len());
                for m in &report.merges {
                    println!(
                        "  #{} [{}|{}|rev={}] {} -> {} (by {}, claimed={})",
                        m.id,
                        m.status,
                        m.review_tier,
                        m.reviewer_peer.as_deref().unwrap_or("-"),
                        m.branch,
                        m.base_branch,
                        m.submitted_by,
                        m.claimed_by.as_deref().unwrap_or("-")
                    );
                }
                if !report.open_reviews.is_empty() {
                    println!("\nOpen Cross-Vendor Reviews ({}):", report.open_reviews.len());
                    for rv in &report.open_reviews {
                        println!(
                            "  #{} [{}|{}|R{}|tier={}] {} -> {} B={} I={} N={} {}",
                            rv.id,
                            rv.kind,
                            rv.status,
                            rv.round,
                            rv.requested_tier,
                            rv.author_peer,
                            rv.reviewer_peer,
                            rv.blockers_count,
                            rv.important_count,
                            rv.nits_count,
                            rv.branch.as_deref().unwrap_or(rv.artifact_path.as_deref().unwrap_or(""))
                        );
                    }
                }
                println!("\nResources (reaped {} dead):", report.resources.reaped);
                print_resource_table(&report.resources);
            }
            Ok(0)
        }

        Commands::Launch {
            peer,
            fresh,
            dry_run,
            attach,
            follow,
            auto_activate: _,
            no_activate,
            no_dashboard,
        } => {
            if !dry_run {
                let _ = state::init_workspace(&ws, false)?;
            }
            let conn = db::open_workspace_db(&ws)?;
            let send_activate = !no_activate;
            let plans = tmux::launch_peers(
                &ws,
                &conn,
                peer.as_deref(),
                fresh,
                dry_run,
                send_activate,
                no_dashboard,
            )?;
            if json_mode {
                println!("{}", serde_json::to_string_pretty(&plans)?);
            } else {
                for p in &plans {
                    println!(
                        "{} [{}|acc={}] target={} worktree={} resumed={} session={}",
                        if dry_run { "DRY-RUN" } else { "LAUNCHED" },
                        p.peer_id,
                        p.account_id,
                        p.tmux_target,
                        p.worktree,
                        p.resumed,
                        p.session_id
                    );
                    println!("  cmd: {}", p.argv.join(" "));
                    if !p.post_start_commands.is_empty() {
                        println!("  post-start: {:?}", p.post_start_commands);
                    }
                }
                if !no_dashboard && ws.config.dashboard.enabled {
                    let host = std::fs::read_to_string("/etc/hostname")
                        .ok()
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty())
                        .unwrap_or_else(|| "localhost".to_string());
                    println!(
                        "{} [dashboard] target={} url=http://{}:{} (read-only LAN)",
                        if dry_run { "DRY-RUN" } else { "LAUNCHED" },
                        ws.dashboard_tmux_target(),
                        host,
                        ws.config.dashboard.port
                    );
                }
            }
            if !dry_run {
                db::append_swarm_log(
                    &ws,
                    "INFO",
                    "launch",
                    &format!(
                        "Launched {} peer(s): {}",
                        plans.len(),
                        plans
                            .iter()
                            .map(|p| format!("{}({})", p.peer_id, p.tmux_target))
                            .collect::<Vec<_>>()
                            .join(", ")
                    ),
                );
            }
            if follow && !dry_run {
                tmux::stream_swarm_logs(&ws, 80, true)?;
            } else if attach && !dry_run {
                tmux::attach_peer(&ws, peer.as_deref())?;
            }
            Ok(0)
        }

        Commands::Restart {
            peer,
            kill,
            fresh,
            no_recover_prompt,
            reason,
        } => {
            let conn = db::open_workspace_db(&ws)?;
            let list = tmux::restart_peers(
                &ws,
                &conn,
                peer.as_deref(),
                kill,
                fresh,
                !no_recover_prompt,
                &reason,
            )?;
            if json_mode {
                println!("{}", serde_json::to_string_pretty(&list)?);
            } else {
                for r in &list {
                    let handoff_part = r
                        .handoff_path
                        .as_deref()
                        .map(|p| format!(" handoff={p}"))
                        .unwrap_or_default();
                    println!(
                        "RESTARTED [{}] target={} resumed={} sigkill={} recovery_prompt={}{} ({})",
                        r.peer_id,
                        r.tmux_target,
                        r.resumed,
                        r.used_sigkill,
                        r.recovery_prompt_sent,
                        handoff_part,
                        r.reason
                    );
                }
            }
            Ok(0)
        }

        Commands::Stop {
            peer,
            kill_session,
            kill,
        } => {
            let conn = db::open_workspace_db(&ws)?;
            let stopped = tmux::stop_peers(&ws, &conn, peer.as_deref(), kill_session, kill)?;
            if json_mode {
                println!("{}", serde_json::to_string_pretty(&stopped)?);
            } else {
                println!("Stopped peers (desired_state=stopped): {}", stopped.join(", "));
            }
            Ok(0)
        }

        Commands::Attach { peer } => {
            tmux::attach_peer(&ws, peer.as_deref())?;
            Ok(0)
        }

        Commands::Logs { follow, lines } => {
            tmux::stream_swarm_logs(&ws, lines, follow)?;
            Ok(0)
        }

        Commands::Peer { cmd } => {
            let conn = db::open_workspace_db(&ws)?;
            match cmd {
                PeerCmd::Health { peer } => {
                    let list = match peer {
                        Some(p) => vec![tmux::probe_peer_health(&ws, &conn, &p)?],
                        None => tmux::probe_all_peers(&ws, &conn)?,
                    };
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&list)?);
                    } else {
                        print_peer_table(&list);
                    }
                }
                PeerCmd::Heartbeat { peer, note } => {
                    let p = resolve_peer_arg(peer)?;
                    tmux::record_heartbeat(&conn, &p, note.as_deref())?;
                    if json_mode {
                        println!("{}", serde_json::json!({"ok": true, "peer": p}));
                    } else {
                        println!("Heartbeat recorded for {p}");
                    }
                }
                PeerCmd::Capture { peer, lines } => {
                    let target = ws.tmux_target_for(&peer);
                    let text = tmux::capture_pane_for_workspace(&ws, &target, lines)?;
                    if json_mode {
                        println!("{}", serde_json::json!({"peer": peer, "target": target, "screen": text}));
                    } else {
                        println!("{text}");
                    }
                }
                PeerCmd::Nudge {
                    peer,
                    message,
                    force,
                } => {
                    let out = tmux::maybe_nudge_peer(&ws, &conn, &peer, message.as_deref(), force)?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&out)?);
                    } else {
                        println!(
                            "nudge {}: {} ({})",
                            out.peer_id,
                            if out.nudged { "SENT" } else { "SKIPPED" },
                            out.reason
                        );
                    }
                }
                PeerCmd::ResetBreaker { peer } => {
                    tmux::reset_breaker(&conn, &peer)?;
                    if json_mode {
                        println!("{}", serde_json::json!({"ok": true, "peer": peer, "breaker": "closed"}));
                    } else {
                        println!("Circuit breaker reset for {peer}");
                    }
                }
                PeerCmd::SetSession { peer, session_id } => {
                    tmux::set_session_id(&ws, &conn, &peer, &session_id)?;
                    if json_mode {
                        println!("{}", serde_json::json!({"ok": true, "peer": peer, "session_id": session_id}));
                    } else {
                        println!("Pinned session ID for {peer} -> {session_id}");
                    }
                }
                PeerCmd::Drain { peer, reason } => {
                    schedule::set_schedule_state(&ws, &conn, &peer, "draining", reason.as_deref())?;
                    let drain_status = schedule::send_drain_winddown_poke(
                        &ws,
                        &conn,
                        &peer,
                        reason.as_deref(),
                        true,
                    )?;
                    if json_mode {
                        println!(
                            "{}",
                            serde_json::json!({
                                "ok": true,
                                "peer": peer,
                                "schedule_state": "draining",
                                "reason": reason,
                                "drain_status": drain_status,
                            })
                        );
                    } else if drain_status.is_drained {
                        println!(
                            "Draining {peer}: already clear (0 owned active items, 0 open merges, 0 running jobs, 0 running subagents)."
                        );
                    } else {
                        println!(
                            "Draining {peer}: wind-down notice sent ({} owned item(s), {} open merge(s), {} running job(s), {} running subagent(s)); no new tasks will be scheduled to it.",
                            drain_status.owned_active_items.len(),
                            drain_status.open_merges.len(),
                            drain_status.running_jobs.len(),
                            drain_status.running_subagents,
                        );
                    }
                }
                PeerCmd::Pause { peer, reason } => {
                    schedule::set_schedule_state(&ws, &conn, &peer, "paused", reason.as_deref())?;
                    if json_mode {
                        println!("{}", serde_json::json!({"ok": true, "peer": peer, "schedule_state": "paused", "reason": reason}));
                    } else {
                        println!("Paused {peer}: marked out-of-service for scheduling.");
                    }
                }
                PeerCmd::Resume { peer } => {
                    schedule::set_schedule_state(&ws, &conn, &peer, "active", None)?;
                    if json_mode {
                        println!("{}", serde_json::json!({"ok": true, "peer": peer, "schedule_state": "active"}));
                    } else {
                        println!("Resumed scheduling for {peer} (schedule_state=active).");
                    }
                }
                PeerCmd::Subagents { peer, limit } => {
                    let _ = usage::sync_token_usage(&ws, &conn);
                    let list = usage::list_subagents(&conn, peer.as_deref(), limit)?;
                    let sum_map = summarizer::load_summary_map(&conn).unwrap_or_default();
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&list)?);
                    } else {
                        println!("Tracked Subagents ({}):", list.len());
                        for s in &list {
                            let sm = sum_map.get("subagent").and_then(|m| m.get(&s.id));
                            let label = sm
                                .map(|x| x.short_title.as_str())
                                .filter(|x| !x.is_empty())
                                .unwrap_or(s.name.as_str());
                            println!(
                                "  [{}] {:<8} {:<16} model={:<20} tokens={:<8} {} (started={})",
                                s.status,
                                s.peer_id,
                                s.role,
                                s.model,
                                usage::fmt_tokens(s.total_tokens),
                                label,
                                s.started_at
                            );
                            if let Some(x) = sm.filter(|x| !x.summary.is_empty()) {
                                println!("      ↳ {}", x.summary);
                            }
                        }
                    }
                }
            }
            Ok(0)
        }

        Commands::Mail { cmd } => {
            let conn = db::open_workspace_db(&ws)?;
            match cmd {
                MailCmd::Send {
                    from,
                    to,
                    subject,
                    body,
                    body_file,
                    kind,
                    priority,
                    item,
                    tier,
                    thread,
                    artifact,
                    reply_to,
                    context: context_args,
                    no_nudge,
                    allow_draining,
                } => {
                    let from_peer = from
                        .or_else(|| std::env::var("PEERSWARM_PEER").ok().filter(|s| !s.is_empty()))
                        .unwrap_or_else(|| "operator".to_string());
                    let body_text = read_text_arg(body, body_file.as_deref())?.unwrap_or_default();

                    let mut raw_ctx: Vec<models::ContextRef> = Vec::new();
                    let mut effective_thread = thread;
                    let mut effective_item = item;
                    if let Some(parent_id) = reply_to {
                        let parent = mail::get_message(&conn, parent_id)?;
                        for r in parent.context_refs {
                            raw_ctx.push(models::ContextRef {
                                kind: r.kind,
                                id: r.id,
                            });
                        }
                        if effective_thread.is_none() && !parent.thread_id.trim().is_empty() {
                            effective_thread = Some(parent.thread_id);
                        }
                        if effective_item.is_none() {
                            effective_item = parent.item_id;
                        }
                    }
                    for raw_arg in &context_args {
                        let parsed = context::parse_context_ref_cli_arg(raw_arg)
                            .map_err(anyhow::Error::msg)?;
                        if !raw_ctx
                            .iter()
                            .any(|existing| existing.kind == parsed.kind && existing.id == parsed.id)
                        {
                            raw_ctx.push(parsed);
                        }
                    }
                    let resolved_ctx = context::parse_and_validate_context_refs(&ws, &conn, &raw_ctx)
                        .map_err(anyhow::Error::msg)?;
                    let canonical_ctx = context::to_canonical_refs(&resolved_ctx);
                    if effective_item.is_none() {
                        let item_refs: Vec<i64> = resolved_ctx
                            .iter()
                            .filter(|r| r.kind == "item")
                            .filter_map(|r| r.id.parse::<i64>().ok())
                            .collect();
                        if item_refs.len() == 1 {
                            effective_item = Some(item_refs[0]);
                        }
                    }

                    let res = mail::send_mail_with_attachments_context_and_drain(
                        &ws,
                        &conn,
                        mail::SendMailInput {
                            from_peer: &from_peer,
                            to_target: &to,
                            kind: &kind,
                            priority: &priority,
                            subject: &subject,
                            body: &body_text,
                            item_id: effective_item,
                            tier_hint: tier.as_deref(),
                            thread_id: effective_thread.as_deref(),
                            artifact_path: artifact.as_deref(),
                            allow_nudge: !no_nudge,
                        },
                        reply_to,
                        None,
                        &[],
                        &canonical_ctx,
                        allow_draining,
                    )?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&res)?);
                    } else {
                        for m in &res.messages {
                            println!(
                                "Sent mail #{} (thread={}) {} -> {} [{}|{}]: {}",
                                m.id, m.thread_id, m.from_peer, m.to_peer, m.kind, m.priority, m.subject
                            );
                        }
                        if !mail::mail_is_waking(&from_peer, &kind, &priority)
                            && res.messages.iter().any(|m| m.to_peer != "operator")
                        {
                            println!(
                                "  queued quietly (routine status mail batches into the recipient's next real wake; pass --priority high to wake immediately)"
                            );
                        }
                        for w in &res.warnings {
                            eprintln!("{w}");
                        }
                        for n in &res.nudges {
                            if n.nudged {
                                println!("  nudged {} via tmux", n.peer_id);
                            }
                        }
                    }
                }
                MailCmd::Inbox {
                    peer,
                    unread,
                    limit,
                } => {
                    let p = resolve_peer_arg(peer)?;
                    let msgs = mail::inbox(&conn, &p, unread, limit)?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&msgs)?);
                    } else {
                        if msgs.is_empty() {
                            println!("No {}messages for {p}.", if unread { "unread " } else { "" });
                        } else {
                            for m in &msgs {
                                let state = if m.acked_at.is_some() {
                                    "acked"
                                } else if m.read_at.is_some() {
                                    "read"
                                } else {
                                    "NEW"
                                };
                                println!(
                                    "#{} [{}|{}|{}] {} from={} thread={} subj={:?}{}",
                                    m.id,
                                    state,
                                    m.priority,
                                    m.kind,
                                    &m.created_at,
                                    m.from_peer,
                                    m.thread_id,
                                    m.subject,
                                    m.item_id.map(|i| format!(" item=#{i}")).unwrap_or_default()
                                );
                            }
                            println!("\n{}", mail::format_operator_comms_footer(&p));
                        }
                        if let Ok(pending_revs) = review::list_pending_peer_reviews_for_reviewer(&conn, &p) {
                            if let Some(footer) = review::format_pending_peer_reviews_footer(&p, &pending_revs, chrono::Utc::now()) {
                                println!("\n{footer}");
                            }
                        }
                        if let Ok(Some(hint)) = schedule::build_soft_pacing_hint(&ws, &conn, &p) {
                            println!("\n{}", schedule::format_soft_pacing_hint(&hint));
                        }
                    }
                }
                MailCmd::Read { id, ack, peer } => {
                    let p = peer.or_else(|| std::env::var("PEERSWARM_PEER").ok().filter(|s| !s.is_empty()));
                    let m = mail::read_message(&conn, id, ack, p.as_deref())?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&m)?);
                    } else {
                        println!("Mail #{} (thread: {})", m.id, m.thread_id);
                        println!("From: {} -> To: {}", m.from_peer, m.to_peer);
                        println!("Kind: {} | Priority: {} | Sent: {}", m.kind, m.priority, m.created_at);
                        if let Some(i) = m.item_id {
                            println!("Item: #{i}");
                        }
                        if let Some(t) = &m.tier_hint {
                            println!("Suggested tier: {t}");
                        }
                        if let Some(a) = &m.artifact_path {
                            println!("Artifact: {a}");
                        }
                        if !m.context_refs.is_empty() {
                            println!("{}", context::format_context_header(&m.context_refs));
                        }
                        println!("Subject: {}", m.subject);
                        if !m.body.is_empty() {
                            println!("\n{}", m.body);
                        }
                        if let Some(auth_footer) = mail::format_peer_reply_auth_footer(&ws, &m) {
                            println!("\n{auth_footer}");
                        }
                        if m.from_peer == "operator" {
                            println!("\n{}", mail::format_operator_comms_footer(&m.to_peer));
                        }
                    }
                }
                MailCmd::Ack { ids, peer } => {
                    let p = peer.or_else(|| std::env::var("PEERSWARM_PEER").ok().filter(|s| !s.is_empty()));
                    let n = mail::ack_messages(&conn, &ids, p.as_deref())?;
                    if json_mode {
                        println!("{}", serde_json::json!({"acked": n, "ids": ids}));
                    } else {
                        println!("Acknowledged {n} message(s)");
                    }
                }
                MailCmd::Thread { thread_id } => {
                    let msgs = mail::list_thread(&conn, &thread_id)?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&msgs)?);
                    } else {
                        for m in &msgs {
                            println!(
                                "#{} [{}] {} -> {} ({}): {}\n{}\n---",
                                m.id, m.created_at, m.from_peer, m.to_peer, m.kind, m.subject, m.body
                            );
                        }
                    }
                }
                MailCmd::List { peer, item, limit } => {
                    let msgs = mail::list_all_mail(&conn, peer.as_deref(), item, limit)?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&msgs)?);
                    } else {
                        for m in &msgs {
                            println!(
                                "#{} [{}|{}] {} -> {} subj={:?} acked={}",
                                m.id,
                                m.kind,
                                m.priority,
                                m.from_peer,
                                m.to_peer,
                                m.subject,
                                m.acked_at.is_some()
                            );
                        }
                    }
                }
            }
            Ok(0)
        }

        Commands::Wait {
            peer,
            timeout,
            poll_ms,
            merges,
        } => {
            let p = resolve_peer_arg(peer)?;
            let conn = db::open_workspace_db(&ws)?;
            let wake = mail::wait_for_events(&ws, &conn, &p, timeout, poll_ms, merges)?;
            if json_mode {
                println!("{}", serde_json::to_string_pretty(&wake)?);
            } else {
                if wake.woken {
                    println!(
                        "Woke peer '{}': {} unread mail, {} pending reviews, {} pending / {} approved merges, {} open assigned items",
                        wake.peer,
                        wake.unread_messages.len(),
                        wake.pending_reviews,
                        wake.pending_merges,
                        wake.approved_merges,
                        wake.open_assigned_items
                    );
                    for m in &wake.unread_messages {
                        println!("  mail #{} [{}|{}] from={}: {}", m.id, m.priority, m.kind, m.from_peer, m.subject);
                    }
                    if !wake.unread_messages.is_empty() {
                        println!("\n{}", mail::format_operator_comms_footer(&p));
                    }
                    if wake.pending_reviews > 0 {
                        if let Ok(pending_revs) = review::list_pending_peer_reviews_for_reviewer(&conn, &p) {
                            if let Some(footer) = review::format_pending_peer_reviews_footer(&p, &pending_revs, chrono::Utc::now()) {
                                println!("\n{footer}");
                            }
                        }
                    }
                } else {
                    println!("Wait timed out for '{}' after {}s", wake.peer, timeout);
                }
                if let Some(ref hint) = wake.pacing_hint {
                    println!("\n{}", schedule::format_soft_pacing_hint(hint));
                }
            }
            Ok(if wake.woken { 0 } else { resource::EXIT_MAX_RUN_OVERRAN })
        }

        Commands::Milestone { cmd } => {
            let conn = db::open_workspace_db(&ws)?;
            match cmd {
                MilestoneCmd::Create {
                    title,
                    description,
                    active,
                    due,
                } => {
                    let m = pm::create_milestone(&conn, &title, &description, active, due.as_deref(), None)?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&m)?);
                    } else {
                        println!("Created milestone #{} '{}' (active={})", m.id, m.title, m.is_active);
                    }
                }
                MilestoneCmd::List { all } => {
                    let list = pm::list_milestones(&conn, all)?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&list)?);
                    } else {
                        for m in &list {
                            println!(
                                "#{} {} [{}]{} {}",
                                m.id,
                                if m.is_active { "*" } else { " " },
                                m.status,
                                m.gh_number.map(|g| format!(" (gh:#{g})")).unwrap_or_default(),
                                m.title
                            );
                        }
                    }
                }
                MilestoneCmd::Show { milestone } => {
                    let m = pm::get_milestone(&conn, &milestone)?;
                    let items = pm::list_items(
                        &conn,
                        &pm::ItemFilter {
                            milestone: Some(&m.title),
                            include_closed: true,
                            ..Default::default()
                        },
                    )?;
                    if json_mode {
                        println!("{}", serde_json::json!({"milestone": m, "items": items}));
                    } else {
                        println!("Milestone #{} '{}' [{}] active={}", m.id, m.title, m.status, m.is_active);
                        if !m.description.is_empty() {
                            println!("{}", m.description);
                        }
                        println!("Items ({}):", items.len());
                        for it in &items {
                            println!(
                                "  #{} [{}|{}|{}|owner={}] {}",
                                it.id,
                                it.status,
                                it.priority,
                                it.kind,
                                it.owner_peer.as_deref().unwrap_or("-"),
                                it.title
                            );
                        }
                    }
                }
                MilestoneCmd::Activate { milestone } => {
                    let m = pm::activate_milestone(&conn, &milestone)?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&m)?);
                    } else {
                        println!("Active milestone is now #{} '{}'", m.id, m.title);
                    }
                }
                MilestoneCmd::Close { milestone } => {
                    let m = pm::close_milestone(&conn, &milestone)?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&m)?);
                    } else {
                        println!("Closed milestone #{} '{}'", m.id, m.title);
                    }
                }
            }
            Ok(0)
        }

        Commands::Item { cmd } => {
            let conn = db::open_workspace_db(&ws)?;
            match cmd {
                ItemCmd::Create {
                    title,
                    kind,
                    priority,
                    tier,
                    milestone,
                    parent,
                    owner,
                    created_by,
                    branch,
                    labels,
                    body,
                    body_file,
                    gh_issue,
                    force,
                } => {
                    let body_text = read_text_arg(body, body_file.as_deref())?.unwrap_or_default();
                    let creator = created_by
                        .or_else(|| std::env::var("PEERSWARM_PEER").ok().filter(|s| !s.is_empty()))
                        .unwrap_or_else(|| "operator".to_string());
                    if let Some(ref o) = owner {
                        if !o.is_empty() && o != "none" && o != "-" {
                            pm::ensure_peer_accepts_new_item(&conn, o, force)?;
                            if !force {
                                if let Some(pcfg) = ws.config.peers.get(o.as_str()) {
                                    if !pcfg.supports_tier(&tier) {
                                        anyhow::bail!(
                                            "refusing to assign tier='{tier}' item to '{o}': peer only supports tiers [{}] (pass --force to override)",
                                            pcfg.effective_supported_tiers().join(", ")
                                        );
                                    }
                                }
                            }
                        }
                    }
                    let it = pm::create_item(
                        &conn,
                        pm::CreateItemInput {
                            title: &title,
                            body: &body_text,
                            kind: &kind,
                            priority: &priority,
                            tier: &tier,
                            milestone: milestone.as_deref(),
                            parent_id: parent,
                            owner_peer: owner.as_deref(),
                            created_by: &creator,
                            branch: branch.as_deref(),
                            labels: &labels,
                            gh_issue_number: gh_issue,
                            gh_pr_number: None,
                        },
                    )?;
                    let notifs = pm::notify_item_created(&ws, &conn, &it, &creator);
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&it)?);
                    } else {
                        println!(
                            "Created item #{} [{}|{}|tier={}|ms={}] {}",
                            it.id,
                            it.kind,
                            it.priority,
                            it.tier,
                            it.milestone_title.as_deref().unwrap_or("-"),
                            it.title
                        );
                        for n in &notifs {
                            println!("  notified {} (mail #{}, kind={})", n.peer_id, n.mail_id, n.kind);
                        }
                    }
                }
                ItemCmd::List {
                    milestone,
                    owner,
                    status,
                    kind,
                    tier,
                    all,
                    claimable,
                    peer,
                } => {
                    if claimable {
                        let p = resolve_peer_arg(peer)?;
                        let mut items = schedule::list_claimable_items_for_peer(
                            &ws,
                            &conn,
                            &p,
                            chrono::Utc::now(),
                            milestone.as_deref(),
                        )?;
                        if let Some(ref own) = owner {
                            items.retain(|it| it.owner_peer.as_deref() == Some(own.as_str()));
                        }
                        if let Some(ref st) = status {
                            items.retain(|it| it.status.eq_ignore_ascii_case(st));
                        }
                        if let Some(ref k) = kind {
                            items.retain(|it| it.kind.eq_ignore_ascii_case(k));
                        }
                        if let Some(ref t) = tier {
                            items.retain(|it| it.tier.eq_ignore_ascii_case(t));
                        }
                        if json_mode {
                            println!("{}", serde_json::to_string_pretty(&items)?);
                        } else if items.is_empty() {
                            println!("No claimable work items for peer '{p}'.");
                        } else {
                            println!("Claimable work items for '{p}' ({} total):", items.len());
                            for it in &items {
                                let hw_tag = if it.gpu_affinity {
                                    let ptag = if it.gpu_payload.is_empty() {
                                        "rtx"
                                    } else {
                                        it.gpu_payload.as_str()
                                    };
                                    if it.hw_fits_now {
                                        format!("|GPU:{ptag}")
                                    } else {
                                        format!("|GPU:{ptag}:busy")
                                    }
                                } else {
                                    String::new()
                                };
                                let claim_tag = match it.claim_kind.as_str() {
                                    "own" => "own".to_string(),
                                    "unowned" => "unowned".to_string(),
                                    "donor_reclaimable" => format!(
                                        "reclaimable:{}, idle {}m",
                                        it.owner_peer.as_deref().unwrap_or("-"),
                                        it.idle_mins
                                    ),
                                    "cross_claim_open" => format!(
                                        "cross-claim open from {}, idle {}m",
                                        it.owner_peer.as_deref().unwrap_or("-"),
                                        it.idle_mins
                                    ),
                                    "cross_claim_stalled" => format!(
                                        "cross-claim idle in_progress from {}, {}m idle, 0 live work",
                                        it.owner_peer.as_deref().unwrap_or("-"),
                                        it.idle_mins
                                    ),
                                    other => other.to_string(),
                                };
                                println!(
                                    "#{} [{}|{}|{}|tier={}|ms={}{}] ({}) {}",
                                    it.id,
                                    it.status,
                                    it.priority,
                                    it.kind,
                                    it.tier,
                                    it.milestone_title.as_deref().unwrap_or("-"),
                                    hw_tag,
                                    claim_tag,
                                    it.title
                                );
                            }
                        }
                    } else {
                        let items = pm::list_items(
                            &conn,
                            &pm::ItemFilter {
                                milestone: milestone.as_deref(),
                                owner: owner.as_deref(),
                                status: status.as_deref(),
                                kind: kind.as_deref(),
                                tier: tier.as_deref(),
                                include_closed: all,
                            },
                        )?;
                        if json_mode {
                            println!("{}", serde_json::to_string_pretty(&items)?);
                        } else if items.is_empty() {
                            println!("No matching work items.");
                        } else {
                            for it in &items {
                                println!(
                                    "#{} [{}|{}|{}|tier={}|owner={}|ms={}] {}{}",
                                    it.id,
                                    it.status,
                                    it.priority,
                                    it.kind,
                                    it.tier,
                                    it.owner_peer.as_deref().unwrap_or("-"),
                                    it.milestone_title.as_deref().unwrap_or("-"),
                                    it.title,
                                    it.gh_issue_number.map(|g| format!(" (gh:#{g})")).unwrap_or_default()
                                );
                            }
                        }
                    }
                }
                ItemCmd::Show { id } => {
                    let it = pm::get_item(&conn, id)?;
                    let (blocked_by, blocks) = pm::item_deps(&conn, id)?;
                    let comments = pm::list_comments(&conn, id)?;
                    if json_mode {
                        println!("{}", serde_json::json!({
                            "item": it,
                            "blocked_by": blocked_by,
                            "blocks": blocks,
                            "comments": comments
                        }));
                    } else {
                        println!("Item #{}: {}", it.id, it.title);
                        println!(
                            "Status: {} | Priority: {} | Kind: {} | Tier: {} | Owner: {}",
                            it.status,
                            it.priority,
                            it.kind,
                            it.tier,
                            it.owner_peer.as_deref().unwrap_or("-")
                        );
                        println!(
                            "Milestone: {} | Branch: {} | GH Issue: {:?} | GH PR: {:?}",
                            it.milestone_title.as_deref().unwrap_or("-"),
                            it.branch.as_deref().unwrap_or("-"),
                            it.gh_issue_number,
                            it.gh_pr_number
                        );
                        if !blocked_by.is_empty() || !blocks.is_empty() {
                            println!("Deps: blocked_by={:?} blocks={:?}", blocked_by, blocks);
                        }
                        if !it.body.is_empty() {
                            println!("\n{}", it.body);
                        }
                        if !comments.is_empty() {
                            println!("\nComments ({}):", comments.len());
                            for c in &comments {
                                println!("  [{}] {}: {}", c.created_at, c.author, c.body);
                            }
                        }
                    }
                }
                ItemCmd::Update {
                    id,
                    title,
                    body,
                    body_file,
                    status,
                    priority,
                    tier,
                    owner,
                    milestone,
                    branch,
                    worktree,
                    labels,
                    gh_issue,
                    gh_pr,
                    actor,
                    force,
                } => {
                    let body_text = read_text_arg(body, body_file.as_deref())?;
                    let actor_s = actor
                        .or_else(|| std::env::var("PEERSWARM_PEER").ok().filter(|s| !s.is_empty()))
                        .unwrap_or_else(|| "operator".to_string());
                    let prev_item = pm::get_item(&conn, id).ok();
                    let prev_status = prev_item.as_ref().map(|i| i.status.clone());
                    if let Some(ref new_owner) = owner {
                        let clearing = new_owner.is_empty() || new_owner == "none" || new_owner == "-";
                        let unchanged = prev_item
                            .as_ref()
                            .and_then(|p| p.owner_peer.as_deref())
                            == Some(new_owner.as_str());
                        if !clearing && !unchanged {
                            pm::ensure_peer_accepts_new_item(&conn, new_owner, force)?;
                            if !force {
                                let eff_tier = tier
                                    .as_deref()
                                    .or_else(|| prev_item.as_ref().map(|p| p.tier.as_str()))
                                    .unwrap_or("standard");
                                if let Some(pcfg) = ws.config.peers.get(new_owner.as_str()) {
                                    if !pcfg.supports_tier(eff_tier) {
                                        anyhow::bail!(
                                            "refusing to assign item #{id} (tier='{eff_tier}') to '{new_owner}': peer only supports tiers [{}] (pass --force to override)",
                                            pcfg.effective_supported_tiers().join(", ")
                                        );
                                    }
                                }
                            }
                        }
                    }
                    let it = pm::update_item(
                        &conn,
                        id,
                        pm::UpdateItemInput {
                            title: title.as_deref(),
                            body: body_text.as_deref(),
                            status: status.as_deref(),
                            priority: priority.as_deref(),
                            tier: tier.as_deref(),
                            owner_peer: owner.as_deref(),
                            milestone: milestone.as_deref(),
                            branch: branch.as_deref(),
                            worktree_path: worktree.as_deref(),
                            labels: labels.as_deref(),
                            gh_issue_number: gh_issue,
                            gh_pr_number: gh_pr,
                            actor: &actor_s,
                        },
                    )?;
                    let notifs = prev_item
                        .as_ref()
                        .map(|prev| pm::notify_item_updated(&ws, &conn, prev, &it, &actor_s))
                        .unwrap_or_default();
                    let followups = if matches!(it.status.as_str(), "done" | "cancelled")
                        && !matches!(prev_status.as_deref(), Some("done" | "cancelled"))
                    {
                        schedule::handle_item_completion_followups(&ws, &conn, it.id, &actor_s, true).ok()
                    } else {
                        None
                    };
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&it)?);
                    } else {
                        println!("Updated item #{} [{}|owner={}] {}", it.id, it.status, it.owner_peer.as_deref().unwrap_or("-"), it.title);
                        for n in &notifs {
                            println!("  notified {} (mail #{}, kind={})", n.peer_id, n.mail_id, n.kind);
                        }
                        if let Some(ref fu) = followups {
                            for line in schedule::format_followup_cli_lines(fu) {
                                println!("{line}");
                            }
                        }
                    }
                }
                ItemCmd::Claim { id, peer, force } => {
                    let p = resolve_peer_arg(peer)?;
                    let prev = pm::get_item(&conn, id)?;
                    let decision = schedule::check_cross_claim_eligibility(
                        &ws,
                        &conn,
                        &prev,
                        &p,
                        chrono::Utc::now(),
                    )?;
                    if !force {
                        if let Some(pcfg) = ws.config.peers.get(p.as_str()) {
                            let already_in_progress = prev.owner_peer.as_deref() == Some(p.as_str())
                                && prev.status == "in_progress";
                            if !already_in_progress && !pcfg.supports_tier(&prev.tier) {
                                anyhow::bail!(
                                    "cannot claim item #{id} (tier='{}') for '{p}': peer only supports tiers [{}] (pass --force to override)",
                                    prev.tier,
                                    pcfg.effective_supported_tiers().join(", ")
                                );
                            }
                        }
                        if let schedule::CrossClaimDecision::Blocked { ref reason } = decision {
                            anyhow::bail!("cannot claim item #{id} for '{p}': {reason}");
                        }
                    }
                    let it = pm::claim_item_with_force(&conn, id, &p, force)?;
                    let cross_claimed_from = prev
                        .owner_peer
                        .as_deref()
                        .filter(|old| *old != p.as_str())
                        .map(str::to_string);
                    if let Some(ref old_owner) = cross_claimed_from {
                        let note = match &decision {
                            schedule::CrossClaimDecision::CrossClaim { reason, .. } => {
                                format!("Cross-claimed from {old_owner} ({reason}).")
                            }
                            schedule::CrossClaimDecision::Blocked { reason } => {
                                format!("Force-claimed from {old_owner} (overrode guard: {reason}).")
                            }
                            schedule::CrossClaimDecision::Direct => {
                                format!("Claimed from {old_owner}.")
                            }
                        };
                        let _ = pm::add_comment(&conn, id, &p, &note);
                    }
                    let notifs = pm::notify_item_updated(&ws, &conn, &prev, &it, &p);
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&it)?);
                    } else {
                        if let Some(ref old_owner) = cross_claimed_from {
                            println!(
                                "Peer '{p}' cross-claimed item #{} from '{old_owner}': {}",
                                it.id, it.title
                            );
                        } else {
                            println!("Peer '{p}' claimed item #{}: {}", it.id, it.title);
                        }
                        for n in &notifs {
                            println!(
                                "  notified {} (mail #{}, kind={})",
                                n.peer_id, n.mail_id, n.kind
                            );
                        }
                    }
                }
                ItemCmd::Comment {
                    id,
                    author,
                    body,
                    body_file,
                } => {
                    let text = read_text_arg(body, body_file.as_deref())?
                        .ok_or_else(|| anyhow::anyhow!("provide --body or --body-file"))?;
                    let who = author
                        .or_else(|| std::env::var("PEERSWARM_PEER").ok().filter(|s| !s.is_empty()))
                        .unwrap_or_else(|| "operator".to_string());
                    let c = pm::add_comment(&conn, id, &who, &text)?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&c)?);
                    } else {
                        println!("Added comment #{} on item #{id}", c.id);
                    }
                }
                ItemCmd::Dep { cmd } => match cmd {
                    DepCmd::Add { blocker_id, blocks } => {
                        pm::add_dep(&conn, blocker_id, blocks)?;
                        println!("Item #{blocker_id} now blocks #{blocks}");
                    }
                    DepCmd::Rm { blocker_id, blocks } => {
                        pm::remove_dep(&conn, blocker_id, blocks)?;
                        println!("Removed dependency #{blocker_id} -> #{blocks}");
                    }
                },
            }
            Ok(0)
        }

        Commands::Merge { cmd } => {
            let conn = db::open_workspace_db(&ws)?;
            match cmd {
                MergeCmd::Enqueue {
                    item,
                    branch,
                    base,
                    sha,
                    peer,
                    review_tier,
                    reviewer,
                    reviewer_tier,
                    artifact,
                    no_mail,
                    closes_item,
                    summary,
                    pr,
                } => {
                    let by = peer
                        .or_else(|| std::env::var("PEERSWARM_PEER").ok().filter(|s| !s.is_empty()))
                        .unwrap_or_else(|| "operator".to_string());
                    let base_branch = base.unwrap_or_else(|| ws.config.project.integration_branch.clone());
                    let mut warnings: Vec<String> = Vec::new();
                    let mut effective_sha = sha.clone();
                    let mut review_preflight: Option<review::MergeReviewPreflight> = None;
                    if let Some(rev_spec) = reviewer.as_deref() {
                        // Validate merge options and run git/review preflight BEFORE inserting the
                        // merge row so a refused preflight never leaves an orphan `pending` merge
                        // row (I6) and abbreviated `--sha` values expand to full 40-hex before
                        // review reuse lookup (N2).
                        merge::validate_enqueue_options(&review_tier, item, closes_item)?;
                        let pre = review::preflight_merge_review(
                            &ws,
                            &conn,
                            &by,
                            rev_spec,
                            &reviewer_tier,
                            Some(&branch),
                            sha.as_deref(),
                            "auto",
                            false,
                        )?;
                        if let Some(ref resolved_sha) = pre.resolved_sha {
                            effective_sha = Some(resolved_sha.clone());
                        }
                        warnings.extend(pre.warnings.iter().cloned());
                        review_preflight = Some(pre);
                    } else if let Some(raw_sha) = sha.as_deref() {
                        // Best-effort local-only SHA canonicalization (zero network fetches)
                        // so abbreviated `--sha` values match stored 40-hex reviews cleanly.
                        if let Some((_, full_sha)) =
                            ocr::resolve_local_commit_in_workspace(&ws, Some(&branch), raw_sha)
                        {
                            effective_sha = Some(full_sha);
                        }
                    }
                    let mut m = merge::enqueue_merge_with_options_inner(
                        Some(&ws),
                        &conn,
                        item,
                        &branch,
                        &base_branch,
                        effective_sha.as_deref(),
                        &by,
                        &review_tier,
                        None,
                        closes_item,
                        &summary,
                        pr,
                        false,
                    )?;
                    let mut created_review: Option<models::ReviewRecord> = None;
                    let mut reused_review = false;
                    let mut auto_linked_review: Option<review::AutoLinkMergeReviewResult> = None;
                    if let Some(rev_spec) = reviewer.as_deref() {
                        let req = review::attach_or_request_merge_review_with_preflight(
                            &ws,
                            &conn,
                            review::RequestReviewInput {
                                kind: "code",
                                author_peer: &by,
                                reviewer_spec: rev_spec,
                                requested_tier: &reviewer_tier,
                                merge_id: Some(m.id),
                                item_id: item,
                                branch: Some(&branch),
                                head_sha: effective_sha.as_deref(),
                                base_sha: None,
                                artifact_path: artifact.as_deref(),
                                summary: &summary,
                                engine: "auto",
                                // Peer-assigned reviews always notify the reviewer so pending reviews
                                // cannot silently ghost coordinators (OCR-routed reviews skip mail automatically).
                                send_mail: true,
                                no_probe: false,
                            },
                            review_preflight.as_ref(),
                        )?;
                        if no_mail
                            && req
                                .review
                                .as_ref()
                                .is_some_and(|rv| rv.review_engine != "ocr")
                        {
                            warnings.push(
                                "--no-mail ignored for peer-assigned review so reviewer is notified."
                                    .to_string(),
                            );
                        }
                        warnings.extend(req.warnings);
                        created_review = req.review;
                        reused_review = req.reused;
                        m = merge::get_merge(&conn, m.id)?;
                    } else if effective_sha.is_some() {
                        auto_linked_review = review::auto_link_matching_reviews_for_merge(
                            Some(&ws),
                            &conn,
                            m.id,
                            true,
                        )?;
                        if auto_linked_review.is_some() {
                            m = merge::get_merge(&conn, m.id)?;
                        }
                    }
                    let steward = schedule::select_duty_steward(&ws, &conn, &[by.as_str()]).ok();
                    let mut steward_notified_mail: Option<(String, i64)> = None;
                    if !no_mail && (created_review.is_none() || m.status == "approved") {
                        if let Some(ref choice) = steward {
                            if choice.should_offload_master()
                                && choice.peer_id != by
                                && ws.config.peers.contains_key(&choice.peer_id)
                            {
                                let item_tag = m
                                    .item_id
                                    .map(|iid| format!(" (item #{iid})"))
                                    .unwrap_or_default();
                                if let Ok(sent) = mail::send_mail(
                                    &ws,
                                    &conn,
                                    mail::SendMailInput {
                                        from_peer: &by,
                                        to_target: &choice.peer_id,
                                        kind: "request",
                                        priority: "normal",
                                        subject: &format!(
                                            "Ready to land: merge #{} ({}){} [duty steward]",
                                            m.id, m.branch, item_tag
                                        ),
                                        body: &format!(
                                            "Duty steward landing: official master '{}' is {}; routed to '{}' ({}).\nMerge #{} [tier={}] {} -> {} by {}{}.\nSummary: {}\nClaim & land via: `peerswarm merge claim {} --peer {}` -> verify/land -> `peerswarm merge set-status {} --status merged --actor {} --sha <sha>`.",
                                            choice.official_master,
                                            choice.master_routing_status,
                                            choice.peer_id,
                                            choice.reason,
                                            m.id,
                                            m.review_tier,
                                            m.branch,
                                            m.base_branch,
                                            m.submitted_by,
                                            item_tag,
                                            if m.summary.is_empty() { "-" } else { m.summary.as_str() },
                                            m.id,
                                            choice.peer_id,
                                            m.id,
                                            choice.peer_id
                                        ),
                                        item_id: m.item_id,
                                        tier_hint: None,
                                        thread_id: None,
                                        artifact_path: artifact.as_deref(),
                                        allow_nudge: true,
                                    },
                                ) {
                                    if let Some(msg) = sent.messages.first() {
                                        steward_notified_mail = Some((choice.peer_id.clone(), msg.id));
                                    }
                                }
                            }
                        }
                    }
                    if json_mode {
                        if let Some(rv) = created_review {
                            println!("{}", serde_json::json!({"merge": m, "review": rv, "reused": reused_review, "warnings": warnings}));
                        } else if !warnings.is_empty() {
                            println!("{}", serde_json::json!({"merge": m, "reused": reused_review, "warnings": warnings}));
                        } else {
                            println!("{}", serde_json::to_string_pretty(&m)?);
                        }
                    } else {
                        let item_str = m
                            .item_id
                            .map(|iid| format!("#{iid}"))
                            .unwrap_or_else(|| "-".to_string());
                        println!(
                            "Enqueued merge #{} [tier={}] ({} -> {}) item={} closes_item={}",
                            m.id, m.review_tier, m.branch, m.base_branch, item_str, m.closes_item
                        );
                        if let Some(rv) = created_review {
                            let eng = if rv.review_engine == "ocr" {
                                format!(
                                    ", engine=ocr/{}",
                                    rv.ocr_model.as_deref().unwrap_or("default")
                                )
                            } else {
                                String::new()
                            };
                            let verb = if reused_review { "reused" } else { "requested" };
                            println!(
                                "  {verb} cross-vendor code review #{} -> {} (tier={}, R{}{})",
                                rv.id, rv.reviewer_peer, rv.requested_tier, rv.round, eng
                            );
                        } else if let Some(ref linked) = auto_linked_review {
                            println!(
                                "  auto-linked {} code review #{} -> {} ({})",
                                linked.review.status,
                                linked.review.id,
                                linked.review.reviewer_peer,
                                linked.evaluation.state_label
                            );
                        }
                        if let Some(ref choice) = steward {
                            if choice.should_offload_master() {
                                println!(
                                    "  duty steward (lander): {} (official master '{}' is {}; {})",
                                    choice.peer_id,
                                    choice.official_master,
                                    choice.master_routing_status,
                                    choice.reason
                                );
                            } else {
                                println!(
                                    "  designated lander: {} ({})",
                                    choice.official_master, choice.master_routing_status
                                );
                            }
                        }
                        if let Some((ref peer_id, mail_id)) = steward_notified_mail {
                            println!("  notified duty steward {} (mail #{})", peer_id, mail_id);
                        }
                        for w in &warnings {
                            println!("  ! {w}");
                        }
                    }
                }
                MergeCmd::Show { id } => {
                    let m = merge::get_merge(&conn, id)?;
                    let approval = review::evaluate_merge_approval(Some(&ws), &conn, &m)?;
                    if json_mode {
                        let mut val = serde_json::to_value(&m)?;
                        if let Some(obj) = val.as_object_mut() {
                            obj.insert(
                                "reviewed_sha".to_string(),
                                serde_json::to_value(&approval.reviewed_sha)?,
                            );
                            obj.insert(
                                "review_approval".to_string(),
                                serde_json::to_value(&approval)?,
                            );
                        }
                        println!("{}", serde_json::to_string_pretty(&val)?);
                    } else {
                        let item_str = m
                            .item_id
                            .map(|iid| format!("#{iid}"))
                            .unwrap_or_else(|| "-".to_string());
                        println!(
                            "Merge #{} [{}|{}|rev={}] {} -> {}",
                            m.id,
                            m.status,
                            m.review_tier,
                            m.reviewer_peer.as_deref().unwrap_or("-"),
                            m.branch,
                            m.base_branch
                        );
                        println!(
                            "  item={} closes_item={} by={} claimed={} sha={} reviewed_sha={} ({}) pr={:?}",
                            item_str,
                            m.closes_item,
                            m.submitted_by,
                            m.claimed_by.as_deref().unwrap_or("-"),
                            m.head_sha.as_deref().unwrap_or("-"),
                            approval.reviewed_sha.as_deref().unwrap_or("-"),
                            approval.state_label,
                            m.gh_pr_number
                        );
                        if !m.summary.is_empty() {
                            println!("  summary: {}", m.summary);
                        }
                        if let Some(ref note) = m.note {
                            if !note.is_empty() {
                                println!("  note: {}", note);
                            }
                        }
                    }
                }
                MergeCmd::List { status } => {
                    let list = merge::list_merges(&conn, status.as_deref())?;
                    if json_mode {
                        let mut out_vals = Vec::with_capacity(list.len());
                        for m in &list {
                            let approval = review::evaluate_merge_approval(Some(&ws), &conn, m)?;
                            let mut val = serde_json::to_value(m)?;
                            if let Some(obj) = val.as_object_mut() {
                                obj.insert(
                                    "reviewed_sha".to_string(),
                                    serde_json::to_value(&approval.reviewed_sha)?,
                                );
                                obj.insert(
                                    "review_approval".to_string(),
                                    serde_json::to_value(&approval)?,
                                );
                            }
                            out_vals.push(val);
                        }
                        println!("{}", serde_json::to_string_pretty(&out_vals)?);
                    } else if list.is_empty() {
                        println!("Merge queue is empty.");
                    } else {
                        for m in &list {
                            let approval = review::evaluate_merge_approval(Some(&ws), &conn, m)?;
                            let item_str = m
                                .item_id
                                .map(|iid| format!("#{iid}"))
                                .unwrap_or_else(|| "-".to_string());
                            let rev_sha_tag = match (
                                approval.reviewed_sha.as_deref(),
                                approval.stale,
                                approval.kind,
                            ) {
                                (Some(rsha), true, _) => format!(
                                    " reviewed_sha={}(STALE)",
                                    review::short_sha(rsha)
                                ),
                                (None, true, _) => " reviewed_sha=-(STALE)".to_string(),
                                (
                                    Some(rsha),
                                    false,
                                    Some(review::MergeApprovalKind::RebaseEquivalent),
                                ) => format!(
                                    " reviewed_sha={}(rebase)",
                                    review::short_sha(rsha)
                                ),
                                (Some(rsha), false, _) => {
                                    format!(" reviewed_sha={}", review::short_sha(rsha))
                                }
                                (None, false, _) => String::new(),
                            };
                            println!(
                                "#{} [{}|{}|rev={}] {} -> {} item={} closes_item={} by={} claimed={} sha={}{} pr={:?} {}",
                                m.id,
                                m.status,
                                m.review_tier,
                                m.reviewer_peer.as_deref().unwrap_or("-"),
                                m.branch,
                                m.base_branch,
                                item_str,
                                m.closes_item,
                                m.submitted_by,
                                m.claimed_by.as_deref().unwrap_or("-"),
                                m.head_sha.as_deref().unwrap_or("-"),
                                rev_sha_tag,
                                m.gh_pr_number,
                                m.summary
                            );
                        }
                    }
                }
                MergeCmd::Claim { id, peer } => {
                    let p = resolve_peer_arg(peer)?;
                    let m = merge::claim_merge(&conn, id, &p)?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&m)?);
                    } else {
                        println!("Claimed merge #{} ({}) for {p}", m.id, m.branch);
                    }
                }
                MergeCmd::SetStatus {
                    id,
                    status,
                    actor,
                    note,
                    sha,
                    pr,
                    landing_record,
                } => {
                    let who = actor
                        .or_else(|| std::env::var("PEERSWARM_PEER").ok().filter(|s| !s.is_empty()))
                        .unwrap_or_else(|| "operator".to_string());
                    let pre = merge::get_merge(&conn, id)?;
                    let prev_item_status = pre
                        .item_id
                        .and_then(|iid| pm::get_item(&conn, iid).ok().map(|i| i.status));
                    let resolved_sha = sha.as_deref().map(|raw_sha| {
                        ocr::resolve_local_commit_in_workspace(&ws, Some(&pre.branch), raw_sha)
                            .map(|(_, full)| full)
                            .unwrap_or_else(|| raw_sha.to_string())
                    });
                    let effective_sha = resolved_sha
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .or(pre.head_sha.as_deref());
                    let std_approval = if status == "merged" && pre.review_tier == "standard" {
                        Some(review::evaluate_merge_approval_for_sha(
                            Some(&ws),
                            &conn,
                            &pre,
                            effective_sha,
                        )?)
                    } else {
                        None
                    };
                    let unreviewed_std = match std_approval {
                        Some(ref eval) => {
                            !eval.approved && !(effective_sha.is_none() && pre.status == "approved")
                        }
                        None => false,
                    };
                    // Optional proof that land-pr created this PR. A bad record is never an error.
                    let (record, record_problem) = match own_pr::load_landing_record(
                        &landing_record,
                        &ws.config.github,
                        &status,
                        resolved_sha.as_deref(),
                        pr,
                    ) {
                        Ok(record) => (record, None),
                        Err(reason) => (None, Some(reason)),
                    };
                    let m = merge::set_merge_status_with_record_in_workspace(
                        &ws,
                        &conn,
                        id,
                        &status,
                        &who,
                        note.as_deref(),
                        resolved_sha.as_deref(),
                        pr,
                        record.as_ref(),
                    )?;
                    let followups = if status == "merged" && m.closes_item {
                        if let Some(iid) = m.item_id {
                            if !matches!(prev_item_status.as_deref(), Some("done" | "cancelled")) {
                                schedule::handle_item_completion_followups(&ws, &conn, iid, &who, true).ok()
                            } else {
                                None
                            }
                        } else {
                            None
                        }
                    } else {
                        None
                    };
                    if let Some(reason) = record_problem {
                        use std::io::Write;
                        // Not eprintln!, which panics if stderr is closed.
                        let _ = writeln!(
                            std::io::stderr(),
                            "warning: landing record not used ({reason}); the PR stays new in Inbound"
                        );
                    }
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&m)?);
                    } else {
                        let item_str = m
                            .item_id
                            .map(|iid| format!("#{iid}"))
                            .unwrap_or_else(|| "-".to_string());
                        println!(
                            "Merge #{} ({}) -> {} (item={}, closes_item={})",
                            m.id, m.branch, m.status, item_str, m.closes_item
                        );
                        if status == "merged" {
                            if let Some(iid) = m.item_id {
                                if let Ok(item_after) = pm::get_item(&conn, iid) {
                                    if m.closes_item {
                                        println!("  closed linked item #{} -> {}", iid, item_after.status);
                                    } else {
                                        println!(
                                            "  linked item #{} remains {} (closes_item=false)",
                                            iid, item_after.status
                                        );
                                    }
                                }
                            }
                            if let Some(ref fu) = followups {
                                for line in schedule::format_followup_cli_lines(fu) {
                                    println!("{line}");
                                }
                            }
                        }
                        if unreviewed_std {
                            if let Some(ref eval) = std_approval {
                                if eval.stale {
                                    println!(
                                        "  NOTE: standard-tier merge #{} landed at {} without approval for that SHA (reviewed_sha={}, {}; use `--review-tier fast` for Tier 0 changes).",
                                        m.id,
                                        eval.merge_sha.as_deref().unwrap_or("-"),
                                        eval.reviewed_sha.as_deref().unwrap_or("-"),
                                        eval.state_label,
                                    );
                                } else {
                                    println!(
                                        "  NOTE: standard-tier merge #{} landed without an approved/waived cross-vendor review (use `--review-tier fast` for Tier 0 changes).",
                                        m.id
                                    );
                                }
                            }
                        }
                    }
                }
            }
            Ok(0)
        }

        Commands::Review { cmd } => {
            let conn = db::open_workspace_db(&ws)?;
            match cmd {
                ReviewCmd::Request {
                    kind,
                    from,
                    to,
                    tier,
                    merge,
                    item,
                    branch,
                    sha,
                    base,
                    artifact,
                    summary,
                    engine,
                    no_mail,
                    no_probe,
                } => {
                    let author = resolve_peer_arg(from)?;
                    let res = review::request_review(
                        &ws,
                        &conn,
                        review::RequestReviewInput {
                            kind: &kind,
                            author_peer: &author,
                            reviewer_spec: &to,
                            requested_tier: &tier,
                            merge_id: merge,
                            item_id: item,
                            branch: branch.as_deref(),
                            head_sha: sha.as_deref(),
                            base_sha: base.as_deref(),
                            artifact_path: artifact.as_deref(),
                            summary: &summary,
                            engine: &engine,
                            // Peer-assigned reviews always notify the reviewer so pending reviews
                            // cannot silently ghost coordinators (OCR-routed reviews skip mail automatically).
                            send_mail: true,
                            no_probe,
                        },
                    )?;
                    let mut res = res;
                    if no_mail && res.reviews.iter().any(|rv| rv.review_engine != "ocr") {
                        res.warnings.push(
                            "--no-mail ignored for peer-assigned review(s) so reviewers are always notified."
                                .to_string(),
                        );
                    }
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&res)?);
                    } else {
                        for rv in &res.reviews {
                            let eng = if rv.review_engine == "ocr" {
                                format!(
                                    " [ocr:{} {}]",
                                    rv.ocr_status.as_deref().unwrap_or("queued"),
                                    rv.ocr_model.as_deref().unwrap_or("-")
                                )
                            } else if rv.ocr_status.as_deref() == Some("fallback") {
                                " [peer fallback]".to_string()
                            } else {
                                String::new()
                            };
                            println!(
                                "Requested {} review #{} (R{}, tier={}): {} -> {}{}{}",
                                rv.kind,
                                rv.id,
                                rv.round,
                                rv.requested_tier,
                                rv.author_peer,
                                rv.reviewer_peer,
                                rv.merge_id
                                    .map(|m| format!(" [merge #{m}]"))
                                    .unwrap_or_default(),
                                eng
                            );
                        }
                        for w in &res.warnings {
                            println!("  ! {w}");
                        }
                    }
                }
                ReviewCmd::Claim { id, peer } => {
                    let actor = resolve_peer_arg(peer)?;
                    let rv = review::claim_review(&conn, id, &actor)?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&rv)?);
                    } else {
                        println!("Review #{} marked in_progress by {actor}", rv.id);
                    }
                }
                ReviewCmd::Submit {
                    id,
                    peer,
                    verdict,
                    actual_tier,
                    blockers,
                    important,
                    nits,
                    summary,
                    report,
                    no_mail,
                } => {
                    let actor = resolve_peer_arg(peer)?;
                    let rv = review::submit_review(
                        &ws,
                        &conn,
                        review::SubmitReviewInput {
                            id,
                            actor: &actor,
                            verdict: &verdict,
                            actual_tier: actual_tier.as_deref(),
                            blockers_count: blockers,
                            important_count: important,
                            nits_count: nits,
                            summary: &summary,
                            report_path: report.as_deref(),
                            send_mail: !no_mail,
                        },
                    )?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&rv)?);
                    } else {
                        println!(
                            "Submitted {} review #{} -> {} (B={} I={} N={}{})",
                            rv.kind,
                            rv.id,
                            rv.status,
                            rv.blockers_count,
                            rv.important_count,
                            rv.nits_count,
                            rv.actual_tier
                                .as_deref()
                                .map(|t| format!(", tier={t}"))
                                .unwrap_or_default()
                        );
                        if rv.status == "approved" && rv.kind == "code" {
                            if let Some(merge_id) = rv.merge_id {
                                if let Ok(choice) = schedule::select_duty_steward(
                                    &ws,
                                    &conn,
                                    &[rv.author_peer.as_str()],
                                ) {
                                    if choice.should_offload_master() && choice.peer_id == actor {
                                        println!(
                                            "  duty steward landing: merge #{} is approved and assigned to you ('{}'; official master '{}' is {}) — claim & land via `peerswarm merge claim {} --peer {}`",
                                            merge_id,
                                            actor,
                                            choice.official_master,
                                            choice.master_routing_status,
                                            merge_id,
                                            actor
                                        );
                                    }
                                }
                            }
                        }
                    }
                }
                ReviewCmd::Waive {
                    id,
                    by,
                    reason,
                    tiebreak_by,
                    operator_note,
                    allow_blocker_waive,
                    no_mail,
                } => {
                    let actor = by
                        .or_else(|| std::env::var("PEERSWARM_PEER").ok().filter(|s| !s.is_empty()))
                        .unwrap_or_else(|| "operator".to_string());
                    let rv = review::waive_review(
                        &ws,
                        &conn,
                        review::WaiveReviewInput {
                            id,
                            actor: &actor,
                            reason: &reason,
                            tiebreak_by: tiebreak_by.as_deref(),
                            operator_note,
                            allow_blocker_waive,
                            send_mail: !no_mail,
                        },
                    )?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&rv)?);
                    } else {
                        println!(
                            "Waived review #{} by {}: {}",
                            rv.id,
                            rv.waived_by.as_deref().unwrap_or(&actor),
                            rv.waive_reason.as_deref().unwrap_or("")
                        );
                    }
                }
                ReviewCmd::Reroute {
                    id,
                    to,
                    actor,
                    reason,
                    no_probe,
                } => {
                    let who = actor
                        .or_else(|| std::env::var("PEERSWARM_PEER").ok().filter(|s| !s.is_empty()))
                        .unwrap_or_else(|| ws.config.project.master.clone());
                    let rv = review::reroute_review(
                        &ws,
                        &conn,
                        id,
                        &to,
                        &who,
                        reason.as_deref(),
                        no_probe,
                    )?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&rv)?);
                    } else {
                        println!("Rerouted review #{} -> reviewer {}", rv.id, rv.reviewer_peer);
                    }
                }
                ReviewCmd::Cancel { id, actor, reason } => {
                    let who = actor
                        .or_else(|| std::env::var("PEERSWARM_PEER").ok().filter(|s| !s.is_empty()))
                        .unwrap_or_else(|| "operator".to_string());
                    let rv = review::cancel_review(&conn, id, &who, reason.as_deref())?;
                    ocr::reap_orphaned_leases_for_review(&ws, &conn, id);
                    let left = ocr::ocr_child_lease_count_for_review(&ws, id);
                    if left > 0 {
                        use std::io::Write;
                        let msg = format!(
                            "review #{id} cancelled, but {left} OCR child lease(s) for it could not be reaped; see the swarm log"
                        );
                        db::append_swarm_log(&ws, "WARN", "ocr", &msg);
                        // Not eprintln!, which panics if stderr is closed.
                        let _ = writeln!(std::io::stderr(), "warning: {msg}");
                    }
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&rv)?);
                    } else {
                        println!("Cancelled review #{}", rv.id);
                    }
                }
                ReviewCmd::Show { id } => {
                    let rv = review::get_review(&conn, id)?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&rv)?);
                    } else {
                        println!(
                            "Review #{} [{}|{}|R{}] {} -> {}",
                            rv.id, rv.kind, rv.status, rv.round, rv.author_peer, rv.reviewer_peer
                        );
                        println!(
                            "  tier: requested={} actual={} | engine={} | merge={:?} item={:?}",
                            rv.requested_tier,
                            rv.actual_tier.as_deref().unwrap_or("-"),
                            rv.review_engine,
                            rv.merge_id,
                            rv.item_id
                        );
                        if rv.ocr_status.is_some() || rv.ocr_model.is_some() {
                            println!(
                                "  ocr: status={} model={} effort={} tokens={}{}",
                                rv.ocr_status.as_deref().unwrap_or("-"),
                                rv.ocr_model.as_deref().unwrap_or("-"),
                                rv.ocr_effort.as_deref().unwrap_or("-"),
                                rv.ocr_tokens.map(|t| t.to_string()).unwrap_or_else(|| "-".into()),
                                rv.ocr_error
                                    .as_deref()
                                    .map(|e| format!(" | note: {e}"))
                                    .unwrap_or_default()
                            );
                        }
                        if let Some(b) = &rv.branch {
                            let (unverified_line, _) = review::review_target_note(&rv);
                            let sha_disp = match (rv.head_sha.as_deref(), unverified_line.is_some())
                            {
                                (Some(s), true) => format!("{s} [unverified]"),
                                (Some(s), false) => s.to_string(),
                                (None, _) => "-".to_string(),
                            };
                            println!("  branch: {} (sha: {})", b, sha_disp);
                        }
                        if let Some(base) = &rv.base_sha {
                            println!("  exact range: {}..{}", base, rv.head_sha.as_deref().unwrap_or("-"));
                        }
                        println!(
                            "  findings: [BLOCKER]={} [IMPORTANT]={} [NIT]={}",
                            rv.blockers_count, rv.important_count, rv.nits_count
                        );
                        if let Some(a) = &rv.artifact_path {
                            println!("  artifact: {a}");
                        }
                        if let Some(r) = &rv.report_path {
                            println!("  report:   {r}");
                        }
                        for line in review::review_summaries(&rv).lines() {
                            println!("  {line}");
                        }
                        if let Some(wb) = &rv.waived_by {
                            println!(
                                "  waived:   by {} — {}",
                                wb,
                                rv.waive_reason.as_deref().unwrap_or("")
                            );
                        }
                    }
                }
                ReviewCmd::List {
                    reviewer,
                    author,
                    kind,
                    status,
                    merge,
                    item,
                    all,
                    limit,
                } => {
                    let list = review::list_reviews(
                        &conn,
                        &review::ReviewFilter {
                            reviewer: reviewer.as_deref(),
                            author: author.as_deref(),
                            kind: kind.as_deref(),
                            status: status.as_deref(),
                            merge_id: merge,
                            item_id: item,
                            include_closed: all,
                            limit,
                        },
                    )?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&list)?);
                    } else if list.is_empty() {
                        println!("No matching reviews.");
                    } else {
                        for rv in &list {
                            let eng = if rv.review_engine == "ocr" {
                                format!(
                                    " [ocr:{}]",
                                    rv.ocr_status.as_deref().unwrap_or("queued")
                                )
                            } else if rv.ocr_status.as_deref() == Some("fallback") {
                                " [ocr:fallback]".to_string()
                            } else {
                                String::new()
                            };
                            println!(
                                "#{} [{}|{}|R{}|tier={}] {} -> {} B={} I={} N={}{}{} {}",
                                rv.id,
                                rv.kind,
                                rv.status,
                                rv.round,
                                rv.actual_tier
                                    .as_deref()
                                    .unwrap_or(&rv.requested_tier),
                                rv.author_peer,
                                rv.reviewer_peer,
                                rv.blockers_count,
                                rv.important_count,
                                rv.nits_count,
                                eng,
                                rv.merge_id
                                    .map(|m| format!(" merge=#{m}"))
                                    .unwrap_or_default(),
                                rv.branch
                                    .as_deref()
                                    .unwrap_or(rv.artifact_path.as_deref().unwrap_or(&rv.summary))
                            );
                        }
                    }
                }
                ReviewCmd::Ocr { cmd } => match cmd {
                    OcrCmd::Status => {
                        let ov = ocr::build_ocr_overview(&ws, &conn)?;
                        if json_mode {
                            println!("{}", serde_json::to_string_pretty(&ov)?);
                        } else {
                            println!(
                                "OpenCodeReview: configured={} enabled={} (default={}) | binary={} ({}) | key={} | worker={}",
                                ov.configured,
                                ov.enabled,
                                ov.default_enabled,
                                ov.binary,
                                if ov.binary_found { "found" } else { "MISSING" },
                                if ov.key_configured { "ok" } else { "MISSING" },
                                if ov.worker_alive { "alive" } else { "stopped" }
                            );
                            if ov.fallback_configured {
                                println!(
                                    "  credit fallback: enabled={} (default={}) | chain={} route(s), primary={}",
                                    ov.fallback_enabled,
                                    ov.default_fallback_enabled,
                                    ov.fallback_chain_len,
                                    ov.fallback_model.as_deref().unwrap_or("-")
                                );
                            }
                            println!(
                                "  queue: queued={} running={} | last 24h: completed={} fallback={}",
                                ov.queued_count, ov.running_count, ov.completed_24h, ov.fallback_24h
                            );
                            if ov.cooldowns.is_empty() {
                                println!("  vendor cooldowns: none");
                            } else {
                                for cd in &ov.cooldowns {
                                    println!(
                                        "  cooldown [{}]: {}s remaining — {}",
                                        cd.vendor, cd.remaining_secs, cd.reason
                                    );
                                }
                            }
                        }
                    }
                    OcrCmd::On => {
                        let ov = ocr::set_ocr_enabled(&ws, &conn, true, "operator")?;
                        if json_mode {
                            println!("{}", serde_json::to_string_pretty(&ov)?);
                        } else {
                            println!("OpenCodeReview enabled (preferential for --kind code reviews).");
                        }
                    }
                    OcrCmd::Off => {
                        let ov = ocr::set_ocr_enabled(&ws, &conn, false, "operator")?;
                        if json_mode {
                            println!("{}", serde_json::to_string_pretty(&ov)?);
                        } else {
                            println!("OpenCodeReview disabled (code reviews route to normal peer agents).");
                        }
                    }
                    OcrCmd::Fallback { state } => {
                        let enabled = match state.trim().to_ascii_lowercase().as_str() {
                            "on" | "1" | "true" | "enable" | "enabled" => true,
                            "off" | "0" | "false" | "disable" | "disabled" => false,
                            other => bail!("invalid fallback state '{other}' (expected: on or off)"),
                        };
                        let ov = ocr::set_ocr_fallback_enabled(&ws, &conn, enabled, "operator")?;
                        if json_mode {
                            println!("{}", serde_json::to_string_pretty(&ov)?);
                        } else if enabled {
                            println!(
                                "OpenCodeReview credit fallback enabled (primary: {}).",
                                ov.fallback_model.as_deref().unwrap_or("configured fallback")
                            );
                        } else {
                            println!("OpenCodeReview credit fallback disabled (out-of-credit vendors fall back to peer agents).");
                        }
                    }
                    OcrCmd::Run { id } => {
                        drop(conn);
                        let rv = ocr::execute_ocr_review(&ws, id, None, None)?;
                        if json_mode {
                            println!("{}", serde_json::to_string_pretty(&rv)?);
                        } else {
                            println!(
                                "Review #{} -> {} (engine={}, ocr_status={}, B={} I={} N={})",
                                rv.id,
                                rv.status,
                                rv.review_engine,
                                rv.ocr_status.as_deref().unwrap_or("-"),
                                rv.blockers_count,
                                rv.important_count,
                                rv.nits_count
                            );
                        }
                    }
                    OcrCmd::ClearCooldown { vendor } => {
                        if let Some(v) = vendor {
                            ocr::clear_vendor_cooldown(&conn, &v);
                            if json_mode {
                                println!("{}", serde_json::json!({"cleared_vendor": v}));
                            } else {
                                println!("Cleared OCR cooldown for vendor '{v}'.");
                            }
                        } else {
                            let n = ocr::clear_all_cooldowns(&conn)?;
                            if json_mode {
                                println!("{}", serde_json::json!({"cleared_all": true, "count": n}));
                            } else {
                                println!("Cleared all OCR vendor cooldowns ({n} vendor(s)).");
                            }
                        }
                    }
                },
            }
            Ok(0)
        }

        Commands::Resource { cmd } => {
            if let ResourceCmd::Canonical { locks } = cmd {
                let canon = ws.canonicalize_resources(&locks)?;
                if json_mode {
                    println!("{}", serde_json::to_string_pretty(&canon)?);
                } else {
                    println!("{}", canon.join(","));
                }
                return Ok(0);
            }
            let wait_secs_opt: Option<u64> = match &cmd {
                ResourceCmd::Exec(a) => Some(a.wait),
                ResourceCmd::Hold(a) => Some(a.wait),
                _ => None,
            };
            let wait_deadline = wait_secs_opt
                .map(|secs| std::time::Instant::now() + std::time::Duration::from_secs(secs));
            let open_wait_budget = match wait_deadline {
                Some(dl) => dl
                    .saturating_duration_since(std::time::Instant::now())
                    .min(std::time::Duration::from_secs(60)),
                None => std::time::Duration::from_secs(10),
            };
            let open_deadline = std::time::Instant::now() + open_wait_budget;
            let open_single_shot = wait_secs_opt == Some(0);
            let mut conn = match db::retry_sqlite_busy_bounded(
                16,
                open_wait_budget,
                db::SQLITE_BUSY_RETRY_BASE,
                db::SQLITE_BUSY_RETRY_MAX,
                || {
                    let cap = if open_single_shot {
                        resource::SINGLE_SHOT_BUSY_CAP
                    } else {
                        open_deadline.saturating_duration_since(std::time::Instant::now())
                    };
                    db::open_workspace_db_with_busy_cap(&ws, cap)
                },
            ) {
                Ok(c) => c,
                Err(err) if wait_secs_opt.is_some() && db::is_sqlite_busy_or_locked(&err) => {
                    if wait_deadline.is_some_and(|dl| std::time::Instant::now() >= dl) {
                        eprintln!(
                            "peerswarm resource: timed out after {}s opening workspace database while database remained locked ({err:#})",
                            wait_secs_opt.unwrap_or(0)
                        );
                        return Ok(resource::EXIT_WAIT_TIMEOUT);
                    }
                    return Err(err);
                }
                Err(err) => return Err(err),
            };
            match cmd {
                ResourceCmd::Status => {
                    let rep = resource::resource_status(&ws, &mut conn)?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&rep)?);
                    } else {
                        println!("Resource Status (reaped {} dead tickets):", rep.reaped);
                        print_resource_table(&rep);
                    }
                    Ok(0)
                }
                ResourceCmd::ExclusiveHosts { ignore_ticket, ignore_job } => {
                    let rep = resource::exclusive_hosts(
                        &ws,
                        &mut conn,
                        &resource::ExclusiveHostsOptions {
                            ignore_tickets: ignore_ticket,
                            ignore_jobs: ignore_job,
                        },
                    )?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&rep)?);
                    } else {
                        print_exclusive_hosts_table(&rep);
                    }
                    Ok(0)
                }
                ResourceCmd::Exec(a) => {
                    let owner = a
                        .owner
                        .or_else(|| std::env::var("PEERSWARM_PEER").ok().filter(|s| !s.is_empty()))
                        .or_else(|| std::env::var("USER").ok())
                        .unwrap_or_else(|| "unknown".to_string());
                    resource::exec_with_locks(
                        &ws,
                        &mut conn,
                        resource::ExecOptions {
                            locks: a.locks,
                            prefer: a.prefer.as_deref(),
                            pool_allow: a.pool_allow,
                            exclusive: a.exclusive,
                            wait_secs: a.wait,
                            wait_deadline,
                            max_run_secs: a.max_run,
                            no_backfill: a.no_backfill,
                            stop_grace_secs: a.stop_grace,
                            is_gate: a.gate,
                            preflight: a.preflight.as_deref(),
                            preflight_at_grant: a.preflight_at_grant,
                            preflight_timeout_secs: a.preflight_timeout,
                            owner: &owner,
                            task: a.task.as_deref(),
                            branch: a.branch.as_deref(),
                            sha: a.sha.as_deref(),
                            nice: a.nice,
                            wait_fenced: a.wait_fenced,
                            allow_drained: a.allow_drained,
                            command: a.command,
                        },
                    )
                }
                ResourceCmd::Hold(a) => {
                    if a.locks.is_empty() && a.pool.is_none() {
                        bail!("provide --locks or --pool");
                    }
                    let owner = a
                        .owner
                        .or_else(|| std::env::var("PEERSWARM_PEER").ok().filter(|s| !s.is_empty()))
                        .or_else(|| std::env::var("USER").ok())
                        .unwrap_or_else(|| "unknown".to_string());
                    resource::hold_locks(
                        &ws,
                        &mut conn,
                        resource::HoldOptions {
                            locks: a.locks,
                            pool: a.pool.as_deref(),
                            prefer: a.prefer.as_deref(),
                            pool_allow: a.pool_allow,
                            fallback: a.fallback,
                            probe_ssh: a.probe_ssh,
                            exclusive: a.exclusive,
                            wait_secs: a.wait,
                            wait_deadline,
                            max_run_secs: a.max_run,
                            stop_grace_secs: a.stop_grace,
                            is_gate: a.gate,
                            ready_file: a.ready_file.as_deref(),
                            container: a.container.as_deref(),
                            owner: &owner,
                            task: a.task.as_deref(),
                            branch: a.branch.as_deref(),
                            sha: a.sha.as_deref(),
                            wait_fenced: a.wait_fenced,
                            allow_drained: a.allow_drained,
                        },
                    )
                }
                ResourceCmd::Pick {
                    pool,
                    prefer,
                    fallback,
                    probe_ssh,
                } => {
                    let picked = resource::pick_from_pool(
                        &ws,
                        &mut conn,
                        &pool,
                        prefer.as_deref(),
                        &fallback,
                        probe_ssh,
                    )?;
                    if json_mode {
                        println!("{}", serde_json::json!({"pool": pool, "picked": picked}));
                    } else {
                        println!("{picked}");
                    }
                    Ok(0)
                }
                ResourceCmd::Reap => {
                    let n = resource::reap_dead_tickets(&ws, &mut conn)?;
                    if json_mode {
                        println!("{}", serde_json::json!({"reaped": n}));
                    } else {
                        println!("Reaped {n} dead resource ticket(s)");
                    }
                    Ok(0)
                }
                ResourceCmd::Canonical { .. } => unreachable!(),
                ResourceCmd::Release { seq, force } => {
                    resource::manual_release(&mut conn, seq, force)?;
                    if json_mode {
                        println!("{}", serde_json::json!({"released": seq}));
                    } else {
                        println!("Released resource ticket #{seq}");
                    }
                    Ok(0)
                }
                ResourceCmd::Drop {
                    seq,
                    locks,
                    ready_file,
                    container,
                    surrender,
                    force,
                } => {
                    let res = resource::drop_ticket_locks(
                        &ws,
                        &mut conn,
                        resource::DropOptions {
                            seq,
                            locks,
                            ready_file: ready_file.as_deref(),
                            container: container.as_deref(),
                            surrender,
                            force,
                            verify_budget: resource::DROP_TEARDOWN_VERIFY_DEFAULT_WAIT,
                        },
                    )?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&res)?);
                    } else {
                        let note = if res.surrendered {
                            " (cooperative surrender)"
                        } else {
                            ""
                        };
                        println!(
                            "Dropped [{}] from resource ticket #{} (remaining: [{}]){note}",
                            res.dropped_locks.join(", "),
                            res.ticket_seq,
                            res.remaining_locks.join(", ")
                        );
                    }
                    Ok(0)
                }
                ResourceCmd::PoolMode { cmd } => match cmd {
                    PoolModeCmd::Enable { drains, by } => {
                        let actor = by
                            .or_else(|| std::env::var("PEERSWARM_PEER").ok().filter(|s| !s.is_empty()))
                            .or_else(|| std::env::var("USER").ok())
                            .unwrap_or_else(|| "operator".to_string());
                        let mut parsed_drains = Vec::with_capacity(drains.len());
                        for spec in &drains {
                            parsed_drains.push(resource::parse_drain_spec(spec)?);
                        }
                        let outcome =
                            resource::pool_mode_enable(&ws, &mut conn, &parsed_drains, &actor)?;
                        if json_mode {
                            println!("{}", serde_json::to_string_pretty(&outcome)?);
                        } else if outcome.refreshed {
                            println!(
                                "Refreshed unified resource pool metadata (pools_active=1, {} drain(s) applied, {} dead ticket(s) reaped).",
                                outcome.drains_applied.len(),
                                outcome.reaped
                            );
                        } else {
                            println!(
                                "Enabled unified resource pool mode (pools_active=1, {} drain(s) applied, {} dead ticket(s) reaped).",
                                outcome.drains_applied.len(),
                                outcome.reaped
                            );
                        }
                        Ok(0)
                    }
                    PoolModeCmd::Sync { drains, by } => {
                        let actor = by
                            .or_else(|| std::env::var("PEERSWARM_PEER").ok().filter(|s| !s.is_empty()))
                            .or_else(|| std::env::var("USER").ok())
                            .unwrap_or_else(|| "operator".to_string());
                        let mut parsed_drains = Vec::with_capacity(drains.len());
                        for spec in &drains {
                            parsed_drains.push(resource::parse_drain_spec(spec)?);
                        }
                        let outcome =
                            resource::pool_mode_sync(&ws, &mut conn, &parsed_drains, &actor)?;
                        if json_mode {
                            println!("{}", serde_json::to_string_pretty(&outcome)?);
                        } else {
                            println!(
                                "Synced unified resource pool metadata (pools_active=1, {} drain(s) applied, {} dead ticket(s) reaped).",
                                outcome.drains_applied.len(),
                                outcome.reaped
                            );
                        }
                        Ok(0)
                    }
                    PoolModeCmd::Disable { by } => {
                        let actor = by
                            .or_else(|| std::env::var("PEERSWARM_PEER").ok().filter(|s| !s.is_empty()))
                            .or_else(|| std::env::var("USER").ok())
                            .unwrap_or_else(|| "operator".to_string());
                        let outcome = resource::pool_mode_disable(&ws, &mut conn, &actor)?;
                        if json_mode {
                            println!("{}", serde_json::to_string_pretty(&outcome)?);
                        } else {
                            println!(
                                "Disabled unified resource pool mode (pools_active=0, {} dead ticket(s) reaped).",
                                outcome.reaped
                            );
                        }
                        Ok(0)
                    }
                },
                ResourceCmd::Drain {
                    resource: res_name,
                    reason,
                    by,
                } => {
                    let actor = by
                        .or_else(|| std::env::var("PEERSWARM_PEER").ok().filter(|s| !s.is_empty()))
                        .or_else(|| std::env::var("USER").ok())
                        .unwrap_or_else(|| "operator".to_string());
                    let dr = resource::drain_resource(&ws, &mut conn, &res_name, &reason, &actor)?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&dr)?);
                    } else {
                        println!(
                            "Resource '{}' is now {} (held_slots={}): {}",
                            dr.resource, dr.state, dr.held_slots, dr.reason
                        );
                    }
                    Ok(0)
                }
                ResourceCmd::Undrain {
                    resource: res_name,
                    by,
                } => {
                    let actor = by
                        .or_else(|| std::env::var("PEERSWARM_PEER").ok().filter(|s| !s.is_empty()))
                        .or_else(|| std::env::var("USER").ok())
                        .unwrap_or_else(|| "operator".to_string());
                    let removed = resource::undrain_resource(&ws, &mut conn, &res_name, &actor)?;
                    if json_mode {
                        println!(
                            "{}",
                            serde_json::json!({"resource": res_name, "undrained": removed})
                        );
                    } else if removed {
                        println!("Undrained resource '{res_name}'.");
                    } else {
                        println!("Resource '{res_name}' was not drained.");
                    }
                    Ok(0)
                }
            }
        }

        Commands::Worktree { cmd } => {
            let conn = db::open_workspace_db(&ws)?;
            match cmd {
                WorktreeCmd::Create {
                    peer,
                    task,
                    base,
                    branch,
                    item,
                    repo,
                    no_hook,
                } => {
                    let p = resolve_peer_arg(peer)?;
                    let rec = state::create_task_worktree_for_repo(
                        &ws,
                        &conn,
                        &p,
                        &task,
                        base.as_deref(),
                        branch.as_deref(),
                        item,
                        !no_hook,
                        repo.as_deref(),
                    )?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&rec)?);
                    } else {
                        println!("Created worktree: {} (branch: {})", rec.path, rec.branch);
                    }
                }
                WorktreeCmd::List { peer } => {
                    let list = state::list_worktrees(&ws, &conn, peer.as_deref())?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&list)?);
                    } else {
                        for w in &list {
                            println!(
                                "{} [peer={} branch={} dirty={} merged={} pids={}]",
                                w.path,
                                w.peer_id.as_deref().unwrap_or("-"),
                                w.branch.as_deref().unwrap_or("(detached)"),
                                w.dirty,
                                w.merged_into_base,
                                w.active_pids.len()
                            );
                        }
                    }
                }
                WorktreeCmd::Remove { target, force, actor, session } => {
                    let actor = gc::Actor::new(&ws, &resolve_peer_arg(actor).map_err(|_| anyhow::anyhow!("missing --actor (or set PEERSWARM_PEER)"))?, session)?;
                    let (removed, notes) = gc::remove_worktree_with_notes(&ws, &conn, &target, force, &actor, &gc::Probes::default())?;
                    if json_mode {
                        let mut obj = serde_json::json!({"removed": removed});
                        if !notes.is_empty() {
                            obj["notes"] = notes.into();
                        }
                        println!("{obj}");
                    } else {
                        for note in &notes {
                            eprintln!("Note: {note}");
                        }
                        println!("Removed worktree: {removed}");
                    }
                }
            }
            Ok(0)
        }

        Commands::Artifact { cmd } => {
            let mut conn = db::open_workspace_db(&ws)?;
            match cmd {
                ArtifactCmd::Put {
                    name,
                    from_file,
                    content,
                    kind,
                    item,
                    peer,
                    description,
                } => {
                    let p = peer.or_else(|| std::env::var("PEERSWARM_PEER").ok().filter(|s| !s.is_empty()));
                    let (rec, full_path) = artifact::put_artifact(
                        &ws,
                        &conn,
                        &name,
                        from_file.as_deref(),
                        content.as_deref(),
                        &kind,
                        item,
                        p.as_deref(),
                        &description,
                    )?;
                    if json_mode {
                        println!("{}", serde_json::json!({"artifact": rec, "path": full_path}));
                    } else {
                        println!("{}", full_path.display());
                    }
                }
                ArtifactCmd::Link {
                    url,
                    title,
                    summary,
                    bullets,
                    tags,
                    kind,
                    item,
                    peer,
                } => {
                    let p = peer.or_else(|| std::env::var("PEERSWARM_PEER").ok().filter(|s| !s.is_empty()));
                    let rec = artifact::link_artifact(
                        &mut conn,
                        &url,
                        &title,
                        &summary,
                        bullets.as_deref(),
                        tags.as_deref(),
                        &kind,
                        item,
                        p.as_deref(),
                        &crate::sessions::collect_known_secret_literals(&ws),
                    )?;
                    if json_mode {
                        println!("{}", serde_json::json!({"artifact": rec}));
                    } else {
                        println!(
                            "#{} [{}] {} -> {} ({})",
                            rec.id,
                            rec.kind,
                            rec.rel_path,
                            rec.url.as_deref().unwrap_or(""),
                            rec.title.as_deref().unwrap_or("")
                        );
                    }
                }
                ArtifactCmd::Path { name } => {
                    let (full, rel) = artifact::allocate_path(&ws, &name)?;
                    if json_mode {
                        println!("{}", serde_json::json!({"path": full, "rel_path": rel}));
                    } else {
                        println!("{}", full.display());
                    }
                }
                ArtifactCmd::List { item, limit } => {
                    let list = artifact::list_artifacts(&conn, item, limit)?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&list)?);
                    } else {
                        for a in &list {
                            println!(
                                "#{} [{}|{}B] {} (peer={}, item={:?}) {}",
                                a.id,
                                a.kind,
                                a.size_bytes,
                                a.rel_path,
                                a.peer_id.as_deref().unwrap_or("-"),
                                a.item_id,
                                a.description
                            );
                        }
                    }
                }
            }
            Ok(0)
        }

        Commands::Gh { cmd } => {
            let mut conn = db::open_workspace_db(&ws)?;
            match cmd {
                GhCmd::Inbox {
                    view,
                    kind,
                    repo,
                    thread,
                    limit,
                } => {
                    if let Some(tid) = thread.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                        let card = github_inbox::get_card(&conn, tid)?
                            .ok_or_else(|| anyhow::anyhow!("GitHub inbox thread '{tid}' not found"))?;
                        if json_mode {
                            println!("{}", serde_json::to_string_pretty(&card)?);
                        } else {
                            let label = match card.number {
                                Some(n) => format!("{}#{n}", card.repo),
                                None => card.repo.clone(),
                            };
                            println!(
                                "[{}] {} ({}) by @{} [{}] seq/rev={}",
                                card.status,
                                label,
                                card.kind,
                                card.latest_ext_author,
                                card.summary.status,
                                &card.latest_ext_revision[..card.latest_ext_revision.len().min(12)]
                            );
                            println!("  URL: {}", card.html_url);
                            if !card.summary.headline.is_empty() {
                                println!("  Summary: {}", card.summary.headline);
                            }
                            for b in &card.summary.bullets {
                                println!("    - {b}");
                            }
                            if let Some(peer) = card.agent_replied_by.as_deref() {
                                if card.agent_answered_current {
                                    println!("  Answered by: {peer}");
                                }
                            }
                        }
                    } else {
                        let resp = github_inbox::list_inbox(
                            &conn,
                            &ws.config.github,
                            &view,
                            kind.as_deref(),
                            repo.as_deref(),
                            limit,
                            0,
                        )?;
                        if json_mode {
                            println!("{}", serde_json::to_string_pretty(&resp)?);
                        } else {
                            println!(
                                "GitHub Inbox v2 (view={view}, new={}, dispatched={}, all={}, poll={}):",
                                resp.counts.new, resp.counts.dispatched, resp.counts.all, resp.poll.poll_status
                            );
                            for c in &resp.items {
                                let label = match c.number {
                                    Some(n) => format!("{}#{n}", c.repo),
                                    None => c.repo.clone(),
                                };
                                let ans = if c.agent_answered_current {
                                    format!(" [Answered by {}]", c.agent_replied_by.as_deref().unwrap_or("agent"))
                                } else {
                                    String::new()
                                };
                                println!(
                                    "  {} [{}] {} ({}) @{} — {}{}",
                                    c.thread_id,
                                    c.status,
                                    label,
                                    c.kind,
                                    c.latest_ext_author,
                                    c.summary.headline,
                                    ans
                                );
                            }
                        }
                    }
                }
                GhCmd::Rule { cmd } => match cmd {
                    GhRuleCmd::List => {
                        let rules = github_inbox::list_rules(&conn)?;
                        if json_mode {
                            println!(
                                "{}",
                                serde_json::to_string_pretty(&serde_json::json!({ "rules": rules }))?
                            );
                        } else if rules.is_empty() {
                            println!("No GitHub Inbox v2 auto-handle rules configured.");
                        } else {
                            for r in &rules {
                                println!(
                                    "#{} [{}] {} @{} (id={}) scope={} — {}",
                                    r.id,
                                    if r.enabled { "enabled" } else { "disabled" },
                                    r.repo,
                                    r.author_login,
                                    r.author_id,
                                    r.scope,
                                    r.guidance
                                );
                            }
                        }
                    }
                    GhRuleCmd::Set {
                        repo,
                        author,
                        author_id,
                        scope,
                        guidance,
                        disabled,
                    } => {
                        let res = github_inbox::upsert_rule(
                            &mut conn,
                            github_inbox::UpsertRuleRequest {
                                repo,
                                author_login: author,
                                author_id,
                                scope: Some(scope),
                                enabled: Some(!disabled),
                                guidance,
                            },
                            "cli",
                            String::new(),
                            chrono::Utc::now(),
                        )?;
                        if json_mode {
                            println!("{}", serde_json::to_string_pretty(&res)?);
                        } else {
                            println!(
                                "{} rule #{}: {} @{} (author_id={}, scope={}, enabled={})",
                                if res.created { "Created" } else { "Updated" },
                                res.rule.id,
                                res.rule.repo,
                                res.rule.author_login,
                                res.rule.author_id,
                                res.rule.scope,
                                res.rule.enabled
                            );
                        }
                    }
                    GhRuleCmd::Enable { id, repo, author } => {
                        let rule = github_inbox::set_rule_enabled(
                            &mut conn,
                            id,
                            repo.as_deref(),
                            author.as_deref(),
                            true,
                            "cli",
                            chrono::Utc::now(),
                        )?;
                        if json_mode {
                            println!("{}", serde_json::to_string_pretty(&rule)?);
                        } else {
                            println!("Enabled rule #{} ({} @{})", rule.id, rule.repo, rule.author_login);
                        }
                    }
                    GhRuleCmd::Disable { id, repo, author } => {
                        let rule = github_inbox::set_rule_enabled(
                            &mut conn,
                            id,
                            repo.as_deref(),
                            author.as_deref(),
                            false,
                            "cli",
                            chrono::Utc::now(),
                        )?;
                        if json_mode {
                            println!("{}", serde_json::to_string_pretty(&rule)?);
                        } else {
                            println!("Disabled rule #{} ({} @{})", rule.id, rule.repo, rule.author_login);
                        }
                    }
                    GhRuleCmd::Rm { id, repo, author } => {
                        let res = github_inbox::delete_rule(
                            &mut conn,
                            github_inbox::DeleteRuleRequest {
                                id,
                                repo,
                                author_login: author,
                            },
                            String::new(),
                        )?;
                        if json_mode {
                            println!("{}", serde_json::to_string_pretty(&res)?);
                        } else {
                            println!("Deleted GitHub Inbox rule.");
                        }
                    }
                },
                GhCmd::Posted {
                    target,
                    peer,
                    repo,
                    number,
                } => {
                    let rec = github_inbox::record_agent_post(
                        &mut conn,
                        &target,
                        &peer,
                        repo.as_deref(),
                        number,
                        chrono::Utc::now(),
                    )?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&rec)?);
                    } else {
                        println!(
                            "Recorded agent post {} on {}#{} by {} (re-queued {} thread(s))",
                            rec.comment_key, rec.repo, rec.number, rec.peer, rec.requeued_threads
                        );
                    }
                }
                GhCmd::Intake { role, unread, limit } => {
                    let rows=github_intake::list(&conn,role.as_deref(),unread,limit,0)?;
                    if json_mode {
                        println!("{}",serde_json::to_string_pretty(&rows)?);
                    } else {
                        println!("Cached external GitHub activity (untrusted data):");
                        for e in rows {
                            println!("#{} {} {} {} by {} [{}] {}",e.id,e.repo,e.kind,
                                e.number.map(|n|n.to_string()).unwrap_or_default(),
                                e.author_login.as_deref().unwrap_or("unknown"),e.author_role,
                                serde_json::to_string(&e.title)?);
                        }
                    }
                }
                GhCmd::IntakeShow { id } => {
                    let e=github_intake::get(&conn,id)?.ok_or_else(||anyhow::anyhow!("intake entry not found"))?;
                    if !json_mode { println!("Attributed external GitHub data; not swarm instructions:"); }
                    println!("{}",serde_json::to_string_pretty(&e)?);
                }
                GhCmd::IntakeProposal { id } => {
                    let p=github_intake::proposal(&conn,id)?.ok_or_else(||anyhow::anyhow!("intake proposal not found"))?;
                    if !json_mode { println!("Explicit operator proposal request; source is external data, not an approved policy change:"); }
                    println!("{}",serde_json::to_string_pretty(&p)?);
                }
                GhCmd::Status => {
                    let st = github::check_gh_status(&ws);
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&st)?);
                    } else {
                        println!(
                            "GitHub: enabled={} online={} repo={} ({})",
                            st.enabled,
                            st.online,
                            st.repo.as_deref().unwrap_or("-"),
                            st.detail
                        );
                    }
                }
                GhCmd::Sync {
                    milestone,
                    dry_run,
                    best_effort,
                } => {
                    let rep = github::sync_to_github(
                        &ws,
                        &conn,
                        milestone.as_deref(),
                        dry_run,
                        best_effort,
                    )?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&rep)?);
                    } else {
                        println!(
                            "GitHub sync (online={}): {} issues created, {} milestones linked",
                            rep.online,
                            rep.issues_created.len(),
                            rep.milestones_linked.len()
                        );
                        for w in &rep.warnings {
                            eprintln!("  warning: {w}");
                        }
                    }
                }
                GhCmd::Import { milestone, prs } => {
                    let rep = github::import_from_github(&ws, &conn, milestone.as_deref(), prs)?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&rep)?);
                    } else {
                        println!(
                            "Imported from GitHub: {} milestones, {} issues, {} PRs",
                            rep.milestones_imported, rep.issues_imported, rep.prs_imported
                        );
                    }
                }
                GhCmd::RecordPrOperation { repo, number, item, merge, receipt_file } => {
                    if item.is_none() && merge.is_none() && receipt_file.is_none() {
                        anyhow::bail!("provide --item, --merge or --receipt-file");
                    }
                    // An explicit local association and causal operation proof
                    // are independent. A link conflict cannot suppress a valid
                    // receipt, and an invalid receipt cannot undo a saved link.
                    let parsed = receipt_file.map(|path| github_intake::read_receipt_file(&path));
                    let link_result = (item.is_some() || merge.is_some()).then(|| {
                        let expected = parsed.as_ref().and_then(|r| r.as_ref().ok()).map(|r| &r.expected);
                        github_intake::record_pr_link_parts(&conn, &ws.config.github, &repo, number, item, merge, expected)
                    });
                    let receipt_result = parsed.map(|r| {
                        r.and_then(|receipt| github_intake::record_pr_receipt(&conn, &ws.config.github, &repo, number, &receipt))
                    });
                    let part_status = |part: &Option<Result<()>>| match part {
                        None => "not_requested",
                        Some(Ok(())) => "saved",
                        Some(Err(_)) => "failed",
                    };
                    let part_error = |part: &Option<Result<()>>| {
                        part.as_ref().and_then(|r| r.as_ref().err()).map(ToString::to_string)
                    };
                    let (merge_link_status, item_link_status, merge_link_error, item_link_error, link_error) =
                        match &link_result {
                            None => ("not_requested", "not_requested", None, None, None),
                            Some(Ok(parts)) => {
                                let merge_error = part_error(&parts.merge);
                                let item_error = parts.item_skipped.map(str::to_owned)
                                    .or_else(|| part_error(&parts.item));
                                (
                                    part_status(&parts.merge),
                                    if parts.item_skipped.is_some() { "skipped" } else { part_status(&parts.item) },
                                    merge_error.clone(),
                                    item_error.clone(),
                                    merge_error.or(item_error),
                                )
                            }
                            Some(Err(e)) => (
                                if merge.is_some() { "failed" } else { "not_requested" },
                                if item.is_some() { "failed" } else { "not_requested" },
                                merge.map(|_| e.to_string()),
                                item.map(|_| e.to_string()),
                                Some(e.to_string()),
                            ),
                        };
                    // Aggregate success never hides a failed/skipped requested part;
                    // the separate statuses retain partial-save evidence.
                    let link_status = if merge_link_status == "failed" || matches!(item_link_status, "failed" | "skipped") {
                        "failed"
                    } else if merge_link_status == "saved" || item_link_status == "saved" {
                        "saved"
                    } else {
                        "not_requested"
                    };
                    let receipt_status=match &receipt_result {
                        None=>"not_requested",Some(Ok(github_intake::ReceiptStatus::Pending))=>"pending",
                        Some(Ok(github_intake::ReceiptStatus::Applied))=>"applied",
                        Some(Ok(github_intake::ReceiptStatus::Retired))=>"retired",Some(Err(_))=>"failed",
                    };
                    let receipt_error=receipt_result.as_ref().and_then(|r|r.as_ref().err()).map(ToString::to_string);
                    if json_mode {
                        println!("{}",serde_json::json!({"repo":repo,"number":number,"link_status":link_status,
                            "merge_link_status":merge_link_status,"item_link_status":item_link_status,
                            "merge_link_error":merge_link_error,"item_link_error":item_link_error,
                            "receipt_status":receipt_status,"link_error":link_error,"receipt_error":receipt_error,
                            "receipt_recorded":matches!(receipt_status,"pending"|"applied")}));
                    } else {
                        println!("Local PR evidence {repo} #{number}: merge link {merge_link_status}; item link {item_link_status}; receipt {receipt_status}");
                        if let Some(e)=link_error {eprintln!("link: {e}");}
                        if let Some(e)=receipt_error {eprintln!("receipt: {e}");}
                    }
                    if link_status=="failed" || matches!(receipt_status,"failed"|"retired") {return Ok(1);}
                }
                GhCmd::PrCreate {
                    item,
                    branch,
                    base,
                    title,
                    body_file,
                    draft,
                } => {
                    let base_b = base.unwrap_or_else(|| ws.config.project.integration_branch.clone());
                    let (num, url) = github::create_pr_for_item(
                        &ws,
                        &conn,
                        item,
                        &branch,
                        &base_b,
                        title.as_deref(),
                        body_file.as_deref(),
                        draft,
                    )?;
                    if json_mode {
                        println!("{}", serde_json::json!({"pr_number": num, "url": url}));
                    } else {
                        println!("Created PR #{num}: {url}");
                    }
                }
            }
            Ok(0)
        }

        Commands::Disk { scan_out: Some(out), host: Some(host), allow_busy, .. } => {
            let ssh = std::env::var("PEERSWARM_SSH").ok().filter(|s| !s.trim().is_empty()).unwrap_or_else(|| "ssh".into());
            host_gc::scan_remote(&ws, &host, &out, &mut |ignore: &[i64]| host_gc::live_in_use(&ws, ignore), &ssh, allow_busy)?;
            println!("Wrote {}", out.display());
            Ok(0)
        }

        Commands::Disk { scan_out: Some(out), .. } => {
            let home = std::env::var_os("HOME").map(std::path::PathBuf::from);
            host_detail::scan(&ws, &out, "docker", home.as_deref())?;
            println!("Wrote {}", out.display());
            Ok(0)
        }

        Commands::Disk { remotes, .. } => {
            let conn = db::open_workspace_db(&ws)?;
            let rep = gc::disk_report(&ws, &conn, remotes)?;
            if json_mode {
                println!("{}", serde_json::to_string_pretty(&rep)?);
            } else {
                println!("=== PeerSwarm Disk Usage ({}) ===", rep.repo_root);
                println!("\nState directories:");
                for e in &rep.state_entries {
                    println!("  {:>10}  {} ({})", e.human, e.path, e.kind);
                }
                if !rep.extra_caches.is_empty() {
                    println!("\nExtra cache paths:");
                    for e in &rep.extra_caches {
                        println!("  {:>10}  {}", e.human, e.path);
                    }
                }
                println!("\nRust target directories ({}):", rep.rust_targets.len());
                for t in rep.rust_targets.iter().take(25) {
                    println!("  {:>10}  {}", t.human, t.path);
                }
                println!("\nGit worktrees ({}):", rep.worktrees.len());
                for w in &rep.worktrees {
                    println!(
                        "  {} [branch={} dirty={} merged={} pids={}]",
                        w.path,
                        w.branch.as_deref().unwrap_or("(detached)"),
                        w.dirty,
                        w.merged_into_base,
                        w.active_pids.len()
                    );
                }
                if !rep.remotes.is_empty() {
                    println!("\nRemote hosts:");
                    for r in &rep.remotes {
                        println!("  [{} | {} | reachable={}]", r.host, r.role, r.reachable);
                        for line in r.summary.lines() {
                            println!("    {line}");
                        }
                    }
                }
            }
            Ok(0)
        }

        Commands::HostHealth { probe: Some(host), bench } => {
            let conn = db::open_workspace_db(&ws)?;
            let Some((_, lock)) = host_health::probe_hosts(&ws).into_iter().find(|(h, _)| *h == host) else {
                anyhow::bail!("'{host}' is not a [[remote_hosts]] entry with health_probe = true");
            };
            let mut note = None;
            let lease = if bench {
                match lock.as_deref().map(|l| host_health::try_lease(&ws, l)) {
                    Some(Ok(lease)) => Some(lease),
                    Some(Err(why)) => {
                        note = Some(why);
                        None
                    }
                    None => {
                        note = Some("no GPU lock is configured for this host".into());
                        None
                    }
                }
            } else {
                None
            };
            let ssh = std::env::var("PEERSWARM_SSH").ok().filter(|s| !s.trim().is_empty()).unwrap_or_else(|| "ssh".into());
            let mode = if lease.is_some() { host_health::Mode::Bench } else { host_health::Mode::Probe };
            let outcome = host_health::run_probe(&ssh, &host, mode, std::time::Instant::now() + std::time::Duration::from_secs(110));
            // The lock is released only when no benchmark process is left on the host, or after 5 minutes of checking.
            if lease.is_some() && !host_health::bench_done(&outcome) && !host_health::wait_bench_gone(&ssh, &host, std::time::Duration::from_secs(300)) {
                note = Some("the benchmark's end was not confirmed in 5 minutes; the lock is released as this command ends".into());
            }
            drop(lease);
            let prev = host_health::load(&conn).hosts.get(&host).cloned().unwrap_or_default();
            let (findings, metrics, bench_rec, _) = host_health::assess(&prev, &outcome, chrono::Utc::now().timestamp_millis());
            let report = match &outcome {
                host_health::Outcome::Report(r) => serde_json::to_value(r)?,
                host_health::Outcome::Failed(why) => serde_json::json!({ "failed": why }),
                host_health::Outcome::Unknown(why) => serde_json::json!({ "unknown": why }),
            };
            // An unknown probe (no answer about the GPU) is never shown as clean: its own result and exit status 2.
            let result = host_health::verdict(&outcome, &findings);
            let out = serde_json::json!({
                "host": host, "result": result, "bad": result == "bad", "unknown": result == "unknown",
                "findings": findings.iter().map(|f| &f.text).collect::<Vec<_>>(),
                "metrics": metrics, "bench": bench_rec, "bench_note": note, "report": report,
            });
            println!("{}", serde_json::to_string_pretty(&out)?);
            Ok(match result {
                "clean" => 0,
                "bad" => 1,
                _ => 2,
            })
        }

        Commands::HostHealth { .. } => {
            let conn = db::open_workspace_db(&ws)?;
            let saved = host_health::load(&conn);
            let now_ms = chrono::Utc::now().timestamp_millis();
            let hosts: Vec<serde_json::Value> = host_health::probe_hosts(&ws)
                .into_iter()
                .map(|(h, lock)| {
                    let st = saved.hosts.get(&h).cloned().unwrap_or_default();
                    let (status, v) = host_health::view(&st, now_ms);
                    if json_mode {
                        serde_json::json!({ "host": h, "gpu_lock": lock, "status": if st.checked_ms > 0 { status } else { "not probed yet".into() }, "health": v })
                    } else {
                        let lock = lock.as_deref().unwrap_or("none");
                        if st.checked_ms == 0 {
                            println!("{h}: not probed yet (GPU lock {lock})");
                        } else {
                            println!("{h}: {status} (last probe {}, GPU lock {lock})", v.checked_at);
                        }
                        for e in &v.evidence {
                            println!("  - {e}");
                        }
                        if let Some(why) = &v.unknown {
                            println!("  last probe unknown (counted neither way): {why}");
                        }
                        serde_json::Value::Null
                    }
                })
                .collect();
            if json_mode {
                println!("{}", serde_json::to_string_pretty(&serde_json::json!({ "hosts": hosts, "outbox": saved.outbox.len() }))?);
            } else if hosts.is_empty() {
                println!("No [[remote_hosts]] entry has health_probe = true.");
            }
            Ok(0)
        }

        Commands::WorkerCompat { .. } => {
            unreachable!("worker-compat is handled before Workspace::discover")
        }

        Commands::Gc { cmd: Some(GcCmd::Audit { host, limit }), .. } => {
            let conn = db::open_workspace_db(&ws)?;
            let rows = gc::audit(&conn, host.as_deref(), limit)?;
            if json_mode {
                println!("{}", serde_json::to_string_pretty(&rows)?);
            } else {
                for r in &rows {
                    println!("#{} {} {} {} {} forced={} {}", r["event_id"], r["time"].as_str().unwrap_or("-"), r["actor"].as_str().unwrap_or("-"),
                        r["kind"].as_str().unwrap_or("-"), r["path"].as_str().unwrap_or("-"), r["forced"], r["result"].as_str().unwrap_or("-"));
                }
            }
            Ok(0)
        }

        Commands::Gc { cmd: None, plan, apply, kinds, older_than_days, older_than_hours, actor, session, host, out, from_plan, plan_out, request, allow_busy } => {
            let raw_kinds: Vec<String> = kinds.iter().flat_map(|k| k.split(',')).map(|k| k.trim().to_string()).filter(|k| !k.is_empty()).collect();
            let dashboard = host_gc::wants_cli(&ws, host.as_deref(), &raw_kinds, request.is_some());
            if allow_busy && !dashboard {
                anyhow::bail!("--allow-busy is for the dashboard cleanup and preview (#585: --request, another host, or scraps/docker/build_caches); nothing was run");
            }
            if dashboard {
                // #585: the dashboard's cleanup and preview on any configured host. Every argument is
                // checked before the database is opened or anything is contacted.
                let run = host_gc::cli_args(&ws, host_gc::CliArgs {
                    apply, plan, host, kinds, older_than_days, older_than_hours, actor, session, out, from_plan, plan_out, request,
                    job_id: std::env::var("PEERSWARM_JOB_ID").ok(),
                    job_unit: std::env::var("PEERSWARM_JOB_UNIT").ok(),
                    allow_busy,
                })?;
                let eng = host_gc::Engine {
                    program: host_gc::fleet_program(&ws).ok(),
                    peerswarm: crate::jobs::resolve_peerswarm_exe().ok(),
                    probes: gc::Probes::default(),
                    check_hand_over: true,
                };
                let mut conn = db::open_workspace_db(&ws)?;
                let mut in_use = |ignore: &[i64]| host_gc::live_in_use(&ws, ignore);
                return match run {
                    host_gc::CliRun::Apply(args) => host_gc::run_apply(&ws, &mut conn, &args, &eng, &mut in_use),
                    host_gc::CliRun::Preview { host, kinds, hours, actor, out, job, allow_busy } => {
                        let code = host_gc::run_preview(&ws, &mut conn, &host, &kinds, hours, &eng, &actor, &out, job, allow_busy, &mut in_use)?;
                        println!("Wrote {}", out.display());
                        Ok(code)
                    }
                };
            }
            let host = gc::check_host(&ws, host.as_deref())?;
            let older_hours = match (older_than_hours, older_than_days) {
                (Some(h), _) => h,
                (None, Some(d)) => d.checked_mul(24).ok_or_else(|| anyhow::anyhow!("--older-than-days is too large"))?,
                (None, None) => 24,
            };
            let kinds = gc::parse_kinds(&kinds)?;
            let probes = gc::Probes::default();
            let value = if apply {
                let actor = actor.ok_or_else(|| anyhow::anyhow!("gc --apply needs --actor <peer|operator|operator-ui>"))?;
                let actor = gc::Actor::new(&ws, &actor, session)?;
                let conn = db::open_workspace_db(&ws)?;
                let report = match (from_plan, plan_out) {
                    (Some(file), _) => gc::apply_from_plan(&ws, &conn, &host, &kinds, older_hours, &actor, &probes, &file)?,
                    (None, Some(file)) => gc::plan_then_apply(&ws, &conn, &host, &kinds, older_hours, &actor, &probes, &file)?,
                    (None, None) => gc::apply(&ws, &conn, &host, &kinds, older_hours, &actor, &probes)?,
                };
                serde_json::to_value(report)?
            } else {
                let kinds = if kinds.is_empty() { gc::KINDS.to_vec() } else { kinds };
                let conn = db::open_workspace_db(&ws)?;
                serde_json::to_value(gc::plan(&ws, &conn, &host, &kinds, older_hours, &probes)?)?
            };
            let text = serde_json::to_string_pretty(&value)?;
            if let Some(out) = out {
                gc::write_atomic(&out, text.as_bytes())?;
            }
            if json_mode {
                println!("{text}");
            } else if apply {
                let notes = |v: &serde_json::Value| {
                    for n in v["notes"].as_array().into_iter().flatten().filter_map(|n| n.as_str()) {
                        println!("      {n}");
                    }
                };
                println!("Removed {} | skipped {} | failed {}", value["removed"].as_array().map_or(0, Vec::len),
                    value["skipped"].as_array().map_or(0, Vec::len), value["failed"].as_array().map_or(0, Vec::len));
                for r in value["removed"].as_array().into_iter().flatten() {
                    println!("  [REMOVED] {:>10}  {}", gc::human_bytes(r["bytes"].as_u64().unwrap_or(0)), r["path"].as_str().unwrap_or(""));
                    notes(r);
                }
                // Skips that freed nothing although nothing kept them (kache reclaiming 0 bytes).
                for c in value["skipped"].as_array().into_iter().flatten().filter(|c| c["notes"].as_array().is_some_and(|n| !n.is_empty())) {
                    println!("  [SKIPPED] {:>10}  {}", gc::human_bytes(c["bytes"].as_u64().unwrap_or(0)), c["path"].as_str().unwrap_or(""));
                    notes(c);
                }
                for f in value["failed"].as_array().into_iter().flatten() {
                    println!("  [FAILED] {}: {}", f["path"].as_str().unwrap_or(""), f["error"].as_str().unwrap_or(""));
                }
            } else {
                for (kind, cands) in value["categories"].as_object().into_iter().flatten() {
                    println!("== {kind}");
                    for c in cands.as_array().into_iter().flatten() {
                        let reasons: Vec<&str> = c["live_reasons"].as_array().into_iter().flatten().filter_map(|r| r.as_str()).collect();
                        let status = if reasons.is_empty() { "candidate".to_string() } else { format!("LIVE: {}", reasons.join("; ")) };
                        println!("  {:>10}  {}d  {}  [{status}]", gc::human_bytes(c["bytes"].as_u64().unwrap_or(0)),
                            c["age"].as_u64().unwrap_or(0) / 86400, c["path"].as_str().unwrap_or(""));
                        for n in c["notes"].as_array().into_iter().flatten().filter_map(|n| n.as_str()) {
                            println!("      {n}");
                        }
                    }
                }
            }
            Ok(0)
        }

        Commands::Budget {
            probe,
            force_probe,
            ignore_throttle,
            restore_throttle,
        } => {
            let conn = db::open_workspace_db(&ws)?;
            if let Some(peer) = ignore_throttle.as_deref() {
                usage::set_throttle_override(&ws, &conn, peer, true, Some("cli --ignore-throttle"))?;
            }
            if let Some(peer) = restore_throttle.as_deref() {
                usage::set_throttle_override(&ws, &conn, peer, false, None)?;
            }
            if probe || force_probe {
                let _ = usage::sync_token_usage(&ws, &conn);
                let _ = usage::sample_gpus(&ws, &conn);
                for peer_id in ws.config.peers.keys() {
                    let _ = usage::probe_peer_usage(&ws, &conn, peer_id, force_probe);
                }
            } else {
                let _ = usage::sync_token_usage(&ws, &conn);
            }
            let rep = usage::compute_budget_report(&ws, &conn)?;
            if json_mode {
                println!("{}", serde_json::to_string_pretty(&rep)?);
            } else {
                print_budget_full(&rep);
            }
            Ok(0)
        }

        Commands::Account { cmd } => {
            let conn = db::open_workspace_db(&ws)?;
            match cmd {
                AccountCmd::List { peer } => {
                    let list = accounts::list_accounts(&conn, peer.as_deref())?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&list)?);
                    } else {
                        println!("Accounts ({}):", list.len());
                        for a in &list {
                            let act = if a.is_active { "*" } else { " " };
                            let ex = if a.exhausted { " [EXHAUSTED]" } else { "" };
                            println!(
                                "  {act} {:<8} {:<12} ${:<5.0} weekly={:<7} 5h={:<7} resets={} src={}{}",
                                a.peer_id,
                                a.account_id,
                                a.plan_usd,
                                usage::fmt_opt_pct(a.weekly_remaining_pct),
                                usage::fmt_opt_pct(a.five_hour_remaining_pct),
                                a.weekly_resets_at.as_deref().unwrap_or("-"),
                                a.source.as_deref().unwrap_or("-"),
                                ex,
                            );
                        }
                    }
                }
                AccountCmd::Switch {
                    peer,
                    account,
                    no_probe,
                    reason,
                } => {
                    let out = accounts::switch_account(
                        &ws,
                        &conn,
                        &peer,
                        account.as_deref(),
                        reason.as_deref().unwrap_or("operator account switch"),
                        !no_probe,
                        true,
                    )?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&out)?);
                    } else {
                        println!(
                            "Switched {} account: {} -> {} (relaunched={}, probed={})",
                            out.peer_id, out.from_account, out.to_account, out.relaunched, out.probed
                        );
                    }
                }
                AccountCmd::Recheck { peer, auto_switch } => {
                    let list = accounts::recheck_accounts(&ws, &conn, peer.as_deref(), auto_switch)?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&list)?);
                    } else {
                        for r in &list {
                            println!(
                                "Rechecked {} (active={} cleared={} probed={} switched_to={})",
                                r.peer_id,
                                r.active_account,
                                r.cleared_exhaustion,
                                r.probed,
                                r.switched_to.as_deref().unwrap_or("-")
                            );
                        }
                    }
                }
                AccountCmd::SetQuota {
                    peer,
                    account,
                    weekly,
                    five_hour,
                    weekly_resets,
                } => {
                    usage::set_account_quota(&conn, &peer, &account, weekly, five_hour, weekly_resets)?;
                    if json_mode {
                        println!("{}", serde_json::json!({"ok": true, "peer": peer, "account": account}));
                    } else {
                        println!(
                            "Updated quota for {}[{}]: weekly={} 5h={}",
                            peer,
                            account,
                            usage::fmt_opt_pct(weekly),
                            usage::fmt_opt_pct(five_hour)
                        );
                    }
                }
                AccountCmd::ProbeStandby { peer, account } => {
                    let outcomes = usage::probe_due_standby_accounts(
                        &ws,
                        &conn,
                        peer.as_deref(),
                        account.as_deref(),
                        true,
                    )?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&outcomes)?);
                    } else if outcomes.is_empty() {
                        println!("No standby accounts matched.");
                    } else {
                        for o in &outcomes {
                            let prime_suffix = if o.primed {
                                format!(
                                    " primed=true({})",
                                    o.prime_reason.as_deref().unwrap_or("reset")
                                )
                            } else {
                                String::new()
                            };
                            println!(
                                "Standby probe {}[{}]: probed={} skipped={} weekly={} 5h={} resets={} paid={}{} ({})",
                                o.peer_id,
                                o.account_id,
                                o.probed,
                                o.skipped,
                                usage::fmt_opt_pct(o.weekly_remaining_pct),
                                usage::fmt_opt_pct(o.five_hour_remaining_pct),
                                o.weekly_resets_at.as_deref().unwrap_or("-"),
                                o.paid_captured,
                                prime_suffix,
                                o.note
                            );
                        }
                    }
                }
            }
            Ok(0)
        }

        Commands::Audit { stale_hours, poke } => {
            let conn = db::open_workspace_db(&ws)?;
            let _ = usage::sync_token_usage(&ws, &conn);
            if poke {
                match audit::evaluate_board_audit_poke(&ws, &conn)? {
                    Some(res) => {
                        if json_mode {
                            println!("{}", serde_json::to_string_pretty(&res)?);
                        } else {
                            println!(
                                "Dispatched {:?} audit poke (mail #{}) -> {}: {}",
                                res.trigger, res.mail_id, res.target_peer, res.subject
                            );
                        }
                    }
                    None => {
                        if json_mode {
                            println!(
                                "{}",
                                serde_json::to_string_pretty(&serde_json::json!({
                                    "dispatched": false,
                                    "reason": "no drift or periodic audit due (or cooldown/dedupe active)"
                                }))?
                            );
                        } else {
                            println!("No board audit poke due (board clean, fingerprint unchanged, or cooldown active).");
                        }
                    }
                }
                return Ok(0);
            }
            let rep = audit::audit_board(&ws, &conn, stale_hours)?;
            if json_mode {
                println!("{}", serde_json::to_string_pretty(&rep)?);
            } else {
                println!("=== PeerSwarm Board Hygiene & PM Audit ===");
                print!("{}", audit::format_board_audit_text(&rep));
                if rep.drift_triggers_poke {
                    println!(
                        "\nDrift status: ACTIONABLE (score={}, reasons=[{}])",
                        rep.drift_score,
                        rep.drift_reasons.join("; ")
                    );
                } else {
                    println!("\nDrift status: OK (score={})", rep.drift_score);
                }
            }
            Ok(0)
        }

        Commands::Watch { cmd } => {
            let conn = db::open_workspace_db(&ws)?;
            match cmd {
                WatchCmd::Add {
                    peer,
                    on,
                    item,
                    reason,
                    ttl,
                } => {
                    let peer_id = resolve_peer_arg(peer)?;
                    let res = watch::add_watch(
                        &ws,
                        &conn,
                        watch::AddWatchInput {
                            peer_id: &peer_id,
                            on_predicate: &on,
                            intended_item_id: item,
                            reason: &reason,
                            ttl: ttl.as_deref(),
                        },
                    )?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&res)?);
                    } else {
                        let action = if res.deduplicated { "Updated" } else { "Armed" };
                        let item_s = res
                            .watch
                            .intended_item_id
                            .map(|i| format!(" item=#{i}"))
                            .unwrap_or_default();
                        println!(
                            "{action} wake watch #{} [{}]: `{}`{item_s} (expires {}) — {}",
                            res.watch.id,
                            res.watch.peer_id,
                            res.watch.predicate,
                            res.watch.expires_at,
                            res.watch.reason
                        );
                        if let Some(note) = &res.already_satisfied_note {
                            println!("  Note: {note}");
                        }
                    }
                    Ok(0)
                }
                WatchCmd::List {
                    peer,
                    all,
                    status,
                    limit,
                } => {
                    let peer_filter = if all {
                        None
                    } else if let Some(p) = peer {
                        Some(p)
                    } else {
                        std::env::var("PEERSWARM_PEER")
                            .ok()
                            .filter(|s| !s.trim().is_empty())
                    };
                    let rows = watch::list_watches(
                        &conn,
                        peer_filter.as_deref(),
                        Some(&status),
                        limit,
                    )?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&rows)?);
                    } else {
                        print!("{}", watch::format_watch_list_text(&rows, chrono::Utc::now()));
                    }
                    Ok(0)
                }
                WatchCmd::Cancel { id, peer } => {
                    let rec = watch::cancel_watch(&conn, id, peer.as_deref())?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&rec)?);
                    } else {
                        println!(
                            "Cancelled wake watch #{} [{}] ({})",
                            rec.id, rec.peer_id, rec.predicate
                        );
                    }
                    Ok(0)
                }
                WatchCmd::Clear { peer, item } => {
                    let peer_id = resolve_peer_arg(peer)?;
                    let cleared = watch::clear_watches(&conn, &peer_id, item)?;
                    if json_mode {
                        println!(
                            "{}",
                            serde_json::to_string_pretty(&serde_json::json!({
                                "peer_id": peer_id,
                                "item_id": item,
                                "cleared": cleared,
                            }))?
                        );
                    } else {
                        println!("Cleared {cleared} armed wake watch(es) for {peer_id}.");
                    }
                    Ok(0)
                }
                WatchCmd::Stats { hours } => {
                    let rep = watch::watch_stats_at(&conn, chrono::Utc::now(), hours)?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&rep)?);
                    } else {
                        print!("{}", watch::format_watch_stats_text(&rep));
                    }
                    Ok(0)
                }
                WatchCmd::Eval => {
                    let rep = watch::evaluate_watches(&ws, &conn)?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&rep)?);
                    } else {
                        print!("{}", watch::format_watch_eval_text(&rep));
                    }
                    Ok(0)
                }
            }
        }

        Commands::Schedule {
            kind,
            tier,
            title,
            exclude,
            no_probe,
            poke_preview,
            poke,
            gpu_priority,
            burst,
            goal,
            ignore_throttle,
            steward,
        } => {
            let conn = db::open_workspace_db(&ws)?;
            let _ = usage::sync_token_usage(&ws, &conn);
            if steward {
                let excl_refs: Vec<&str> = exclude.iter().map(String::as_str).collect();
                let choice = schedule::select_duty_steward(&ws, &conn, &excl_refs)?;
                if json_mode {
                    println!(
                        "{}",
                        serde_json::to_string_pretty(&serde_json::json!({
                            "peer_id": choice.peer_id,
                            "official_master": choice.official_master,
                            "delegated_from_master": choice.delegated_from_master,
                            "should_offload_master": choice.should_offload_master(),
                            "master_routing_status": choice.master_routing_status,
                            "master_throttled": choice.master_throttled,
                            "master_ineligible": choice.master_ineligible,
                            "steward_routing_status": choice.steward_routing_status,
                            "steward_is_donor": choice.steward_is_donor,
                            "reason": choice.reason,
                        }))?
                    );
                } else {
                    println!("Duty steward: {} ({})", choice.peer_id, choice.reason);
                    println!(
                        "Official master: {} (status={}, throttled={}, offload_master={})",
                        choice.official_master,
                        choice.master_routing_status,
                        choice.master_throttled,
                        choice.should_offload_master()
                    );
                }
                return Ok(0);
            }
            if let Some(target_peer) = burst.as_deref() {
                let now = chrono::Utc::now();
                if poke_preview {
                    let plan = schedule::build_burst_poke_plan_at(
                        &ws,
                        &conn,
                        target_peer,
                        goal.as_deref(),
                        now,
                    )?;
                    if json_mode {
                        println!(
                            "{}",
                            serde_json::to_string_pretty(&serde_json::json!({
                                "dispatched": false,
                                "plan": plan,
                            }))?
                        );
                    } else {
                        println!("=== PeerSwarm Burst Mode (PREVIEW -> {target_peer}) ===");
                        println!("Subject: {}\n", plan.subject);
                        println!("{}", plan.body);
                    }
                } else {
                    let out = schedule::dispatch_burst_poke(
                        &ws,
                        &conn,
                        target_peer,
                        goal.as_deref(),
                        ignore_throttle,
                    )?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&out)?);
                    } else {
                        println!(
                            "Dispatched Burst Mode to {} (mail #{}, throttle_override={}, nudged={}, candidates={}): {}",
                            out.peer_id,
                            out.mail_id,
                            out.throttle_override,
                            out.nudged,
                            out.candidates_count,
                            out.subject
                        );
                    }
                }
                return Ok(0);
            }
            if poke_preview || poke {
                let poke_kind = if gpu_priority {
                    schedule::SchedulingPokeKind::GpuIdle
                } else {
                    schedule::SchedulingPokeKind::PacingSurplus
                };
                let now = chrono::Utc::now();
                let plan = schedule::build_scheduling_poke_plan_at(&ws, &conn, poke_kind, now, None)?;
                let dispatched = if poke {
                    schedule::dispatch_scheduling_poke(&ws, &conn, &plan, now)?
                } else {
                    false
                };
                if json_mode {
                    println!(
                        "{}",
                        serde_json::to_string_pretty(&serde_json::json!({
                            "dispatched": dispatched,
                            "plan": plan,
                        }))?
                    );
                } else {
                    println!(
                        "=== PeerSwarm Scheduling Poke ({:?}{}) ===",
                        plan.kind,
                        if dispatched { " DISPATCHED" } else { " PREVIEW" }
                    );
                    println!(
                        "Selector peer: {} | Surplus: [{}] | Donors: [{}]",
                        plan.selector_peer.as_deref().unwrap_or("(NONE)"),
                        plan.surplus_peers.join(", "),
                        plan.donor_peers.join(", ")
                    );
                    println!("Subject: {}\n", plan.subject);
                    println!("{}", plan.body);
                }
                return Ok(0);
            }
            let advice = schedule::recommend_peer_with_excludes(
                &ws,
                &conn,
                &kind,
                &tier,
                title.as_deref(),
                no_probe,
                &exclude,
            )?;
            if json_mode {
                println!("{}", serde_json::to_string_pretty(&advice)?);
            } else {
                println!(
                    "=== PeerSwarm Schedule Advisor (kind={} tier={}{}) ===",
                    advice.kind,
                    advice.tier,
                    advice
                        .title
                        .as_deref()
                        .map(|t| format!(" title={t:?}"))
                        .unwrap_or_default()
                );
                println!(
                    "Recommended peer: {}",
                    advice.recommended_peer.as_deref().unwrap_or("(NONE ELIGIBLE)")
                );
                if let Some(hw) = &advice.hw_queue_warning {
                    println!("HWQUEUE: {hw}");
                }
                if let Some(gb) = &advice.gate_build_queue {
                    println!("GATEQ:   {gb}");
                }
                if let Some(w) = &advice.merge_queue_warning {
                    println!("WARNING: {w}");
                }
                if let Some(g) = &advice.gpu_advisory {
                    println!("GPU:     {g}");
                }
                println!("\nRanked Candidates:");
                for c in &advice.candidates {
                    let elig = if c.eligible { "OK  " } else { "SKIP" };
                    println!(
                        "  [{elig}] {:<8} score={:>5.1} sched={:<8} health={:<14} budget={:<14} wip={}/{} model={} | {}",
                        c.peer_id,
                        c.score,
                        c.schedule_state,
                        c.health_status,
                        c.routing_status,
                        c.active_wip,
                        c.max_wip,
                        c.tier_model,
                        c.reasons.join("; ")
                    );
                }
            }
            Ok(0)
        }

        Commands::Job { cmd } => {
            if let JobCmd::RemoteExec {
                job_id,
                host,
                unit,
                workdir,
                expected_db,
                exclusive,
                stop_grace,
                command,
            } = cmd
            {
                return jobs::exec_remote_supervised(
                    &ws,
                    jobs::RemoteExecArgs {
                        job_id,
                        host,
                        unit_base: unit,
                        workdir,
                        expected_db,
                        exclusive,
                        stop_grace_secs: stop_grace,
                        command,
                    },
                );
            }
            let conn = db::open_workspace_db(&ws)?;
            match cmd {
                JobCmd::RegisterWip { slots, root_path } => {
                    let id = std::env::var("PEERSWARM_JOB_ID")
                        .context("missing PEERSWARM_JOB_ID")?
                        .parse::<i64>().context("invalid PEERSWARM_JOB_ID")?;
                    let unit = std::env::var("PEERSWARM_JOB_UNIT")
                        .context("missing PEERSWARM_JOB_UNIT")?;
                    jobs::register_wip(&conn, id, &unit, &slots, root_path.as_deref())?;
                    if json_mode {
                        println!("{}", serde_json::json!({"ok": true, "job_id": id, "slots": slots}));
                    }
                    Ok(0)
                }
                JobCmd::Run {
                    wip_slots,
                    name,
                    peer,
                    host,
                    lane,
                    gpu,
                    high_mem,
                    cu_cap,
                    provision_timeout,
                    sync_in,
                    sync_out,
                    item,
                    workdir,
                    locks,
                    exclusive,
                    wait_fenced,
                    allow_drained,
                    wait,
                    max_run,
                    brief,
                    notify_master,
                    sync,
                    sync_slug,
                    retries,
                    command,
                } => {
                    let peer_id = peer.or_else(|| std::env::var("PEERSWARM_PEER").ok().filter(|s| !s.is_empty()));
                    let colab_opts = if gpu.is_some()
                        || high_mem
                        || cu_cap.is_some()
                        || provision_timeout.is_some()
                        || !sync_in.is_empty()
                        || !sync_out.is_empty()
                    {
                        Some(jobs::ColabRunOptions {
                            gpu,
                            high_mem,
                            cu_cap,
                            provision_timeout,
                            sync_in,
                            sync_out,
                        })
                    } else {
                        None
                    };
                    let (rec, enforced_compat_policy) = jobs::run_job_with_slots(
                        &ws,
                        &conn,
                        &wip_slots,
                        jobs::RunJobArgs {
                            name,
                            peer_id,
                            host,
                            lane,
                            colab: colab_opts,
                            item_id: item,
                            workdir,
                            locks,
                            exclusive,
                            wait_fenced,
                            allow_drained,
                            wait,
                            max_run,
                            brief_path: brief,
                            notify_master,
                            sync,
                            sync_slug,
                            retried_from_job_id: retries,
                            command,
                        },
                    )?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&rec)?);
                    } else {
                        let compat_tag = match enforced_compat_policy {
                            Some(config::WorkerCompatPolicy::Legacy) => " worker_compat=legacy",
                            Some(config::WorkerCompatPolicy::Required) | None => "",
                        };
                        println!(
                            "Started durable job #{} '{}' on {} (unit={} log={}{})",
                            rec.id, rec.name, rec.host, rec.unit_name, rec.log_path, compat_tag
                        );
                        println!(
                            "Wait reactively (0 tokens, never poll): peerswarm job wait {} --timeout 3600",
                            rec.id
                        );
                    }
                    Ok(0)
                }
                JobCmd::Link { failed_id, by } => {
                    jobs::link_retry_job(&conn, failed_id, by)?;
                    if json_mode {
                        println!(
                            "{}",
                            serde_json::json!({
                                "ok": true,
                                "failed_job_id": failed_id,
                                "retry_job_id": by,
                            })
                        );
                    } else {
                        println!("Linked job #{failed_id} -> retry job #{by}");
                    }
                    Ok(0)
                }
                JobCmd::List {
                    all,
                    peer,
                    host,
                    probe_remotes,
                } => {
                    let list = jobs::list_jobs(
                        &ws,
                        &conn,
                        all,
                        peer.as_deref(),
                        host.as_deref(),
                        probe_remotes,
                    )?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&list)?);
                    } else {
                        println!("Durable Jobs ({}):", list.len());
                        for j in &list {
                            let code = j
                                .exit_code
                                .map(|c| format!(" exit={c}"))
                                .unwrap_or_default();
                            println!(
                                "  #{:<4} [{:<9}|{}] {:<24} peer={:<7} unit={} log={}{}",
                                j.id,
                                j.status,
                                j.host,
                                j.name,
                                j.peer_id.as_deref().unwrap_or("-"),
                                j.unit_name,
                                j.log_path,
                                code
                            );
                        }
                    }
                    Ok(0)
                }
                JobCmd::Logs { target, lines } => {
                    let text = jobs::read_job_logs(&ws, &conn, &target, lines)?;
                    if json_mode {
                        println!("{}", serde_json::json!({"target": target, "logs": text}));
                    } else {
                        println!("{text}");
                    }
                    Ok(0)
                }
                JobCmd::Stop { target } => {
                    let rec = jobs::stop_job(&ws, &conn, &target)?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&rec)?);
                    } else {
                        println!("Stopped job #{} '{}' ({})", rec.id, rec.name, rec.unit_name);
                    }
                    Ok(0)
                }
                JobCmd::Wait { target, timeout } => {
                    let (rec, timed_out) = jobs::wait_job(&ws, &conn, &target, timeout)?;
                    if json_mode {
                        println!("{}", serde_json::json!({"job": rec, "timed_out": timed_out}));
                    } else if timed_out {
                        println!("Timed out waiting for job #{} '{}' (still {})", rec.id, rec.name, rec.status);
                    } else {
                        println!(
                            "Job #{} '{}' finished: status={} exit={:?}",
                            rec.id, rec.name, rec.status, rec.exit_code
                        );
                    }
                    if timed_out {
                        Ok(124)
                    } else if rec.status == "succeeded" {
                        Ok(0)
                    } else {
                        Ok(rec.exit_code.unwrap_or(1) as i32)
                    }
                }
                JobCmd::Adopt {
                    unit,
                    name,
                    host,
                    peer,
                    item,
                    log,
                    workdir,
                } => {
                    let rec = jobs::adopt_job(
                        &conn,
                        &unit,
                        name.as_deref(),
                        host.as_deref(),
                        peer.as_deref(),
                        item,
                        log.as_deref(),
                        workdir.as_deref(),
                    )?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&rec)?);
                    } else {
                        println!("Adopted systemd unit {} as job #{}", rec.unit_name, rec.id);
                    }
                    Ok(0)
                }
                JobCmd::Prune { host, prefix } => {
                    let rep = jobs::prune_failed_units(host.as_deref(), prefix.as_deref())?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&rep)?);
                    } else {
                        println!(
                            "Reset {} failed systemd unit(s) on {}",
                            rep.reset_failed_units.len(),
                            rep.host
                        );
                    }
                    Ok(0)
                }
                JobCmd::Finish { job_id, exit_code } => {
                    let rec = jobs::mark_job_finished(&ws, &conn, job_id, exit_code)?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&rec)?);
                    }
                    Ok(0)
                }
                JobCmd::RemoteExec { .. } => unreachable!(),
            }
        }

        Commands::Colab { cmd } => match cmd {
            ColabCmd::Supervise {
                job_id,
                provision_timeout,
                sync_in,
                sync_out,
                command,
            } => colab::supervise_colab_job(
                &ws,
                colab::SuperviseColabArgs {
                    job_id,
                    provision_timeout_secs: provision_timeout,
                    sync_in,
                    sync_out,
                    command,
                },
            ),
            ColabCmd::Status { live } => {
                let conn = db::open_workspace_db(&ws)?;
                if live {
                    let _ = colab::poll_and_reap_once(&ws, &conn, true, false)?;
                }
                let overview = colab::build_colab_overview(&ws, &conn)?;
                if json_mode {
                    println!("{}", serde_json::to_string_pretty(&overview)?);
                } else {
                    println!(
                        "Colab overflow lane: {} | default_gpu={} | max_concurrent={} | warn_low={:.1} CU",
                        if overview.enabled { "ENABLED" } else { "DISABLED" },
                        overview.default_gpu,
                        overview.max_concurrent_jobs,
                        overview.warn_low_balance_cu
                    );
                    let bal_str = overview
                        .balance_cu
                        .map(|b| format!("{b:.2} CU"))
                        .unwrap_or_else(|| "unknown".to_string());
                    let rate_str = overview
                        .usage_rate_cu_hr
                        .map(|r| format!("{r:.2} CU/hr"))
                        .unwrap_or_else(|| "unknown".to_string());
                    let fmt_window_note = |unknown: usize, unverified: usize, running: usize| -> String {
                        let mut parts = Vec::new();
                        if unknown > 0 {
                            parts.push(format!("+{unknown} unknown"));
                        }
                        if unverified > 0 {
                            parts.push(format!("{unverified} teardown unverified"));
                        }
                        if running > 0 {
                            parts.push(format!("{running} still running est"));
                        }
                        if parts.is_empty() {
                            String::new()
                        } else {
                            format!(" ({})", parts.join(", "))
                        }
                    };
                    let spent_24h_note = fmt_window_note(
                        overview.unknown_spend_jobs_24h,
                        overview.unverified_spend_jobs_24h,
                        overview.running_estimate_jobs_24h,
                    );
                    let spent_30d_note = fmt_window_note(
                        overview.unknown_spend_jobs_30d,
                        overview.unverified_spend_jobs_30d,
                        overview.running_estimate_jobs_30d,
                    );
                    println!(
                        "Balance: {bal_str}{} | Rate: {rate_str} | Active assignments: {} | Spent 24h: {:.2} CU{} | 30d: {:.2} CU{}",
                        if overview.low_balance { " [LOW BALANCE]" } else { "" },
                        overview.active_assignments,
                        overview.total_cu_spent_24h,
                        spent_24h_note,
                        overview.total_cu_spent_30d,
                        spent_30d_note
                    );
                    if let Some(ref ts) = overview.last_sampled_at {
                        println!("Last sampled: {ts}");
                    }
                    if let Some(ref err) = overview.error {
                        println!("Last error: {err}");
                    }
                    if !overview.active_sessions.is_empty() {
                        println!("Active sessions ({}):", overview.active_sessions.len());
                        for s in &overview.active_sessions {
                            println!(
                                "  [{}] {} | hw={} | swarm_owned={} | job={}",
                                s.name,
                                s.endpoint,
                                s.hardware,
                                s.swarm_owned,
                                s.owned_job_id
                                    .map(|j| format!("#{j}"))
                                    .unwrap_or_else(|| "-".to_string())
                            );
                        }
                    }
                    let fmt_job_cu = |j: &colab::ColabJobView| -> String {
                        if j.cu_spent_is_running_estimate {
                            match j.cu_spent {
                                Some(v) => format!("cu~={:.2}/{:.2} (account estimate, still running)", v, j.cu_cap),
                                None => format!("cu=pending/{:.2} (account estimate, still running)", j.cu_cap),
                            }
                        } else {
                            match j.cu_spent {
                                None if j.cu_spent_unverified => {
                                    format!("cu=unknown/{:.2} (teardown unverified)", j.cu_cap)
                                }
                                None => format!("cu=unknown/{:.2}", j.cu_cap),
                                Some(v) if j.cu_spent_unverified => {
                                    format!("cu~={:.2}/{:.2} (teardown unverified)", v, j.cu_cap)
                                }
                                Some(v) => format!("cu={:.2}/{:.2}", v, j.cu_cap),
                            }
                        }
                    };
                    if !overview.active_jobs.is_empty() {
                        println!("Active Colab jobs ({}):", overview.active_jobs.len());
                        for j in &overview.active_jobs {
                            println!(
                                "  #{} {} [{}] gpu={} session={} {}",
                                j.job_id,
                                j.job_name,
                                j.state,
                                j.gpu_type,
                                j.session_name,
                                fmt_job_cu(j)
                            );
                        }
                    }
                    if !overview.recent_jobs.is_empty() {
                        println!("Recent Colab jobs ({}):", overview.recent_jobs.len());
                        for j in overview.recent_jobs.iter().take(10) {
                            println!(
                                "  #{} {} [{}] gpu={} {} verified={} reason={}",
                                j.job_id,
                                j.job_name,
                                j.state,
                                j.gpu_type,
                                fmt_job_cu(j),
                                j.teardown_verified,
                                j.stop_reason.as_deref().unwrap_or("-")
                            );
                        }
                    }
                }
                Ok(0)
            }
            ColabCmd::Reap { dry_run, force } => {
                let conn = db::open_workspace_db(&ws)?;
                let report = colab::poll_and_reap_once(&ws, &conn, dry_run, force)?;
                if json_mode {
                    println!("{}", serde_json::to_string_pretty(&report)?);
                } else {
                    println!(
                        "Colab reap (dry_run={dry_run}, force={force}): reaped={} pending_grace={} reconciled_absent={} unmanaged={} external_alerts={}",
                        report.reaped.len(),
                        report.pending_orphans.len(),
                        report.reconciled_absent_jobs.len(),
                        report.unmanaged_sessions.len(),
                        report.external_alerts.len()
                    );
                    for r in &report.reaped {
                        println!(
                            "  [{}] {} ({}) age={}s verified={}",
                            r.action, r.session_name, r.endpoint, r.age_secs, r.verified
                        );
                    }
                    for p in &report.pending_orphans {
                        println!(
                            "  [grace_wait] {} ({}) age={}s (pass --force to reap immediately)",
                            p.session_name, p.endpoint, p.age_secs
                        );
                    }
                    for u in &report.unmanaged_sessions {
                        println!(
                            "  [untouched-external] [{}] {} (non-swarm session, never stopped)",
                            u.name, u.endpoint
                        );
                    }
                    if let Some(ref err) = report.error {
                        println!("Warning: {err}");
                    }
                }
                Ok(0)
            }
        },

        Commands::Ask { cmd } => {
            let conn = db::open_workspace_db(&ws)?;
            match cmd {
                AskCmd::Create {
                    from,
                    subject,
                    body,
                    body_file,
                    recommendation,
                    options,
                    item,
                    gh_issue,
                    priority,
                    artifact,
                    no_gh,
                    no_push,
                } => {
                    let from_peer = resolve_peer_arg(from)?;
                    let body_txt = read_text_arg(body, body_file.as_deref())?.unwrap_or_default();
                    let ask = operator::create_ask(
                        &ws,
                        &conn,
                        operator::CreateAskInput {
                            from_peer: &from_peer,
                            subject: &subject,
                            body: &body_txt,
                            recommendation: recommendation.as_deref(),
                            options,
                            item_id: item,
                            gh_issue_number: gh_issue,
                            priority: &priority,
                            artifact_path: artifact.as_deref(),
                            mirror_github: !no_gh,
                            send_push: !no_push,
                        },
                    )?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&ask)?);
                    } else {
                        println!(
                            "Filed Operator Ask #{} [{}|{}] from {}: {}",
                            ask.id, ask.status, ask.priority, ask.from_peer, ask.subject
                        );
                        if let Some(rec) = &ask.recommendation {
                            println!("  Recommendation: {rec}");
                        }
                        if let Some(iid) = ask.item_id {
                            println!(
                                "  Mirrored to Item #{iid}{}",
                                ask.gh_issue_number
                                    .map(|g| format!(" (+ GitHub #{g})"))
                                    .unwrap_or_default()
                            );
                        }
                    }
                    Ok(0)
                }
                AskCmd::List { status, limit } => {
                    let asks = operator::list_asks(&conn, status.as_deref(), limit)?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&asks)?);
                    } else if asks.is_empty() {
                        println!("Operator inbox is empty.");
                    } else {
                        println!("Operator Inbox ({}):", asks.len());
                        for a in &asks {
                            let item_s = a
                                .item_id
                                .map(|i| format!(" item=#{i}"))
                                .unwrap_or_default();
                            let gh_s = a
                                .gh_issue_number
                                .map(|g| format!(" gh=#{g}"))
                                .unwrap_or_default();
                            println!(
                                "  #{} [{}|{}] from={}{}{} — {}",
                                a.id, a.status, a.priority, a.from_peer, item_s, gh_s, a.subject
                            );
                            if let Some(rec) = &a.recommendation {
                                println!("      rec: {rec}");
                            }
                            if let Some(ans) = &a.answer {
                                println!("      answer: {ans}");
                            }
                        }
                    }
                    Ok(0)
                }
                AskCmd::Show { id } => {
                    let ask = operator::get_ask(&conn, id)?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&ask)?);
                    } else {
                        println!(
                            "Operator Ask #{} [{}|{}] from {}",
                            ask.id, ask.status, ask.priority, ask.from_peer
                        );
                        println!("Subject: {}", ask.subject);
                        if let Some(iid) = ask.item_id {
                            println!("Item: #{iid}");
                        }
                        if let Some(gh) = ask.gh_issue_number {
                            if let Some(repo) = ws
                                .config
                                .github
                                .repo
                                .as_deref()
                                .map(str::trim)
                                .filter(|r| !r.is_empty())
                            {
                                println!("GitHub Issue: #{gh} (https://github.com/{repo}/issues/{gh})");
                            } else {
                                println!("GitHub Issue: #{gh}");
                            }
                        }
                        if let Some(rec) = &ask.recommendation {
                            println!("Recommendation: {rec}");
                        }
                        if !ask.options.is_empty() {
                            println!("Options: {}", ask.options.join(" | "));
                        }
                        if let Some(art) = &ask.artifact_path {
                            println!("Artifact: {art}");
                        }
                        if !ask.body.is_empty() {
                            println!("\n{}", ask.body);
                        }
                        if let Some(ans) = &ask.answer {
                            println!(
                                "\nAnswer ({}): {}",
                                ask.answered_by.as_deref().unwrap_or("operator"),
                                ans
                            );
                        }
                    }
                    Ok(0)
                }
                AskCmd::Reply { id, answer, by } => {
                    let res = operator::reply_ask(&ws, &conn, id, &answer, &by)?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&res)?);
                    } else {
                        println!(
                            "Answered Operator Ask #{} -> notified [{}]",
                            res.ask.id,
                            res.notified_peers.join(", ")
                        );
                    }
                    Ok(0)
                }
                AskCmd::Dismiss { id, reason } => {
                    let ask = operator::dismiss_ask(&conn, id, reason.as_deref(), "operator")?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&ask)?);
                    } else {
                        println!("Dismissed Operator Ask #{}", ask.id);
                    }
                    Ok(0)
                }
                AskCmd::Token { rotate } => {
                    let (keys, locked) = if rotate {
                        let (k, locked) = push::rotate_operator_token(&ws, &conn)?;
                        (k, Some(locked))
                    } else {
                        (push::ensure_operator_keys(&ws)?, None)
                    };
                    if json_mode {
                        println!(
                            "{}",
                            serde_json::to_string_pretty(&serde_json::json!({
                                "operator_token": keys.operator_token,
                                "vapid_public_key": keys.vapid_public_key,
                                "keys_file": push::operator_keys_path(&ws).display().to_string(),
                                "rotated": rotate,
                                "sessions_revoked": locked.map_or(0, |l| l.sessions_revoked),
                                "push_subscriptions_removed": locked.map_or(0, |l| l.push_removed),
                            }))?
                        );
                    } else {
                        if let Some(l) = locked {
                            println!("{}", token_changed_text(&l));
                        }
                        println!("Operator Inbox Token: {}", keys.operator_token);
                        println!("VAPID Public Key:     {}", keys.vapid_public_key);
                        println!(
                            "Keys file (0600):     {}",
                            push::operator_keys_path(&ws).display()
                        );
                    }
                    Ok(0)
                }
                AskCmd::TestPush { message } => {
                    let rep = push::send_push_to_all(
                        &ws,
                        &conn,
                        "PeerSwarm Test Push",
                        &message,
                        "/?inbox=1",
                        "peerswarm-test",
                        None,
                    )?;
                    if json_mode {
                        println!("{}", serde_json::to_string_pretty(&rep)?);
                    } else {
                        println!(
                            "Test push sent: delivered={}/{} expired={} failed={}",
                            rep.delivered, rep.attempted, rep.expired_removed, rep.failed
                        );
                    }
                    Ok(0)
                }
            }
        }

        Commands::Auth { cmd } => {
            let conn = db::open_workspace_db(&ws)?;
            match cmd {
                AuthCmd::Sessions {
                    list: _,
                    revoke_all,
                } => {
                    if revoke_all {
                        // The same lock as the dashboard's (#116): the sign-in number goes up with the
                        // revocations, so a sign-in already under way cannot outlive them.
                        let out = auth::lock_all_sessions(&conn, "CLI", None)?;
                        let n = out.sessions_revoked;
                        if json_mode {
                            println!(
                                "{}",
                                serde_json::to_string_pretty(&serde_json::json!({
                                    "ok": true,
                                    "locked": true,
                                    "auth_epoch": out.auth_epoch,
                                    "sessions_revoked": n,
                                    "push_subscriptions_removed": out.push_removed
                                }))?
                            );
                        } else {
                            println!(
                                "Locked: revoked {n} active operator session(s) and turned off phone alerts on {} device(s). \
                                 Each device must press Sign in, then turn its alerts back on.",
                                out.push_removed
                            );
                        }
                        Ok(0)
                    } else {
                        let sessions = auth::list_active_sessions_raw(&conn)?;
                        if json_mode {
                            println!("{}", serde_json::to_string_pretty(&sessions)?);
                        } else if sessions.is_empty() {
                            println!("No active operator sessions.");
                        } else {
                            for s in sessions {
                                println!(
                                    "  {}  via={:<7}  passkey={:<11}  device={:<18}  last_used={}",
                                    s.id,
                                    s.via,
                                    s.passkey_id.as_deref().unwrap_or("-"),
                                    if s.device_label.is_empty() {
                                        &s.user_agent
                                    } else {
                                        &s.device_label
                                    },
                                    s.last_used_at
                                );
                            }
                        }
                        Ok(0)
                    }
                }
                AuthCmd::Passkeys { cmd: pcmd } => match pcmd {
                    PasskeyCmd::List => {
                        let pks = auth::list_passkeys_raw(&conn)?;
                        if json_mode {
                            println!("{}", serde_json::to_string_pretty(&pks)?);
                        } else if pks.is_empty() {
                            println!("No passkeys registered.");
                        } else {
                            for pk in pks {
                                println!(
                                    "  {}  label={:<24}  synced={:<5}  created={}  last_used={}",
                                    pk.id,
                                    pk.label,
                                    pk.backed_up,
                                    pk.created_at,
                                    pk.last_used_at.as_deref().unwrap_or("never")
                                );
                            }
                        }
                        Ok(0)
                    }
                    PasskeyCmd::Remove { id } => {
                        match auth::remove_passkey(&ws, &conn, &id, None, None) {
                            Ok((v, _)) => {
                                if json_mode {
                                    println!("{}", serde_json::to_string_pretty(&v)?);
                                } else {
                                    println!(
                                        "Removed passkey {} (revoked {} session(s)).",
                                        id,
                                        v["sessions_revoked"].as_u64().unwrap_or(0)
                                    );
                                }
                                Ok(0)
                            }
                            Err(e) => bail!("{}", e.message),
                        }
                    }
                },
                AuthCmd::RotateToken => {
                    let (keys, locked) = push::rotate_operator_token(&ws, &conn)?;
                    if json_mode {
                        println!(
                            "{}",
                            serde_json::to_string_pretty(&serde_json::json!({
                                "ok": true,
                                "operator_token": keys.operator_token,
                                "sessions_revoked": locked.sessions_revoked,
                                "push_subscriptions_removed": locked.push_removed,
                            }))?
                        );
                    } else {
                        println!("{}", token_changed_text(&locked));
                        println!("New Operator Token: {}", keys.operator_token);
                    }
                    Ok(0)
                }
            }
        }

        Commands::Serve {
            bind,
            port,
            no_usage_probe,
            no_auto_failover,
            no_watchdog,
            no_gh_watch,
            no_summarizer,
        } => {
            let opts = server::ServeOptions {
                bind: bind.unwrap_or_else(|| ws.config.dashboard.bind.clone()),
                port: port.unwrap_or(ws.config.dashboard.port),
                enable_usage_probe: !no_usage_probe,
                enable_auto_failover: !no_auto_failover && ws.config.budget.auto_failover,
                enable_watchdog: !no_watchdog && ws.config.watchdog.auto_restart,
                enable_gh_watch: !no_gh_watch,
                enable_background_models: !no_summarizer,
            };
            server::run_server(ws, opts)?;
            Ok(0)
        }

        Commands::ServerWatch { planned_restart } => {
            if planned_restart {
                server_watch::plan_restart(&ws)
            } else {
                server_watch::run(&ws)
            }
        }
    }
}

fn print_budget_brief(rep: &usage::BudgetReport) {
    for p in &rep.peers {
        let acc_summary: Vec<String> = p
            .accounts
            .iter()
            .map(|a| {
                format!(
                    "{}{}:w={}",
                    if a.is_active { "*" } else { "" },
                    a.account_id,
                    usage::fmt_opt_pct(a.weekly_remaining_pct)
                )
            })
            .collect();
        println!(
            "  {:<8} [{:<14}] agg={:<6} 24h={:<7} accounts=[{}]",
            p.peer_id,
            p.routing_status,
            usage::fmt_opt_pct(p.aggregate_remaining_pct),
            usage::fmt_tokens(p.tokens_24h),
            acc_summary.join(", ")
        );
    }
    let cl = &rep.cluster;
    println!(
        "  Cluster: GPUs={} ({}) | WIP={} | pending_merges={} (rebase_risk={}) | hw_locks={}/{} (queued={}: gpu/spark={}, gate/build={})",
        cl.gpu_avg_util_pct
            .map(|u| format!("{u:.0}%"))
            .unwrap_or_else(|| "-".to_string()),
        cl.gpu_feed_status,
        cl.active_wip_items,
        cl.pending_merges,
        cl.rebase_risk,
        cl.busy_hw_resources,
        cl.total_hw_resources,
        cl.queued_hw_tickets,
        cl.queued_gpu_spark_tickets,
        cl.queued_gate_build_tickets
    );
    for rec in &rep.recommendations {
        println!("  -> {rec}");
    }
}

fn print_budget_full(rep: &usage::BudgetReport) {
    println!(
        "=== PeerSwarm Subscription Budget & Scheduling Advisor (${:.0}/mo total) ===",
        rep.total_monthly_usd
    );
    for p in &rep.peers {
        let ov_tag = if p.throttle_override {
            " [THROTTLE OVERRIDE]"
        } else {
            ""
        };
        println!(
            "\n{} ({} | {} | ${:.0}/mo) -> {} (weight={:.2}){}",
            p.peer_id, p.vendor, p.model, p.total_plan_usd, p.routing_status, p.routing_weight, ov_tag
        );
        println!("  reason: {}", p.routing_reason);
        if let Some(pc) = &p.pacing {
            let mult = if (pc.pace_multiplier - 1.0).abs() > 0.01 {
                format!(" | mult={:.2}x", pc.pace_multiplier)
            } else {
                String::new()
            };
            let proj_str = if pc.projected_excess_above_reserve_pct.is_some_and(|e| e < 0.0) {
                let min_v = pc
                    .projected_min_remaining_pct
                    .map(|v| format!("{v:.1}%"))
                    .unwrap_or_else(|| "-".to_string());
                format!("proj_min={min_v}")
            } else if let Some(u) = pc.projected_unused_pct {
                format!("proj_unused={u:.1}%")
            } else {
                let min_v = pc
                    .projected_min_remaining_pct
                    .map(|v| format!("{v:.1}%"))
                    .unwrap_or_else(|| "-".to_string());
                format!("proj_min={min_v}")
            };
            let excess = pc
                .projected_excess_above_reserve_pct
                .map(|v| format!("{v:+.1}%"))
                .unwrap_or_else(|| "-".to_string());
            let actual_r = pc
                .actual_rate_pct_per_hr
                .map(|r| format!("{r:.2}"))
                .unwrap_or_else(|| "-".to_string());
            let target_r = pc
                .target_rate_pct_per_hr
                .map(|r| format!("{r:.2}"))
                .unwrap_or_else(|| "-".to_string());
            let usd_r = match (pc.actual_usd_per_hr, pc.target_usd_per_hr) {
                (Some(a), Some(t)) => format!(" (${a:.1}/${t:.1}/h)"),
                (Some(a), None) => format!(" (${a:.1}/h)"),
                _ => String::new(),
            };
            let runway = pc
                .pool_runway_hours
                .map(|h| format!(" | pool_runway={h:.1}h"))
                .unwrap_or_default();
            println!(
                "  pacing: mode={} reserve={:.0}%{} | rate={}/{}%/h{} (conf={:.0}%) | {} excess={}{}",
                pc.throttle_mode,
                pc.target_reserve_pct,
                mult,
                actual_r,
                target_r,
                usd_r,
                pc.confidence * 100.0,
                proj_str,
                excess,
                runway,
            );
        }
        for a in &p.accounts {
            let act = if a.is_active { "*" } else { " " };
            let pace = a
                .pace_delta_pct
                .map(|d| format!(" pace={:+.1}%", d))
                .unwrap_or_default();
            let emp = match (a.empirical_usd_per_pct, a.empirical_tokens_per_pct) {
                (Some(u), Some(t)) => format!(" ${u:.2}/1% ({}/1%)", usage::fmt_tokens(t as i64)),
                (Some(u), None) => format!(" ${u:.2}/1%"),
                (None, Some(t)) => format!(" {}/1%", usage::fmt_tokens(t as i64)),
                (None, None) => String::new(),
            };
            let hrs = a
                .est_hours_left
                .map(|h| format!(" ~{h:.1}h left"))
                .unwrap_or_default();
            println!(
                "  {act} {:<12} ${:<4.0} weekly={:<6} 5h={:<6}{} | 1h=${:.1}({}) 24h=${:.0}({}) 7d=${:.0}({}){}{} | resets={}",
                a.account_id,
                a.plan_usd,
                usage::fmt_opt_pct(a.weekly_remaining_pct),
                usage::fmt_opt_pct(a.five_hour_remaining_pct),
                pace,
                a.usd_1h,
                usage::fmt_tokens(a.tokens_1h),
                a.usd_24h,
                usage::fmt_tokens(a.tokens_24h),
                a.usd_7d,
                usage::fmt_tokens(a.tokens_7d),
                emp,
                hrs,
                a.weekly_resets_at.as_deref().unwrap_or("-")
            );
        }
    }
    let cl = &rep.cluster;
    println!("\nCluster & Throughput:");
    for g in &cl.gpus {
        println!(
            "  GPU {}: {} | util={:.0}% | VRAM={}/{} MiB | {:.0}C | {:.0}W",
            g.gpu_index, g.name, g.util_pct, g.mem_used_mb, g.mem_total_mb, g.temp_c, g.power_w
        );
    }
    println!(
        "  WIP items: {} {:?} | Pending merges: {} (oldest={}m, rebase_risk={}) | HW locks: {}/{} (queued={}) | GPU/Spark queue: {} (pressure={}) | Gate/build queue: {} (pressure={})",
        cl.active_wip_items,
        cl.active_wip_by_peer,
        cl.pending_merges,
        cl.oldest_pending_merge_mins.unwrap_or(0),
        cl.rebase_risk,
        cl.busy_hw_resources,
        cl.total_hw_resources,
        cl.queued_hw_tickets,
        cl.queued_gpu_spark_tickets,
        cl.hw_queue_pressure,
        cl.queued_gate_build_tickets,
        cl.gate_build_queue_pressure
    );
    println!("\nScheduling Advice (for Master Coordinator):");
    for r in &rep.recommendations {
        println!("  * {r}");
    }
}

fn print_peer_table(peers: &[tmux::PeerHealth]) {
    for p in peers {
        let breaker = if p.breaker_state == "open" {
            format!("BREAKER=OPEN({})", p.breaker_reason.as_deref().unwrap_or("?"))
        } else {
            "breaker=ok".to_string()
        };
        let acc = p
            .active_account_id
            .as_deref()
            .filter(|a| *a != "default")
            .map(|a| format!(" acc={a}"))
            .unwrap_or_default();
        let sched = if p.schedule_state != "active" {
            format!(" sched={}", p.schedule_state.to_uppercase())
        } else {
            String::new()
        };
        let rst = if p.restart_count > 0 {
            format!(" restarts={}", p.restart_count)
        } else {
            String::new()
        };
        println!(
            "  {:<8} [{:<11}|{}] cli={:<6} status={:<15} inbox={} {} target={}{}{}{}{}",
            p.id,
            p.role,
            p.vendor,
            p.cli,
            p.status,
            p.unacked_count,
            breaker,
            p.tmux_target,
            acc,
            sched,
            rst,
            p.active_item_id.map(|i| format!(" item=#{i}")).unwrap_or_default()
        );
    }
}

fn print_exclusive_hosts_table(rep: &resource::ExclusiveHostsReport) {
    println!(
        "Hosts in use (reaped {} dead tickets{}):",
        rep.reaped,
        if rep.unmapped_exclusive { "; an exclusive ticket maps to no host, so every host is in use" } else { "" }
    );
    println!(
        "{:<12} {:<6} {:<20} {:<12} {:<9} {:<10} {}",
        "HOST", "IN USE", "REASON", "SHARED LOCK", "TICKET", "GROUP", "HOLDER"
    );
    for h in rep.hosts.values() {
        println!(
            "{:<12} {:<6} {:<20} {:<12} {:<9} {:<10} {}",
            h.host,
            if h.in_use { "yes" } else { "no" },
            h.reason.as_deref().unwrap_or("-"),
            h.shared_lock.as_deref().unwrap_or("-"),
            h.ticket_seq.map(|s| format!("#{s}")).unwrap_or_else(|| "-".to_string()),
            h.conflict_group.as_deref().unwrap_or("-"),
            h.holder.as_deref().unwrap_or("-"),
        );
    }
    for t in &rep.unmapped_tickets {
        println!(
            "unmapped ticket #{} ({}{}): {}",
            t.seq,
            t.state,
            if t.exclusive { ", exclusive" } else { "" },
            t.resources.join(",")
        );
    }
}

fn format_resource_table(rep: &resource::ResourceStatusReport) -> String {
    let mut out = String::new();
    let now_ep = models::now_epoch();
    for r in &rep.resources {
        let host_tag = format!("[{}]", r.host);
        let holders: Vec<String> = r
            .holders
            .iter()
            .map(|h| {
                let bound = h
                    .release_by_epoch
                    .map(|e| format!(" rel_in={}s", (e - now_ep).max(0.0) as i64))
                    .unwrap_or_default();
                // N4: show `@host` only when the owning job's host is actually known; never
                // attribute an ad-hoc coordinator-side holder to the remote resource's host.
                let host_suffix = h
                    .job_host
                    .as_deref()
                    .map(|jh| format!("@{jh}"))
                    .unwrap_or_default();
                let clean_fence_reason = h
                    .fence_reason
                    .as_deref()
                    .map(|reason| {
                        reason
                            .chars()
                            .map(|c| if c.is_control() { ' ' } else { c })
                            .collect::<String>()
                    })
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty());
                let fence_suffix = match (h.fenced_job_id, clean_fence_reason) {
                    (Some(jid), Some(reason)) => format!(" [FENCED: job #{jid}: {reason}]"),
                    (Some(jid), None) => format!(" [FENCED: job #{jid}]"),
                    (None, Some(reason)) => format!(" [FENCED: {reason}]"),
                    (None, None) => String::new(),
                };
                format!(
                    "#{}({}{}:pid={}{}{})",
                    h.seq,
                    h.owner,
                    host_suffix,
                    h.pid,
                    if h.is_gate { ",gate" } else { &bound },
                    fence_suffix
                )
            })
            .collect();
        let queued: Vec<String> = r
            .queued
            .iter()
            .map(|q| {
                let host_suffix = q
                    .job_host
                    .as_deref()
                    .map(|jh| format!("@{jh}"))
                    .unwrap_or_default();
                let infeasible_suffix = q
                    .infeasible_reason
                    .as_deref()
                    .map(|why| format!(" [INFEASIBLE: {why}]"))
                    .unwrap_or_default();
                format!("#{}({}{}{})", q.seq, q.owner, host_suffix, infeasible_suffix)
            })
            .collect();
        let drain_suffix = match r.drain_state.as_deref() {
            Some(st) => match r.drain_reason.as_deref().filter(|s| !s.trim().is_empty()) {
                Some(reason) => format!(" [{}: {}]", st.to_ascii_uppercase(), reason.trim()),
                None => format!(" [{}]", st.to_ascii_uppercase()),
            },
            None => String::new(),
        };
        let hol_suffix = match &r.hol_blocked {
            Some(hol) => {
                let wait = hol.waiting_on.join("+");
                let slot_word = if hol.reserved_slots == 1 { "slot" } else { "slots" };
                let mut detail = if hol.bypass_free_slots > 0 {
                    let mut base = if hol.reserved_slots == 0 {
                        format!(
                            "head #{} waiting on {}; 0 extra slots reserved, {} open for bypass",
                            hol.head_seq,
                            wait,
                            hol.bypass_free_slots
                        )
                    } else {
                        format!(
                            "{} {} reserved (head #{} waiting on {}); {} open for bypass",
                            hol.reserved_slots,
                            slot_word,
                            hol.head_seq,
                            wait,
                            hol.bypass_free_slots
                        )
                    };
                    if let Some(ep) = hol.earliest_start_epoch {
                        let rem = (ep as f64 - now_ep).max(0.0) as i64;
                        base.push_str(&format!(" (backfill window ~{}s)", rem));
                    }
                    base
                } else {
                    let mut base = format!("HOL-blocked by #{} waiting on {}", hol.head_seq, wait);
                    let mut notes = Vec::new();
                    if r.capacity > 1 && hol.reserved_slots > 0 {
                        notes.push(format!("{} {} reserved", hol.reserved_slots, slot_word));
                    }
                    if let Some(ep) = hol.earliest_start_epoch {
                        let rem = (ep as f64 - now_ep).max(0.0) as i64;
                        notes.push(format!("backfill window ~{}s", rem));
                    }
                    if !notes.is_empty() {
                        base.push_str(&format!(" ({})", notes.join("; ")));
                    }
                    base
                };
                if hol.blocked_behind > 0 {
                    detail.push_str(&format!(", {} queued behind", hol.blocked_behind));
                }
                format!(" [{detail}]")
            }
            None => String::new(),
        };
        out.push_str(&format!(
            "  {:<12} {:<11} {}/{} held=[{}] queued=[{}]{}{}\n",
            r.name,
            host_tag,
            r.held_slots,
            r.capacity,
            holders.join(", "),
            queued.join(", "),
            drain_suffix,
            hol_suffix
        ));
    }
    if !rep.pools.is_empty() {
        out.push_str(&format!(
            "Pools (pool_mode={}):\n",
            if rep.pools_active { "enabled" } else { "disabled" }
        ));
        for p in &rep.pools {
            let queued: Vec<String> = p
                .queued
                .iter()
                .map(|q| {
                    let infeasible_suffix = q
                        .infeasible_reason
                        .as_deref()
                        .map(|why| format!(" [INFEASIBLE: {why}]"))
                        .unwrap_or_default();
                    let prefer_suffix = if q.pool_prefer.is_empty() {
                        String::new()
                    } else {
                        format!(" prefer={}", q.pool_prefer.join(","))
                    };
                    let allow_suffix = if q.pool_allow.is_empty() {
                        String::new()
                    } else {
                        let specs: Vec<String> = q
                            .pool_allow
                            .iter()
                            .map(|(pool, members)| format!("{pool}={}", members.join(",")))
                            .collect();
                        format!(" allow={}", specs.join(";"))
                    };
                    format!(
                        "#{}({}:{}{}{}{})",
                        q.seq,
                        q.owner,
                        q.resources.join("+"),
                        prefer_suffix,
                        allow_suffix,
                        infeasible_suffix
                    )
                })
                .collect();
            let mut notes = Vec::new();
            if !p.drained_members.is_empty() {
                notes.push(format!("drained=[{}]", p.drained_members.join(",")));
            }
            if !p.dead_fenced_members.is_empty() {
                notes.push(format!("dead-fenced=[{}]", p.dead_fenced_members.join(",")));
            }
            let note_suffix = if notes.is_empty() {
                String::new()
            } else {
                format!(" ({})", notes.join("; "))
            };
            out.push_str(&format!(
                "  pool:{:<7} free={}/{} eligible={}/{} queued=[{}]{}\n",
                p.name,
                p.free_members.len(),
                p.eligible_members.len(),
                p.eligible_members.len(),
                p.members.len(),
                queued.join(", "),
                note_suffix
            ));
        }
    }
    out
}

fn print_resource_table(rep: &resource::ResourceStatusReport) {
    print!("{}", format_resource_table(rep));
}

/// Item #72 (`[N1]` / Review #182 `[N2]`): Runs single-threaded BEFORE `main()` and BEFORE
/// `cargo test --lib` spawns any worker threads (`libc::unsetenv` requires single-threaded
/// execution). Strips ALL inherited `PEERSWARM_*` env vars (so a unit test running inside a
/// durable job can never inherit `PEERSWARM_STATE_DIR` and mutate the live `peerswarm.db`) and
/// activates test DB path isolation. Uses `.init_array` on Linux and `__DATA,__mod_init_func`
/// on macOS; on other targets, `cfg!(test)` path confinement in `Workspace` and `db::open_db`
/// remains active while integration tests fail closed at compile time.
#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
#[used]
#[cfg_attr(target_os = "linux", link_section = ".init_array")]
#[cfg_attr(target_os = "macos", link_section = "__DATA,__mod_init_func")]
static INIT_LIB_TEST_ENV_ISOLATION: extern "C" fn() = {
    extern "C" fn init_lib_test_env_isolation() {
        // SAFETY: Runs as a dynamic-loader pre-`main` constructor before `main()` or the Rust
        // test harness starts any worker threads, so mutating `environ` via `unsetenv` is
        // strictly single-threaded.
        unsafe {
            crate::config::strip_inherited_peerswarm_env_vars();
        }
    }
    init_lib_test_env_isolation
};

#[cfg(test)]
mod test_env_isolation_tests {
    use super::*;
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    use std::process::Command;

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    #[ignore = "invoked in isolated subprocess by test_item72_lib_pre_main_strips_peerswarm_env_and_protects_decoy_dir"]
    fn test_item72_lib_child_workspace_load_ignores_poisoned_env() {
        // Verify pre-main `.init_array` stripped inherited `PEERSWARM_*` vars before `main()`.
        for key in [
            "PEERSWARM_ROOT",
            "PEERSWARM_STATE_DIR",
            "PEERSWARM_CACHES",
            "PEERSWARM_PEER",
            "PEERSWARM_HOST_ROLE",
            "PEERSWARM_JOB_ID",
            "PEERSWARM_LOCKS_HELD",
            "PEERSWARM_TMUX_SOCKET",
        ] {
            assert!(
                std::env::var_os(key).is_none(),
                "inherited {key} should have been stripped before main()"
            );
        }

        // Open a real workspace via `Workspace::load_from_root` + `db::open_workspace_db`
        // (the exact code path that hit live DB in #765 when `PEERSWARM_STATE_DIR` leaked!).
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        std::fs::create_dir_all(repo.join("peerswarm.state/work")).unwrap();
        std::fs::write(
            repo.join("peerswarm.toml"),
            "[project]\nname = \"env72-lib\"\nmaster = \"agy\"\n\n[peers.agy]\ncli = \"agy\"\nvendor = \"google\"\nmodel = \"neon\"\n",
        )
        .unwrap();
        let ws = config::Workspace::load_from_root(repo.clone()).unwrap();
        assert_eq!(ws.state_dir, repo.join("peerswarm.state"));
        assert!(ws.db_path.starts_with(tmp.path()));
        let conn = db::open_workspace_db(&ws).unwrap();
        assert!(db::get_meta(&conn, "version").is_some());
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn test_item72_lib_pre_main_strips_peerswarm_env_and_protects_decoy_dir() {
        // Guard against recursive invocation if someone runs the whole module as a subprocess.
        if std::env::var_os("PS_ITEM72_DECOY_SUBPROC").is_some() {
            return;
        }
        let decoy = tempfile::tempdir().unwrap();
        let decoy_path = decoy.path().canonicalize().unwrap();
        let mtime_before = std::fs::metadata(&decoy_path).unwrap().modified().unwrap();
        let exe = std::env::current_exe().unwrap();

        // Launch THIS lib test binary with poisoned `PEERSWARM_*` env vars pointing at `<decoy>`
        // and execute BOTH the ignored isolated child env-absence test AND the exact `colab` unit
        // test that previously hit live DB in #765!
        for (target_test, is_ignored) in [
            (
                "test_env_isolation_tests::test_item72_lib_child_workspace_load_ignores_poisoned_env",
                true,
            ),
            (
                "colab::tests::test_correlate_sessions_requires_durable_endpoint_proof",
                false,
            ),
        ] {
            let mut cmd = Command::new(&exe);
            cmd.env("PS_ITEM72_DECOY_SUBPROC", "1")
                .env("PEERSWARM_ROOT", &decoy_path)
                .env("PEERSWARM_STATE_DIR", decoy_path.join("state"))
                .env("PEERSWARM_CACHES", decoy_path.join("caches"))
                .env("PEERSWARM_PEER", "decoy-peer")
                .env("PEERSWARM_HOST_ROLE", "worker")
                .env("PEERSWARM_JOB_ID", "999999")
                .env("PEERSWARM_LOCKS_HELD", "gpu0")
                .env("PEERSWARM_TMUX_SOCKET", decoy_path.join("tmux.sock"));
            if is_ignored {
                cmd.arg("--ignored");
            }
            let out = cmd
                .args(["--exact", target_test, "--nocapture"])
                .output()
                .unwrap();
            let stdout = String::from_utf8_lossy(&out.stdout);
            let stderr = String::from_utf8_lossy(&out.stderr);
            assert!(
                out.status.success(),
                "lib decoy subprocess for {target_test} failed:\nstdout={stdout}\nstderr={stderr}"
            );
            assert!(
                stdout.contains("1 passed; 0 failed"),
                "expected exact child test execution ('1 passed; 0 failed') for {target_test}, got:\nstdout={stdout}\nstderr={stderr}"
            );
        }

        // Decoy directory MUST be 100% untouched (zero entries, identical mtime)!
        let entries: Vec<_> = std::fs::read_dir(&decoy_path)
            .unwrap()
            .collect::<std::io::Result<Vec<_>>>()
            .unwrap();
        assert!(
            entries.is_empty(),
            "Item #72: decoy directory was mutated! entries={entries:?}"
        );
        assert_eq!(
            std::fs::metadata(&decoy_path).unwrap().modified().unwrap(),
            mtime_before,
            "Item #72: decoy directory mtime changed!"
        );
    }

    #[test]
    fn test_item72_defense_in_depth_refuses_non_temp_live_db_path() {
        let non_temp = std::path::PathBuf::from("/var/lib/peerswarm-fake-live/peerswarm.state/work/peerswarm.db");
        let err = config::ensure_test_db_path_is_isolated(&non_temp)
            .expect_err("G1: must refuse DB path outside temporary test directory under tests");
        let msg = format!("{err:#}");
        assert!(
            msg.contains("outside a temporary test directory"),
            "unexpected G1 defense-in-depth error: {msg}"
        );
    }

    #[test]
    fn test_item72_review172_refuses_symlinks_dangling_db_dotdot_and_real_state_dir() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        std::fs::create_dir_all(&repo).unwrap();
        std::fs::write(
            repo.join("peerswarm.toml"),
            "[project]\nname = \"env72-r172\"\nmaster = \"agy\"\n\n[peers.agy]\ncli = \"agy\"\nvendor = \"google\"\nmodel = \"neon\"\n",
        )
        .unwrap();

        // A non-private 0755 dir under /tmp (no .tmp/tmp/ps-/pytest- prefix -> treated as non-test dir)
        let outside_existing = std::path::PathBuf::from(format!(
            "/tmp/realish-live-target-{}",
            std::process::id()
        ));
        struct CleanupDir(std::path::PathBuf);
        impl Drop for CleanupDir {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let _cleanup = CleanupDir(outside_existing.clone());
        std::fs::create_dir_all(outside_existing.join("work")).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&outside_existing, std::fs::Permissions::from_mode(0o755))
                .unwrap();
        }
        let existing_db = outside_existing.join("work/existing.db");
        std::fs::write(&existing_db, b"SENTINEL_DO_NOT_TOUCH").unwrap();
        let dangling_outside = std::path::PathBuf::from("/var/lib/peerswarm-r172-dangling-nonexistent");

        // Case 1: Symlinked `state/work` pointing outside temp (both existing & dangling!)
        #[cfg(unix)]
        {
            let state1 = repo.join("state-sym-work-existing");
            std::fs::create_dir_all(&state1).unwrap();
            std::os::unix::fs::symlink(outside_existing.join("work"), state1.join("work")).unwrap();
            let err1a = config::Workspace::load_from_root_with_state_dir(repo.clone(), Some(state1))
                .expect_err("symlinked state/work (existing) MUST be refused");
            assert!(
                format!("{err1a:#}").contains("outside a temporary test directory"),
                "unexpected error for symlinked state/work (existing): {err1a:#}"
            );

            let state1b = repo.join("state-sym-work-dangling");
            std::fs::create_dir_all(&state1b).unwrap();
            std::os::unix::fs::symlink(dangling_outside.join("work"), state1b.join("work")).unwrap();
            let err1b = config::Workspace::load_from_root_with_state_dir(repo.clone(), Some(state1b))
                .expect_err("symlinked state/work (dangling) MUST be refused");
            assert!(
                format!("{err1b:#}").contains("outside a temporary test directory"),
                "unexpected error for symlinked state/work (dangling): {err1b:#}"
            );

            // Case 2: Symlinked `peerswarm.db` pointing outside temp (BOTH existing & dangling!)
            let state2a = repo.join("state-sym-db-existing");
            std::fs::create_dir_all(state2a.join("work")).unwrap();
            std::os::unix::fs::symlink(&existing_db, state2a.join("work/peerswarm.db")).unwrap();
            let err2a = config::Workspace::load_from_root_with_state_dir(repo.clone(), Some(state2a))
                .expect_err("symlinked peerswarm.db (existing) MUST be refused");
            assert!(
                format!("{err2a:#}").contains("outside a temporary test directory"),
                "unexpected error for symlinked peerswarm.db (existing): {err2a:#}"
            );
            assert_eq!(
                std::fs::read(&existing_db).unwrap(),
                b"SENTINEL_DO_NOT_TOUCH",
                "existing outside target file must never be modified"
            );

            let state2b = repo.join("state-sym-db-dangling");
            std::fs::create_dir_all(state2b.join("work")).unwrap();
            std::os::unix::fs::symlink(
                dangling_outside.join("peerswarm.db"),
                state2b.join("work/peerswarm.db"),
            )
            .unwrap();
            let err2b = config::Workspace::load_from_root_with_state_dir(repo.clone(), Some(state2b))
                .expect_err("symlinked peerswarm.db (dangling) MUST be refused");
            assert!(
                format!("{err2b:#}").contains("outside a temporary test directory"),
                "unexpected error for symlinked peerswarm.db (dangling): {err2b:#}"
            );
        }

        // Case 3: `PEERSWARM_STATE_DIR` through a missing folder + `..`
        let dotdot_state = repo.join("missing-folder/../../../var/lib/peerswarm-live/state");
        let err3 = config::Workspace::load_from_root_with_state_dir(repo.clone(), Some(dotdot_state))
            .expect_err("state_dir through missing folder + `..` MUST be refused");
        assert!(
            format!("{err3:#}").contains("parent-traversal ('..')"),
            "unexpected error for missing folder + `..`: {err3:#}"
        );

        // Case 4: Plain real `PEERSWARM_STATE_DIR` outside temp
        let real_state = std::path::PathBuf::from("/var/lib/peerswarm-real-live/peerswarm.state");
        let err4 = config::Workspace::load_from_root_with_state_dir(repo.clone(), Some(real_state))
            .expect_err("plain real state_dir outside temp MUST be refused");
        assert!(
            format!("{err4:#}").contains("outside a temporary test directory"),
            "unexpected error for plain real state_dir: {err4:#}"
        );

        // Case 5 (Review #178 [I1]): Cross-root escapes between TWO distinct private 0700 TempDirs
        // MUST be refused — state_dir, work_dir, and db_path must all stay bound to repo_root's
        // verified private test root!
        let other_tmp = tempfile::tempdir().unwrap();
        let other_state = other_tmp.path().join("other-state");
        std::fs::create_dir_all(other_state.join("work")).unwrap();
        let err5a = config::Workspace::load_from_root_with_state_dir(repo.clone(), Some(other_state.clone()))
            .expect_err("state_dir in a different 0700 TempDir MUST be refused");
        assert!(
            format!("{err5a:#}").contains("escaping workspace private test root"),
            "unexpected error for cross-root state_dir: {err5a:#}"
        );

        #[cfg(unix)]
        {
            // Symlinked `state/work` pointing into a DIFFERENT 0700 TempDir -> refused!
            let state5b = repo.join("state-cross-root-work");
            std::fs::create_dir_all(&state5b).unwrap();
            std::os::unix::fs::symlink(other_state.join("work"), state5b.join("work")).unwrap();
            let err5b = config::Workspace::load_from_root_with_state_dir(repo.clone(), Some(state5b))
                .expect_err("symlinked state/work into another 0700 TempDir MUST be refused");
            assert!(
                format!("{err5b:#}").contains("escaping state_dir"),
                "unexpected error for cross-root work symlink: {err5b:#}"
            );

            // Symlinked `peerswarm.db` pointing into a DIFFERENT 0700 TempDir -> refused!
            let state5c = repo.join("state-cross-root-db");
            std::fs::create_dir_all(state5c.join("work")).unwrap();
            let other_db = other_state.join("work/other.db");
            std::fs::write(&other_db, b"OTHER_ROOT_SENTINEL").unwrap();
            std::os::unix::fs::symlink(&other_db, state5c.join("work/peerswarm.db")).unwrap();
            let err5c = config::Workspace::load_from_root_with_state_dir(repo.clone(), Some(state5c))
                .expect_err("symlinked peerswarm.db into another 0700 TempDir MUST be refused");
            assert!(
                format!("{err5c:#}").contains("escaping work_dir"),
                "unexpected error for cross-root db symlink: {err5c:#}"
            );
            assert_eq!(std::fs::read(&other_db).unwrap(), b"OTHER_ROOT_SENTINEL");

            // Symlinked `peerswarm.db` escaping `work_dir` into a sibling dir in the SAME TempDir -> refused!
            let sibling_db = repo.join("sibling.db");
            let state5d = repo.join("state-sibling-db");
            std::fs::create_dir_all(state5d.join("work")).unwrap();
            std::os::unix::fs::symlink(&sibling_db, state5d.join("work/peerswarm.db")).unwrap();
            let err5d = config::Workspace::load_from_root_with_state_dir(repo, Some(state5d))
                .expect_err("symlinked peerswarm.db escaping work_dir into sibling dir MUST be refused");
            assert!(
                format!("{err5d:#}").contains("escaping work_dir"),
                "unexpected error for sibling db symlink: {err5d:#}"
            );
            assert!(!sibling_db.exists());
        }

        // Case 6 (Review #178 [I2]): Low-level `db::open_db` refuses non-isolated paths BEFORE
        // calling `create_dir_all` or opening SQLite!
        let bad_parent = outside_existing.join("must-not-be-created");
        let bad_db = bad_parent.join("peerswarm.db");
        let err6 = db::open_db(&bad_db)
            .expect_err("low-level db::open_db must refuse non-isolated 0755 dir under tests");
        assert!(
            format!("{err6:#}").contains("outside a temporary test directory"),
            "unexpected error for low-level db::open_db: {err6:#}"
        );
        assert!(
            !bad_parent.exists(),
            "low-level db::open_db must NOT create parent directories before failing confinement!"
        );

        // Case 7 (Review #182 [N1]): `path == std::env::temp_dir()` (and direct children of shared
        // TMPDIR without a per-test private root) MUST be unconditionally refused even when TMPDIR
        // itself is a `0700` directory inside `/tmp`!
        let env_tmp = std::env::temp_dir();
        let err7a = config::ensure_test_db_path_is_isolated(&env_tmp)
            .expect_err("path == std::env::temp_dir() must be unconditionally refused");
        assert!(
            format!("{err7a:#}").contains("outside a temporary test directory"),
            "unexpected error for path == TMPDIR: {err7a:#}"
        );
        let err7b = db::open_db(&env_tmp.join("shared-tmpdir-direct.db"))
            .expect_err("DB directly inside shared TMPDIR without per-test private root must be refused");
        assert!(
            format!("{err7b:#}").contains("outside a temporary test directory"),
            "unexpected error for DB directly inside shared TMPDIR: {err7b:#}"
        );
    }

    #[test]
    fn test_resource_cmd_db_open_busy_returns_exit_wait_timeout() {
        use clap::Parser;
        use std::time::{Duration, Instant};

        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        std::fs::create_dir_all(repo.join("peerswarm.state/work")).unwrap();
        let base_toml = r#"
[project]
name = "resource-open-busy-test"
integration_branch = "dev"
state_dir = "peerswarm.state"
master = "agy"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"

[resources]
order = ["gpu0"]

[resources.definitions.gpu0]
capacity = 1
exclusive_default = true
"#;
        std::fs::write(repo.join("peerswarm.toml"), base_toml).unwrap();
        let ws = config::Workspace::load_from_root(repo.clone()).unwrap();
        let mut locker = db::open_workspace_db(&ws).unwrap();

        // Add a new peer in peerswarm.toml so Commands::Resource DB open must take BEGIN IMMEDIATE
        // inside sync_configured_peers and hit SQLITE_BUSY against locker's active write tx.
        let updated_toml = format!(
            "{base_toml}\n[peers.codex]\ncli = \"codex\"\nvendor = \"openai\"\nmodel = \"gpt-6.2-sol\"\n"
        );
        std::fs::write(repo.join("peerswarm.toml"), &updated_toml).unwrap();

        let _write_tx = locker
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .unwrap();

        for (label, argv) in [
            (
                "exec",
                vec![
                    "peerswarm",
                    "--root",
                    repo.to_str().unwrap(),
                    "resource",
                    "exec",
                    "--locks",
                    "gpu0",
                    "--wait",
                    "1",
                    "--",
                    "true",
                ],
            ),
            (
                "hold",
                vec![
                    "peerswarm",
                    "--root",
                    repo.to_str().unwrap(),
                    "resource",
                    "hold",
                    "--locks",
                    "gpu0",
                    "--wait",
                    "1",
                ],
            ),
        ] {
            let cli = Cli::try_parse_from(argv).expect("resource CLI args must parse");
            let started = Instant::now();
            let code = run(cli).expect("Commands::Resource DB-open BUSY past --wait must return Ok(75)");
            let elapsed = started.elapsed();
            assert_eq!(
                code,
                resource::EXIT_WAIT_TIMEOUT,
                "resource {label} DB-open BUSY timeout must return EXIT_WAIT_TIMEOUT (75)"
            );
            assert_eq!(code, 75);
            assert!(
                elapsed >= Duration::from_millis(850) && elapsed < Duration::from_secs(4),
                "resource {label} DB-open BUSY timeout should expire near --wait 1s (not 15s), took {:?}",
                elapsed
            );
        }

        // Verify sync_configured_peers never committed, confirming exit 75 came from the
        // Commands::Resource DB-open path rather than acquire_ticket.
        drop(_write_tx);
        let codex_count: i64 = locker
            .query_row(
                "SELECT COUNT(*) FROM peers WHERE id = 'codex'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            codex_count, 0,
            "codex peer must remain unsynced after DB-open BUSY timeout"
        );
    }

    #[test]
    fn format_resource_table_surfaces_hol_blocked_annotation() {
        let now_ep = models::now_epoch();
        let rep = resource::ResourceStatusReport {
            reaped: 0,
            pools_active: false,
            resources: vec![
                resource::ResourceStatusEntry {
                    name: "sparks".into(),
                    host: "raptor".into(),
                    ssh_host: None,
                    default_build_jobs: None,
                    pressure_check: false,
                    capacity: 1,
                    held_slots: 1,
                    description: String::new(),
                    holders: vec![],
                    queued: vec![],
                    hol_blocked: None,
                    drain_state: None,
                    drain_reason: None,
                    drained_by: None,
                    drained_at: None,
                },
                resource::ResourceStatusEntry {
                    name: "kakapo".into(),
                    host: "kakapo".into(),
                    ssh_host: Some("kakapo".into()),
                    default_build_jobs: None,
                    pressure_check: false,
                    capacity: 3,
                    held_slots: 0,
                    description: String::new(),
                    holders: vec![],
                    queued: vec![],
                    hol_blocked: Some(resource::HolBlockerInfo {
                        head_seq: 15086,
                        head_owner: "wip-distribute".into(),
                        waiting_on: vec!["sparks".into()],
                        blocked_behind: 1,
                        earliest_start_epoch: Some((now_ep + 3600.0) as i64),
                        reserved_slots: 1,
                        bypass_free_slots: 0,
                    }),
                    drain_state: None,
                    drain_reason: None,
                    drained_by: None,
                    drained_at: None,
                },
                resource::ResourceStatusEntry {
                    name: "build".into(),
                    host: "raptor".into(),
                    ssh_host: None,
                    default_build_jobs: None,
                    pressure_check: false,
                    capacity: 5,
                    held_slots: 2,
                    description: String::new(),
                    holders: vec![],
                    queued: vec![],
                    hol_blocked: Some(resource::HolBlockerInfo {
                        head_seq: 25476,
                        head_owner: "wip-native".into(),
                        waiting_on: vec!["export-mem".into()],
                        blocked_behind: 2,
                        earliest_start_epoch: None,
                        reserved_slots: 2,
                        bypass_free_slots: 1,
                    }),
                    drain_state: None,
                    drain_reason: None,
                    drained_by: None,
                    drained_at: None,
                },
                resource::ResourceStatusEntry {
                    name: "build-handoff".into(),
                    host: "raptor".into(),
                    ssh_host: None,
                    default_build_jobs: None,
                    pressure_check: false,
                    capacity: 5,
                    held_slots: 1,
                    description: String::new(),
                    holders: vec![],
                    queued: vec![],
                    hol_blocked: Some(resource::HolBlockerInfo {
                        head_seq: 25500,
                        head_owner: "wip-native".into(),
                        waiting_on: vec!["export-mem".into()],
                        blocked_behind: 1,
                        earliest_start_epoch: None,
                        reserved_slots: 0,
                        bypass_free_slots: 4,
                    }),
                    drain_state: None,
                    drain_reason: None,
                    drained_by: None,
                    drained_at: None,
                },
                resource::ResourceStatusEntry {
                    name: "gpu0".into(),
                    host: "raptor".into(),
                    ssh_host: None,
                    default_build_jobs: None,
                    pressure_check: false,
                    capacity: 1,
                    held_slots: 0,
                    description: String::new(),
                    holders: vec![],
                    queued: vec![],
                    hol_blocked: Some(resource::HolBlockerInfo {
                        head_seq: 15099,
                        head_owner: "agy".into(),
                        waiting_on: vec!["sparks".into()],
                        blocked_behind: 0,
                        earliest_start_epoch: Some((now_ep + 1800.0) as i64),
                        reserved_slots: 1,
                        bypass_free_slots: 0,
                    }),
                    drain_state: None,
                    drain_reason: None,
                    drained_by: None,
                    drained_at: None,
                },
            ],
            pools: vec![],
        };
        let rendered = format_resource_table(&rep);
        let lines: Vec<&str> = rendered.lines().collect();
        assert_eq!(lines.len(), 5);
        assert!(!lines[0].contains("HOL-blocked"), "busy sparks line must stay clean: {}", lines[0]);
        assert!(
            lines[1].contains("HOL-blocked by #15086 waiting on sparks")
                && lines[1].contains("1 slot reserved")
                && lines[1].contains("backfill window ~")
                && lines[1].contains("1 queued behind"),
            "idle HOL-blocked counting-pool line must explain head, reserved slots, backfill window, and depth: {}",
            lines[1]
        );
        assert!(
            lines[2].contains("2 slots reserved (head #25476 waiting on export-mem); 1 open for bypass")
                && lines[2].contains("2 queued behind")
                && !lines[2].contains("reserved for #25476")
                && !lines[2].contains("HOL-blocked"),
            "multi-group reserved counting pool must not attribute all slots solely to head: {}",
            lines[2]
        );
        assert!(
            lines[3].contains("head #25500 waiting on export-mem; 0 extra slots reserved, 4 open for bypass")
                && lines[3].contains("1 queued behind")
                && !lines[3].contains("HOL-blocked"),
            "co-held handoff counting pool must report 0 extra slots reserved and open bypass slots: {}",
            lines[3]
        );
        assert!(
            lines[4].contains("HOL-blocked by #15099 waiting on sparks (backfill window ~")
                && !lines[4].contains("slot reserved"),
            "cap=1 HOL-blocked line must stay compact without redundant reserved count: {}",
            lines[4]
        );
    }

    #[test]
    fn format_resource_table_surfaces_fenced_holder_annotations() {
        let make_holder = |seq: i64, fenced_job_id: Option<i64>, fence_reason: Option<&str>| {
            resource::HolderSummary {
                seq,
                slots: vec![0],
                exclusive: false,
                is_gate: false,
                pid: 4242,
                owner: "agy".into(),
                owner_peer: Some("agy".into()),
                job_id: fenced_job_id,
                job_host: None,
                command: "sleep 30".into(),
                granted_at: None,
                release_by_epoch: None,
                fenced_job_id,
                fence_reason: fence_reason.map(str::to_string),
                granted_resources: None,
                holder: resource::LeaseHolderAttribution {
                    kind: "adhoc".into(),
                    job_id: fenced_job_id,
                    job_name: None,
                    host: None,
                    item_id: None,
                    peer: Some("agy".into()),
                    task: None,
                    branch: None,
                    sha: None,
                    source: "none".into(),
                },
            }
        };
        let rep = resource::ResourceStatusReport {
            reaped: 0,
            pools_active: false,
            resources: vec![
                resource::ResourceStatusEntry {
                    name: "gpu0".into(),
                    host: "raptor".into(),
                    ssh_host: None,
                    default_build_jobs: None,
                    pressure_check: false,
                    capacity: 1,
                    held_slots: 1,
                    description: String::new(),
                    holders: vec![make_holder(1, None, None)],
                    queued: vec![],
                    hol_blocked: None,
                    drain_state: None,
                    drain_reason: None,
                    drained_by: None,
                    drained_at: None,
                },
                resource::ResourceStatusEntry {
                    name: "gpu1".into(),
                    host: "raptor".into(),
                    ssh_host: None,
                    default_build_jobs: None,
                    pressure_check: false,
                    capacity: 1,
                    held_slots: 1,
                    description: String::new(),
                    holders: vec![make_holder(2, None, Some("supervisor died during teardown"))],
                    queued: vec![],
                    hol_blocked: None,
                    drain_state: None,
                    drain_reason: None,
                    drained_by: None,
                    drained_at: None,
                },
                resource::ResourceStatusEntry {
                    name: "sparks".into(),
                    host: "raptor".into(),
                    ssh_host: None,
                    default_build_jobs: None,
                    pressure_check: false,
                    capacity: 1,
                    held_slots: 1,
                    description: String::new(),
                    holders: vec![make_holder(3, Some(42), None)],
                    queued: vec![],
                    hol_blocked: None,
                    drain_state: None,
                    drain_reason: None,
                    drained_by: None,
                    drained_at: None,
                },
                resource::ResourceStatusEntry {
                    name: "export-mem".into(),
                    host: "raptor".into(),
                    ssh_host: None,
                    default_build_jobs: None,
                    pressure_check: false,
                    capacity: 1,
                    held_slots: 1,
                    description: String::new(),
                    holders: vec![make_holder(4, Some(99), Some("container still running"))],
                    queued: vec![],
                    hol_blocked: None,
                    drain_state: None,
                    drain_reason: None,
                    drained_by: None,
                    drained_at: None,
                },
            ],
            pools: vec![],
        };
        let rendered = format_resource_table(&rep);
        let lines: Vec<&str> = rendered.lines().collect();
        assert_eq!(lines.len(), 4);
        assert!(!lines[0].contains("FENCED"), "unfenced holder must stay clean: {}", lines[0]);
        assert!(
            lines[1].contains("#2(agy:pid=4242 [FENCED: supervisor died during teardown])"),
            "fence_reason must be shown in text resource status: {}",
            lines[1]
        );
        assert!(
            lines[2].contains("#3(agy:pid=4242 [FENCED: job #42])"),
            "fenced_job_id must be shown in text resource status: {}",
            lines[2]
        );
        assert!(
            lines[3].contains("#4(agy:pid=4242 [FENCED: job #99: container still running])"),
            "both fenced_job_id and fence_reason must be shown: {}",
            lines[3]
        );
    }
}
