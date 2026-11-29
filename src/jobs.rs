use crate::artifact;
use crate::config::{sanitize_tmux_name, Workspace};
use crate::db::{self, log_event};
use crate::mail;
use crate::models::{now_iso, JobRecord};
use crate::proc_util::{ancestor_pids, is_process_alive, signal_process_group};
use crate::resource;
use crate::tmux::shell_quote;
use anyhow::{bail, Context, Result};
use chrono::Utc;
use rusqlite::{params, Connection, OptionalExtension};
use serde::Serialize;
use std::collections::{HashMap, HashSet};
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicI32, Ordering};
use std::thread;
use std::time::{Duration, Instant};

const JOB_SELECT_COLS: &str = "id, name, unit_name, host, peer_id, item_id, workdir, locks_json, command,
                brief_path, log_path, exit_file, status, exit_code, pid, notify_master,
                started_at, finished_at, last_checked_at, exec_mode, ticket_seq, remote_phase, cancel_requested";

static REMOTE_RECEIVED_SIGNAL: AtomicI32 = AtomicI32::new(0);

extern "C" fn handle_remote_signal(sig: libc::c_int) {
    REMOTE_RECEIVED_SIGNAL.store(sig, Ordering::SeqCst);
}

fn install_remote_signal_handlers() {
    REMOTE_RECEIVED_SIGNAL.store(0, Ordering::SeqCst);
    unsafe {
        // Ignore SIGPIPE so cleanup & lease reconciliation never abort if stdout/stderr pipe closes
        libc::signal(libc::SIGPIPE, libc::SIG_IGN);
        let mut sa: libc::sigaction = std::mem::zeroed();
        sa.sa_sigaction = handle_remote_signal as *const () as usize;
        libc::sigemptyset(&mut sa.sa_mask);
        sa.sa_flags = 0;
        libc::sigaction(libc::SIGTERM, &sa, std::ptr::null_mut());
        libc::sigaction(libc::SIGINT, &sa, std::ptr::null_mut());
        libc::sigaction(libc::SIGHUP, &sa, std::ptr::null_mut());
    }
}

struct ImmediateTx<'a> {
    conn: &'a Connection,
    committed: bool,
}

impl<'a> ImmediateTx<'a> {
    fn begin(conn: &'a Connection) -> Result<Self> {
        conn.execute_batch("BEGIN IMMEDIATE")?;
        Ok(Self {
            conn,
            committed: false,
        })
    }

    fn commit(mut self) -> Result<()> {
        self.conn.execute_batch("COMMIT")?;
        self.committed = true;
        Ok(())
    }
}

impl Drop for ImmediateTx<'_> {
    fn drop(&mut self) {
        if !self.committed {
            let _ = self.conn.execute_batch("ROLLBACK");
        }
    }
}

#[derive(Debug, Clone)]
pub struct RunJobArgs {
    pub name: String,
    pub peer_id: Option<String>,
    pub host: Option<String>,
    pub item_id: Option<i64>,
    pub workdir: Option<PathBuf>,
    pub locks: Vec<String>,
    pub exclusive: bool,
    pub max_run: Option<u64>,
    pub brief_path: Option<String>,
    pub notify_master: bool,
    pub command: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct RemoteExecArgs {
    pub job_id: i64,
    pub host: String,
    pub unit_base: String,
    pub workdir: String,
    pub expected_db: PathBuf,
    pub exclusive: bool,
    pub stop_grace_secs: u64,
    pub command: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RemoteUnitCheck {
    ConfirmedEnded { active_state: String },
    StillActive { active_state: String },
    Unknown { reason: String },
}

#[derive(Debug, Clone)]
enum LocalUnitState {
    Active { pid: Option<i64> },
    Failed { code: Option<i64> },
    Inactive { code: Option<i64> },
    NotFound,
    Unknown,
}

#[derive(Debug, Clone, Serialize)]
pub struct PruneJobsReport {
    pub reset_failed_units: Vec<String>,
    pub host: String,
}

/// Resolve the persisted execution mode for a job record.
/// Pre-R2 legacy rows (where `exec_mode == ""`) with non-local hosts classify as `"remote_direct"`
/// so previously launched unlocked/legacy remote jobs are never retroactively treated as fenced.
pub fn effective_exec_mode(job: &JobRecord) -> &'static str {
    match job.exec_mode.as_str() {
        "local" => "local",
        "remote_supervised" => "remote_supervised",
        "remote_direct" => "remote_direct",
        _ => {
            if job.host == "local" {
                "local"
            } else {
                "remote_direct"
            }
        }
    }
}

fn is_locally_supervised(job: &JobRecord) -> bool {
    matches!(effective_exec_mode(job), "local" | "remote_supervised")
}

fn resolve_local_exit_path(ws: &Workspace, job: &JobRecord) -> Option<PathBuf> {
    if !is_locally_supervised(job) || job.exit_file.is_empty() {
        return None;
    }
    Some(if Path::new(&job.exit_file).is_absolute() {
        PathBuf::from(&job.exit_file)
    } else {
        ws.work_dir.join(&job.exit_file)
    })
}

fn resolve_peerswarm_exe() -> String {
    if let Ok(explicit) = std::env::var("PEERSWARM_BIN") {
        let trimmed = explicit.trim();
        if !trimmed.is_empty() {
            return trimmed.to_string();
        }
    }
    std::env::current_exe()
        .map(|p| p.display().to_string())
        .unwrap_or_else(|_| "peerswarm".to_string())
}

fn systemd_user_available() -> bool {
    Command::new("systemctl")
        .args(["--user", "is-system-running"])
        .output()
        .map(|o| {
            let s = String::from_utf8_lossy(&o.stdout);
            let t = s.trim();
            t == "running" || t == "degraded"
        })
        .unwrap_or(false)
}

fn sanitize_unit_slug(s: &str) -> String {
    let clean: String = s
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '-'
            }
        })
        .collect();
    clean.trim_matches('-').to_string()
}

fn mark_launch_failed(conn: &Connection, job_id: i64, is_remote_sup: bool) {
    let now = now_iso();
    let phase = if is_remote_sup {
        Some("terminal")
    } else {
        None
    };
    let _ = conn.execute(
        "UPDATE jobs
            SET status = 'failed',
                exit_code = 1,
                remote_phase = COALESCE(?1, remote_phase),
                finished_at = COALESCE(finished_at, ?2),
                last_checked_at = ?2
          WHERE id = ?3",
        params![phase, now, job_id],
    );
}

/// Launch a crash-proof detached background job (using `systemd-run --user --collect` in its own
/// cgroup slice, locally or over SSH on a cluster host), capturing logs & exit status in SQLite
/// and alerting the owning peer (and optionally master) on failure.
pub fn run_job(ws: &Workspace, conn: &Connection, args: RunJobArgs) -> Result<JobRecord> {
    if args.command.is_empty() {
        bail!("job command cannot be empty");
    }
    let slug = sanitize_unit_slug(&args.name);
    if slug.is_empty() {
        bail!("job --name must contain alphanumeric characters");
    }
    let host = args
        .host
        .as_deref()
        .map(str::trim)
        .filter(|h| !h.is_empty() && *h != "local" && *h != "localhost")
        .map(str::to_string)
        .unwrap_or_else(|| "local".to_string());
    let is_local = host == "local";

    let has_nonempty_locks = args.locks.iter().any(|l| !l.trim().is_empty());
    if args.exclusive && !has_nonempty_locks {
        bail!("--exclusive requires at least one lock via --locks");
    }

    let canonical_locks = if has_nonempty_locks {
        ws.canonicalize_resources(&args.locks)?
    } else {
        Vec::new()
    };

    let exec_mode = if is_local {
        "local"
    } else if !canonical_locks.is_empty() {
        "remote_supervised"
    } else {
        "remote_direct"
    };
    let is_remote_supervised = exec_mode == "remote_supervised";
    let use_local_supervisor = exec_mode != "remote_direct";

    let workdir = args
        .workdir
        .clone()
        .unwrap_or_else(|| {
            if is_local {
                std::env::current_dir().unwrap_or_else(|_| ws.repo_root.clone())
            } else {
                PathBuf::from(".")
            }
        })
        .display()
        .to_string();

    let stamp = Utc::now().format("%Y%m%d-%H%M%S");
    let proj_slug = sanitize_tmux_name(&ws.config.project.name);
    let unit_base = format!("peerswarm-{proj_slug}-{slug}-{stamp}");
    let unit_name = format!("{unit_base}.service");

    let (today, log_full, exit_full, runner_full, log_rel, exit_rel, initial_remote_phase) =
        if use_local_supervisor {
            let today = artifact::today_dir(ws)?;
            let log_full = today.join(format!("job-{slug}-{stamp}.log"));
            let exit_full = today.join(format!("job-{slug}-{stamp}.exit"));
            let runner_full = today.join(format!("job-{slug}-{stamp}.sh"));
            let log_rel = log_full
                .strip_prefix(&ws.work_dir)
                .unwrap_or(&log_full)
                .display()
                .to_string();
            let exit_rel = exit_full
                .strip_prefix(&ws.work_dir)
                .unwrap_or(&exit_full)
                .display()
                .to_string();
            let phase = if is_remote_supervised {
                Some("starting")
            } else {
                None
            };
            (
                Some(today),
                Some(log_full),
                Some(exit_full),
                Some(runner_full),
                log_rel,
                exit_rel,
                phase,
            )
        } else {
            let remote_log = format!("{host}:/tmp/{unit_base}.log");
            let remote_exit = format!("{host}:/tmp/{unit_base}.exit");
            (None, None, None, None, remote_log, remote_exit, None)
        };

    let cmd_str = args
        .command
        .iter()
        .map(|a| shell_quote(a))
        .collect::<Vec<_>>()
        .join(" ");
    let locks_json = serde_json::to_string(&canonical_locks)?;
    let started_at = now_iso();

    // Insert job record with exact exec_mode, paths, and initial phase before launching.
    conn.execute(
        "INSERT INTO jobs
            (name, unit_name, host, peer_id, item_id, workdir, locks_json, command,
             brief_path, log_path, exit_file, status, notify_master, started_at, last_checked_at,
             exec_mode, ticket_seq, remote_phase, cancel_requested)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, 'running', ?12, ?13, ?13, ?14, NULL, ?15, 0)",
        params![
            slug,
            unit_name,
            host,
            args.peer_id,
            args.item_id,
            workdir,
            locks_json,
            cmd_str,
            args.brief_path,
            log_rel,
            exit_rel,
            if args.notify_master { 1 } else { 0 },
            started_at,
            exec_mode,
            initial_remote_phase,
        ],
    )?;
    let job_id = conn.last_insert_rowid();

    let ps_exe = resolve_peerswarm_exe();

    if use_local_supervisor {
        let today = today.unwrap();
        let log_full = log_full.unwrap();
        let exit_full = exit_full.unwrap();
        let runner_full = runner_full.unwrap();

        let base_exec = if is_local {
            cmd_str.clone()
        } else {
            // Remote durable job with coordinator locks: run inside a local supervisor wrapped in
            // `peerswarm resource exec` so ZERO SSH calls happen before the coordinator lease is
            // granted, and the ticket is durably fenced in SQLite until authoritative remote
            // termination is confirmed.
            let remote_stop_grace = configured_remote_stop_grace_secs();
            let mut inner = vec![
                shell_quote(&ps_exe),
                "--root".to_string(),
                shell_quote(&ws.repo_root.display().to_string()),
                "job".to_string(),
                "_remote-exec".to_string(),
                "--job-id".to_string(),
                job_id.to_string(),
                "--host".to_string(),
                shell_quote(&host),
                "--unit".to_string(),
                shell_quote(&unit_base),
                "--workdir".to_string(),
                shell_quote(&workdir),
                "--expected-db".to_string(),
                shell_quote(&ws.db_path.display().to_string()),
                "--stop-grace".to_string(),
                remote_stop_grace.to_string(),
            ];
            if args.exclusive {
                inner.push("--exclusive".to_string());
            }
            inner.push("--".to_string());
            inner.push(cmd_str.clone());
            inner.join(" ")
        };

        let mut exec_line = base_exec.clone();
        if !canonical_locks.is_empty() {
            let mut r_args = vec![
                shell_quote(&ps_exe),
                "--root".to_string(),
                shell_quote(&ws.repo_root.display().to_string()),
                "resource".to_string(),
                "exec".to_string(),
                "--locks".to_string(),
                shell_quote(&canonical_locks.join(",")),
            ];
            if args.exclusive {
                r_args.push("--exclusive".to_string());
            }
            if let Some(mr) = args.max_run {
                r_args.push("--max-run".to_string());
                r_args.push(mr.to_string());
            }
            if let Some(ref peer) = args.peer_id {
                r_args.push("--owner".to_string());
                r_args.push(shell_quote(peer));
            }
            r_args.push("--".to_string());
            r_args.push(base_exec);
            exec_line = r_args.join(" ");
        }

        let local_workdir = if is_local {
            workdir.clone()
        } else {
            ws.repo_root.display().to_string()
        };

        // Clean wrapper script:
        // - Propagates PEERSWARM_ROOT, PEERSWARM_STATE_DIR, PEERSWARM_CACHES, PEERSWARM_PEER
        // - Preserves journald + local log file visibility via `tee` that ignores TERM/INT/HUP
        //   (immune to KillMode=control-group SIGPIPE) and flushes deterministically on exit
        // - Quotes all diagnostic fields safely via printf
        // - Traps TERM/INT/HUP so `peerswarm resource exec` / `_remote-exec` completes cleanup
        let script = format!(
            r#"#!/usr/bin/env bash
set -uo pipefail
export PEERSWARM_ROOT={root}
export PEERSWARM_STATE_DIR={state_dir}
export PEERSWARM_CACHES={caches}
{peer_export}
mkdir -p {log_dir}
exec > >(trap '' TERM INT HUP; exec tee -a {log_file}) 2>&1
TEE_PID=$!
printf '[peerswarm-job #%s %s] started %s host=%s workdir=%s\n' {job_id} {unit_q} "$(date -Is)" {host_q} {wd_q}
CHILD_PID=""
SIGNALED=0
on_signal() {{
    SIGNALED=1
    if [ -n "$CHILD_PID" ]; then
        kill -TERM "$CHILD_PID" 2>/dev/null || true
    fi
}}
trap 'on_signal' TERM INT HUP
if [ "$SIGNALED" -eq 1 ]; then
    STATUS=143
    printf '[peerswarm-job #%s %s] stopped before launch %s exit=%s\n' {job_id} {unit_q} "$(date -Is)" "$STATUS"
    exec 1>&- 2>&-
    wait "$TEE_PID" 2>/dev/null || true
    printf '%s\n' "$STATUS" > {exit_file}.tmp && mv {exit_file}.tmp {exit_file}
    {ps_exe} --root {root} job _finish {job_id} --exit-code "$STATUS" >/dev/null 2>&1 || true
    exit "$STATUS"
fi
set +e
{exec_line} &
CHILD_PID=$!
if [ "$SIGNALED" -eq 1 ]; then
    kill -TERM "$CHILD_PID" 2>/dev/null || true
fi
STATUS=0
while true; do
    SIGNALED=0
    wait "$CHILD_PID"
    RC=$?
    if [ "$SIGNALED" -eq 1 ] && kill -0 "$CHILD_PID" 2>/dev/null; then
        continue
    fi
    STATUS=$RC
    break
done
set -e
printf '[peerswarm-job #%s %s] finished %s exit=%s\n' {job_id} {unit_q} "$(date -Is)" "$STATUS"
exec 1>&- 2>&-
wait "$TEE_PID" 2>/dev/null || true
printf '%s\n' "$STATUS" > {exit_file}.tmp && mv {exit_file}.tmp {exit_file}
{ps_exe} --root {root} job _finish {job_id} --exit-code "$STATUS" >/dev/null 2>&1 || true
exit "$STATUS"
"#,
            root = shell_quote(&ws.repo_root.display().to_string()),
            state_dir = shell_quote(&ws.state_dir.display().to_string()),
            caches = shell_quote(&ws.caches_dir.display().to_string()),
            peer_export = args
                .peer_id
                .as_deref()
                .map(|p| format!("export PEERSWARM_PEER={}", shell_quote(p)))
                .unwrap_or_default(),
            log_dir = shell_quote(&today.display().to_string()),
            log_file = shell_quote(&log_full.display().to_string()),
            exit_file = shell_quote(&exit_full.display().to_string()),
            job_id = job_id,
            unit_q = shell_quote(&unit_name),
            host_q = shell_quote(&host),
            wd_q = shell_quote(&workdir),
            exec_line = exec_line,
            ps_exe = shell_quote(&ps_exe),
        );

        if let Err(err) = std::fs::write(&runner_full, script) {
            mark_launch_failed(conn, job_id, is_remote_supervised);
            return Err(err).with_context(|| {
                format!("failed writing runner script {}", runner_full.display())
            });
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if let Err(err) =
                std::fs::set_permissions(&runner_full, std::fs::Permissions::from_mode(0o755))
            {
                mark_launch_failed(conn, job_id, is_remote_supervised);
                return Err(err).with_context(|| {
                    format!("failed chmod +x runner script {}", runner_full.display())
                });
            }
        }

        let path_env =
            std::env::var("PATH").unwrap_or_else(|_| "/usr/local/bin:/usr/bin:/bin".into());
        let home_env = std::env::var("HOME").unwrap_or_else(|_| "/root".into());
        let state_dir_env = ws.state_dir.display().to_string();
        let unit_desc = if is_local {
            format!("PeerSwarm job #{job_id}: {slug}")
        } else {
            format!("PeerSwarm remote job #{job_id} ({host}): {slug}")
        };

        let launched_pid: Option<i64> = if systemd_user_available() {
            let out = match Command::new("systemd-run")
                .args([
                    "--user",
                    "--unit",
                    &unit_base,
                    "--collect",
                    "--expand-environment=no",
                    "--property=KillMode=control-group",
                    "--property=TimeoutStopSec=90s",
                    &format!("--setenv=PATH={path_env}"),
                    &format!("--setenv=HOME={home_env}"),
                    &format!("--setenv=PEERSWARM_STATE_DIR={state_dir_env}"),
                    &format!("--working-directory={local_workdir}"),
                    "--description",
                    &unit_desc,
                    runner_full.to_str().unwrap_or(""),
                ])
                .output()
            {
                Ok(o) => o,
                Err(err) => {
                    mark_launch_failed(conn, job_id, is_remote_supervised);
                    return Err(err).context("failed invoking systemd-run --user");
                }
            };
            if !out.status.success() {
                let err = String::from_utf8_lossy(&out.stderr);
                mark_launch_failed(conn, job_id, is_remote_supervised);
                bail!("systemd-run --user failed for {unit_name}: {}", err.trim());
            }
            query_local_systemd_pid(&unit_name)
        } else {
            // Fallback when systemd user manager is unavailable (e.g., minimal container/CI)
            let child = match Command::new("setsid")
                .arg(&runner_full)
                .current_dir(&local_workdir)
                .env("PEERSWARM_STATE_DIR", &state_dir_env)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
            {
                Ok(c) => c,
                Err(err) => {
                    mark_launch_failed(conn, job_id, is_remote_supervised);
                    return Err(err).context("failed spawning detached fallback job");
                }
            };
            Some(child.id() as i64)
        };

        conn.execute(
            "UPDATE jobs SET pid = COALESCE(?1, pid) WHERE id = ?2",
            params![launched_pid, job_id],
        )?;
        if is_remote_supervised {
            // Only advance `starting` -> `queued` (never regress if supervisor already moved past `queued`).
            conn.execute(
                "UPDATE jobs SET remote_phase = 'queued', last_checked_at = ?1 WHERE id = ?2 AND remote_phase = 'starting'",
                params![now_iso(), job_id],
            )?;
        }
    } else {
        // Unlocked remote SSH detached systemd-run --user launch
        let remote_cmd = build_remote_unit_command(&workdir, &unit_base, &cmd_str, false, 90);
        let out = match Command::new("ssh")
            .args([
                "-n",
                "-o",
                "BatchMode=yes",
                "-o",
                "ConnectTimeout=10",
                &host,
                &remote_cmd,
            ])
            .stdin(Stdio::null())
            .output()
        {
            Ok(o) => o,
            Err(err) => {
                mark_launch_failed(conn, job_id, false);
                return Err(err).with_context(|| format!("failed launching remote job on {host}"));
            }
        };
        if !out.status.success() {
            mark_launch_failed(conn, job_id, false);
            bail!(
                "remote systemd-run on {host} failed: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            );
        }
    }

    log_event(
        conn,
        "job.start",
        args.peer_id.as_deref().unwrap_or("operator"),
        &format!("Started durable job #{job_id} '{slug}' ({unit_name} on {host})"),
        Some(&serde_json::json!({
            "job_id": job_id,
            "name": slug,
            "unit_name": unit_name,
            "host": host,
            "exec_mode": exec_mode,
            "locks": canonical_locks,
            "item_id": args.item_id,
        })),
    )?;

    get_job(conn, job_id)
}

/// Build the remote shell command that launches `systemd-run --user` on the target host.
fn build_remote_unit_command(
    workdir: &str,
    unit_base: &str,
    cmd_str: &str,
    wait_pipe: bool,
    stop_timeout_secs: u64,
) -> String {
    let remote_log = format!("/tmp/{unit_base}.log");
    let remote_exit = format!("/tmp/{unit_base}.exit");
    let wait_flags = if wait_pipe { "--wait --pipe " } else { "" };
    let body = format!(
        "set +e; ( {cmd} ) 2>&1 | tee -a {rlog}; ST=${{PIPESTATUS[0]}}; printf '%s\\n' \"$ST\" > {rexit}.tmp && mv {rexit}.tmp {rexit}; exit \"$ST\"",
        cmd = cmd_str,
        rlog = shell_quote(&remote_log),
        rexit = shell_quote(&remote_exit),
    );
    format!(
        "mkdir -p /tmp && cd {wd} && systemd-run --user --unit={unit} --collect {wait_flags}--expand-environment=no --property=KillMode=control-group --property=TimeoutStopSec={stop_to}s --setenv=PATH=\"$PATH\" --setenv=HOME=\"$HOME\" --working-directory=\"$PWD\" -- /usr/bin/env bash -lc {body}",
        wd = shell_quote(workdir),
        unit = shell_quote(unit_base),
        wait_flags = wait_flags,
        stop_to = stop_timeout_secs,
        body = shell_quote(&body),
    )
}

fn paths_match(a: &Path, b: &Path) -> bool {
    match (a.canonicalize(), b.canonicalize()) {
        (Ok(ca), Ok(cb)) => ca == cb,
        _ => a == b,
    }
}

enum FenceTransition {
    CanceledBeforeDispatch,
    Fenced { ticket_seq: i64 },
}

/// Atomically verify DB identity, held ticket ownership/allocations, and serialize cancellation
/// against remote dispatch. If canceled before dispatch, returns `CanceledBeforeDispatch` without
/// fencing so `resource exec` releases immediately with ZERO SSH calls. Otherwise atomically sets
/// `resource_tickets.fenced_job_id = job_id` and `jobs.ticket_seq, remote_phase = 'dispatching'`.
fn validate_and_fence_remote_dispatch(
    ws: &Workspace,
    conn: &Connection,
    args: &RemoteExecArgs,
) -> Result<FenceTransition> {
    let ticket_raw = std::env::var("PEERSWARM_RESOURCE_TICKET")
        .context("_remote-exec requires PEERSWARM_RESOURCE_TICKET from an active `peerswarm resource exec` lease")?;
    let ticket_seq: i64 = ticket_raw
        .trim()
        .parse()
        .with_context(|| format!("invalid PEERSWARM_RESOURCE_TICKET '{}'", ticket_raw))?;

    let expected_unit = format!("{}.service", args.unit_base);
    let ancestors: HashSet<(i64, i64)> = ancestor_pids(std::process::id() as i64).into_iter().collect();

    let tx = ImmediateTx::begin(conn)?;
    let job = get_job(conn, args.job_id)?;
    if effective_exec_mode(&job) != "remote_supervised" {
        bail!(
            "refusing _remote-exec for job #{}: exec_mode is '{}', expected 'remote_supervised'",
            job.id,
            effective_exec_mode(&job)
        );
    }
    if job.host != args.host || job.unit_name != expected_unit {
        bail!(
            "refusing _remote-exec for job #{}: expected host='{}' unit='{}', got host='{}' unit='{}'",
            job.id,
            job.host,
            job.unit_name,
            args.host,
            expected_unit
        );
    }
    let required_locks: Vec<String> = serde_json::from_str(&job.locks_json)
        .with_context(|| format!("invalid locks_json for job #{}", job.id))?;
    if required_locks.is_empty() {
        bail!("refusing _remote-exec for job #{}: no required locks recorded", job.id);
    }

    // Validate live held ticket, ancestor ownership, fencing exclusivity, and slot allocations.
    let ticket_row: Option<(String, i64, i64, i64, Option<i64>)> = conn
        .query_row(
            "SELECT state, pid, pid_start_ticks, exclusive, fenced_job_id
               FROM resource_tickets
              WHERE seq = ?1",
            params![ticket_seq],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        )
        .optional()?;
    let Some((t_state, t_pid, t_ticks, t_excl_i, t_fenced)) = ticket_row else {
        bail!("refusing _remote-exec: resource ticket #{ticket_seq} not found");
    };
    if t_state != "held" {
        bail!(
            "refusing _remote-exec: resource ticket #{ticket_seq} is in state '{t_state}', expected 'held'"
        );
    }
    if !ancestors.contains(&(t_pid, t_ticks)) {
        bail!(
            "refusing _remote-exec: ticket #{ticket_seq} belongs to PID {t_pid} which is not a live ancestor of this process"
        );
    }
    if let Some(other_job) = t_fenced {
        if other_job != job.id {
            bail!(
                "refusing _remote-exec: ticket #{ticket_seq} is already fenced to job #{other_job}"
            );
        }
    }
    let t_exclusive = t_excl_i != 0;
    if args.exclusive && !t_exclusive {
        bail!(
            "refusing _remote-exec: job #{} requires exclusive hold but ticket #{ticket_seq} is non-exclusive",
            job.id
        );
    }

    let mut alloc_counts: HashMap<String, usize> = HashMap::new();
    {
        let mut stmt = conn.prepare(
            "SELECT resource, COUNT(*) FROM resource_allocations WHERE ticket_seq = ?1 GROUP BY resource",
        )?;
        let rows = stmt.query_map(params![ticket_seq], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)? as usize))
        })?;
        for row in rows {
            let (res, cnt) = row?;
            alloc_counts.insert(res, cnt);
        }
    }
    for req in &required_locks {
        let held_cnt = alloc_counts.get(req).copied().unwrap_or(0);
        let needed = if args.exclusive {
            ws.resource_capacity(req)
        } else {
            1
        };
        if held_cnt < needed {
            bail!(
                "refusing _remote-exec: ticket #{ticket_seq} holds {held_cnt} slot(s) on '{req}', requires {needed}"
            );
        }
    }

    // Atomic cancel check BEFORE fencing or spawning SSH!
    let canceled = job.cancel_requested
        || job.status != "running"
        || matches!(
            job.remote_phase.as_deref(),
            Some("stopping") | Some("terminal")
        )
        || REMOTE_RECEIVED_SIGNAL.load(Ordering::SeqCst) != 0;
    if canceled {
        let now = now_iso();
        conn.execute(
            "UPDATE jobs
                SET status = CASE WHEN status = 'running' THEN 'stopped' ELSE status END,
                    remote_phase = 'terminal',
                    finished_at = COALESCE(finished_at, ?1),
                    last_checked_at = ?1
              WHERE id = ?2",
            params![now, job.id],
        )?;
        tx.commit()?;
        return Ok(FenceTransition::CanceledBeforeDispatch);
    }

    // Atomically fence the held ticket and record dispatch intent BEFORE spawning SSH.
    let now = now_iso();
    conn.execute(
        "UPDATE resource_tickets SET fenced_job_id = ?1 WHERE seq = ?2 AND state = 'held'",
        params![job.id, ticket_seq],
    )?;
    conn.execute(
        "UPDATE jobs
            SET ticket_seq = ?1,
                remote_phase = 'dispatching',
                last_checked_at = ?2
          WHERE id = ?3",
        params![ticket_seq, now, job.id],
    )?;
    tx.commit()?;
    Ok(FenceTransition::Fenced { ticket_seq })
}

fn mark_remote_reconciling(conn: &Connection, job_id: i64, ticket_seq: Option<i64>) {
    if let Ok(tx) = ImmediateTx::begin(conn) {
        let now = now_iso();
        if let Some(seq) = ticket_seq {
            let _ = conn.execute(
                "UPDATE resource_tickets SET release_by_epoch = NULL WHERE seq = ?1",
                params![seq],
            );
        }
        let _ = conn.execute(
            "UPDATE jobs
                SET remote_phase = CASE WHEN remote_phase = 'terminal' THEN 'terminal' ELSE 'reconciling' END,
                    last_checked_at = ?1
              WHERE id = ?2",
            params![now, job_id],
        );
        let _ = tx.commit();
    }
}

/// Atomically unfence & release the coordinator ticket and mark `remote_phase = 'terminal'`.
/// MUST ONLY be invoked after `RemoteUnitCheck::ConfirmedEnded` (or if `ssh` failed to spawn
/// before any remote dispatch occurred).
fn unfence_and_mark_remote_terminal(
    conn: &Connection,
    job_id: i64,
    ticket_seq: i64,
    terminal_status_and_code: Option<(&str, i64)>,
) -> Result<()> {
    let tx = ImmediateTx::begin(conn)?;
    resource::unfence_and_release_ticket_raw(conn, ticket_seq, job_id)?;
    let now = now_iso();
    if let Some((status, code)) = terminal_status_and_code {
        conn.execute(
            "UPDATE jobs
                SET status = CASE WHEN status = 'running' THEN ?1 ELSE status END,
                    exit_code = COALESCE(exit_code, ?2),
                    remote_phase = 'terminal',
                    finished_at = COALESCE(finished_at, ?3),
                    last_checked_at = ?3
              WHERE id = ?4",
            params![status, code, now, job_id],
        )?;
    } else {
        conn.execute(
            "UPDATE jobs
                SET remote_phase = 'terminal',
                    last_checked_at = ?1
              WHERE id = ?2",
            params![now, job_id],
        )?;
    }
    tx.commit()?;
    Ok(())
}

/// Internal supervisor executed ONLY inside `peerswarm resource exec` (after coordinator lease
/// grant) for remote durable jobs with `--locks`.
///
/// Invariant: Once remote dispatch becomes possible, the coordinator allocation remains durably
/// fenced in SQLite until the remote lifecycle is authoritatively confirmed ended (`ConfirmedEnded`),
/// independently of local process lifetime.
pub fn exec_remote_supervised(ws: &Workspace, args: RemoteExecArgs) -> Result<i32> {
    if args.command.is_empty() {
        bail!("remote job command cannot be empty");
    }
    if !paths_match(&ws.db_path, &args.expected_db) {
        bail!(
            "coordinator DB identity mismatch: supervisor resolved {}, expected {}",
            ws.db_path.display(),
            args.expected_db.display()
        );
    }

    install_remote_signal_handlers();

    let conn = db::open_workspace_db(ws)?;
    let ticket_seq = match validate_and_fence_remote_dispatch(ws, &conn, &args)? {
        FenceTransition::CanceledBeforeDispatch => {
            eprintln!(
                "[peerswarm-remote] job #{} canceled before remote dispatch; exiting with zero SSH calls",
                args.job_id
            );
            return Ok(143);
        }
        FenceTransition::Fenced { ticket_seq } => ticket_seq,
    };

    let unit_name = format!("{}.service", args.unit_base);
    let remote_exit = format!("/tmp/{}.exit", args.unit_base);
    let cmd_str = args
        .command
        .iter()
        .map(|a| shell_quote(a))
        .collect::<Vec<_>>()
        .join(" ");
    let stop_grace = Duration::from_secs(args.stop_grace_secs.max(1));
    // Remote unit TimeoutStopSec sits strictly below our stop_grace so `systemctl --user stop`
    // completes before `peerswarm resource exec` hits its outer stop-grace SIGKILL.
    let remote_stop_timeout = args.stop_grace_secs.saturating_sub(10).clamp(5, 60);
    let remote_cmd = build_remote_unit_command(
        &args.workdir,
        &args.unit_base,
        &cmd_str,
        true,
        remote_stop_timeout,
    );

    println!(
        "[peerswarm-remote] coordinator lease ticket #{ticket_seq} fenced for job #{}; launching {unit_name} on {}",
        args.job_id, args.host
    );

    let mut ssh_cmd = Command::new("ssh");
    ssh_cmd
        .args([
            "-n",
            "-o",
            "BatchMode=yes",
            "-o",
            "ConnectTimeout=10",
            "-o",
            "ServerAliveInterval=15",
            "-o",
            "ServerAliveCountMax=3",
            &args.host,
            &remote_cmd,
        ])
        .stdin(Stdio::null());
    unsafe {
        ssh_cmd.pre_exec(|| {
            libc::setpgid(0, 0);
            Ok(())
        });
    }

    let mut child = match ssh_cmd.spawn() {
        Ok(c) => c,
        Err(err) => {
            // Local `ssh` binary failed to spawn: zero remote dispatch occurred -> safe to unfence & fail.
            let _ = unfence_and_mark_remote_terminal(&conn, args.job_id, ticket_seq, Some(("failed", 1)));
            return Err(err).with_context(|| format!("failed spawning ssh for {}", args.host));
        }
    };
    let ssh_pgid = child.id() as i32;
    let _ = conn.execute(
        "UPDATE jobs SET remote_phase = 'running', last_checked_at = ?1 WHERE id = ?2 AND remote_phase = 'dispatching'",
        params![now_iso(), args.job_id],
    );

    loop {
        let sig = REMOTE_RECEIVED_SIGNAL.load(Ordering::SeqCst);
        if sig != 0 {
            return handle_remote_signal_stop(
                &conn,
                args.job_id,
                ticket_seq,
                &args.host,
                &unit_name,
                Some((&mut child, ssh_pgid)),
                sig,
                stop_grace,
            );
        }

        let waited = match child.try_wait() {
            Ok(w) => w,
            Err(err) => {
                // Post-dispatch child-wait error: route through lease-preserving reconciliation!
                eprintln!(
                    "[peerswarm-remote] wait error on ssh child for job #{}: {err}; keeping ticket #{ticket_seq} fenced for reconciliation",
                    args.job_id
                );
                mark_remote_reconciling(&conn, args.job_id, Some(ticket_seq));
                return Err(err).context("failed waiting on remote ssh child");
            }
        };

        if let Some(status) = waited {
            let post_sig = REMOTE_RECEIVED_SIGNAL.load(Ordering::SeqCst);
            if post_sig != 0 {
                return handle_remote_signal_stop(
                    &conn,
                    args.job_id,
                    ticket_seq,
                    &args.host,
                    &unit_name,
                    None,
                    post_sig,
                    stop_grace,
                );
            }

            match status.code() {
                None => {
                    // Local ssh was terminated by a signal (e.g. systemd KillMode=control-group
                    // delivered SIGTERM to ssh microseconds before our handler ran). Wait briefly
                    // for our signal to settle; launch child is already reaped, now stop & verify.
                    thread::sleep(Duration::from_millis(50));
                    let sig_eff = {
                        let s = REMOTE_RECEIVED_SIGNAL.load(Ordering::SeqCst);
                        if s != 0 {
                            s
                        } else {
                            status.signal().unwrap_or(libc::SIGTERM)
                        }
                    };
                    return handle_remote_signal_stop(
                        &conn,
                        args.job_id,
                        ticket_seq,
                        &args.host,
                        &unit_name,
                        None,
                        sig_eff,
                        stop_grace,
                    );
                }
                Some(255) => {
                    // SSH transport error / disconnect: hold the fenced allocation until remote
                    // termination is authoritatively confirmed.
                    eprintln!(
                        "[peerswarm-remote] ssh exited 255 for {unit_name} on {}; verifying remote unit termination before unfencing ticket #{ticket_seq}",
                        args.host
                    );
                    return resolve_remote_after_ssh_exit(
                        &conn,
                        args.job_id,
                        ticket_seq,
                        &args.host,
                        &unit_name,
                        &remote_exit,
                        None,
                        stop_grace,
                    );
                }
                Some(code) => {
                    // Always require an authoritative ConfirmedEnded observation before unfencing!
                    return resolve_remote_after_ssh_exit(
                        &conn,
                        args.job_id,
                        ticket_seq,
                        &args.host,
                        &unit_name,
                        &remote_exit,
                        Some(code),
                        stop_grace,
                    );
                }
            }
        }

        thread::sleep(Duration::from_millis(100));
    }
}

#[allow(clippy::too_many_arguments)]
fn handle_remote_signal_stop(
    conn: &Connection,
    job_id: i64,
    ticket_seq: i64,
    host: &str,
    unit_name: &str,
    in_flight_ssh: Option<(&mut Child, i32)>,
    sig: i32,
    stop_grace: Duration,
) -> Result<i32> {
    eprintln!(
        "[peerswarm-remote] received signal {sig}; resolving launch ssh and stopping remote unit {unit_name} on {host} before unfencing ticket #{ticket_seq}"
    );
    let _ = conn.execute(
        "UPDATE jobs SET remote_phase = 'stopping', last_checked_at = ?1 WHERE id = ?2 AND remote_phase != 'terminal'",
        params![now_iso(), job_id],
    );

    // Close launch-vs-stop race: terminate and reap the in-flight launch SSH child BEFORE
    // issuing remote stop / accepting a terminal absence observation!
    if let Some((child, pgid)) = in_flight_ssh {
        terminate_child_pgid(child, pgid, Duration::from_secs(3));
    }

    match stop_and_verify_remote_unit(host, unit_name, stop_grace) {
        RemoteUnitCheck::ConfirmedEnded { active_state } => {
            eprintln!(
                "[peerswarm-remote] confirmed remote unit {unit_name} on {host} ended ({active_state}); unfencing ticket #{ticket_seq}"
            );
            let cancel_req: bool = conn
                .query_row(
                    "SELECT cancel_requested FROM jobs WHERE id = ?1",
                    params![job_id],
                    |r| r.get::<_, i64>(0),
                )
                .map(|v| v != 0)
                .unwrap_or(false);
            let term = cancel_req.then_some(("stopped", (128 + sig) as i64));
            unfence_and_mark_remote_terminal(conn, job_id, ticket_seq, term)?;
            Ok(128 + sig)
        }
        other => {
            eprintln!(
                "[peerswarm-remote] WARNING: remote unit {unit_name} on {host} NOT confirmed ended ({other:?}); keeping ticket #{ticket_seq} FENCED for reconciliation"
            );
            mark_remote_reconciling(conn, job_id, Some(ticket_seq));
            Ok(128 + sig)
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn resolve_remote_after_ssh_exit(
    conn: &Connection,
    job_id: i64,
    ticket_seq: i64,
    host: &str,
    unit_name: &str,
    remote_exit: &str,
    observed_ssh_code: Option<i32>,
    stop_grace: Duration,
) -> Result<i32> {
    let check_deadline = Instant::now() + Duration::from_secs(15);
    let initial = query_remote_unit_authoritative(host, unit_name, check_deadline);
    match initial {
        RemoteUnitCheck::ConfirmedEnded { active_state } => {
            let final_code = match observed_ssh_code {
                Some(c) => c,
                None => read_remote_exit_code(host, remote_exit, Instant::now() + Duration::from_secs(8))
                    .unwrap_or(if active_state == "failed" { 1 } else { 255 }),
            };
            unfence_and_mark_remote_terminal(conn, job_id, ticket_seq, None)?;
            Ok(final_code)
        }
        RemoteUnitCheck::StillActive { .. } => {
            // Remote unit is still running despite SSH exiting! Keep holding & polling until ended.
            let (check, exit_opt) =
                wait_remote_unit_until_ended(host, unit_name, remote_exit, stop_grace);
            match check {
                RemoteUnitCheck::ConfirmedEnded { active_state } => {
                    let sig = REMOTE_RECEIVED_SIGNAL.load(Ordering::SeqCst);
                    let final_code = if sig != 0 {
                        128 + sig
                    } else {
                        exit_opt
                            .or(observed_ssh_code)
                            .unwrap_or(if active_state == "failed" { 1 } else { 255 })
                    };
                    let cancel_req: bool = conn
                        .query_row(
                            "SELECT cancel_requested FROM jobs WHERE id = ?1",
                            params![job_id],
                            |r| r.get::<_, i64>(0),
                        )
                        .map(|v| v != 0)
                        .unwrap_or(false);
                    let term = (sig != 0 && cancel_req).then_some(("stopped", final_code as i64));
                    unfence_and_mark_remote_terminal(conn, job_id, ticket_seq, term)?;
                    Ok(final_code)
                }
                other => {
                    eprintln!(
                        "[peerswarm-remote] WARNING: remote unit {unit_name} on {host} unresolved ({other:?}); keeping ticket #{ticket_seq} FENCED for reconciliation"
                    );
                    mark_remote_reconciling(conn, job_id, Some(ticket_seq));
                    Ok(observed_ssh_code.filter(|&c| c != 0).unwrap_or(255))
                }
            }
        }
        RemoteUnitCheck::Unknown { reason } => {
            if observed_ssh_code.is_none() {
                // Initial disconnect probe failed -> retry boundedly in case of brief transient blip
                let (check, exit_opt) =
                    wait_remote_unit_until_ended(host, unit_name, remote_exit, stop_grace);
                if let RemoteUnitCheck::ConfirmedEnded { active_state } = check {
                    let sig = REMOTE_RECEIVED_SIGNAL.load(Ordering::SeqCst);
                    let final_code = if sig != 0 {
                        128 + sig
                    } else {
                        exit_opt.unwrap_or(if active_state == "failed" { 1 } else { 255 })
                    };
                    unfence_and_mark_remote_terminal(conn, job_id, ticket_seq, None)?;
                    return Ok(final_code);
                }
            }
            eprintln!(
                "[peerswarm-remote] WARNING: authoritative remote check failed for {unit_name} on {host} ({reason}); keeping ticket #{ticket_seq} FENCED for reconciliation"
            );
            mark_remote_reconciling(conn, job_id, Some(ticket_seq));
            Ok(observed_ssh_code.filter(|&c| c != 0).unwrap_or(75))
        }
    }
}

fn terminate_child_pgid(child: &mut Child, pgid: i32, timeout: Duration) {
    signal_process_group(pgid, libc::SIGTERM);
    let _ = child.kill();
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Ok(Some(_)) = child.try_wait() {
            return;
        }
        thread::sleep(Duration::from_millis(50));
    }
    signal_process_group(pgid, libc::SIGKILL);
    let _ = child.kill();
    let _ = child.wait();
}

fn run_ssh_bounded(host: &str, remote_cmd: &str, deadline: Instant) -> Option<std::process::Output> {
    if Instant::now() >= deadline {
        return None;
    }
    let remaining_secs = deadline
        .saturating_duration_since(Instant::now())
        .as_secs()
        .clamp(1, 10);
    let connect_timeout = format!("ConnectTimeout={remaining_secs}");
    let mut cmd = Command::new("ssh");
    cmd.args([
        "-n",
        "-o",
        "BatchMode=yes",
        "-o",
        &connect_timeout,
        host,
        remote_cmd,
    ])
    .stdin(Stdio::null())
    .stdout(Stdio::piped())
    .stderr(Stdio::piped());
    unsafe {
        cmd.pre_exec(|| {
            libc::setpgid(0, 0);
            Ok(())
        });
    }
    let mut child = cmd.spawn().ok()?;
    let pgid = child.id() as i32;
    loop {
        match child.try_wait() {
            Ok(Some(_)) => return child.wait_with_output().ok(),
            Ok(None) => {}
            Err(_) => return None,
        }
        if Instant::now() >= deadline {
            signal_process_group(pgid, libc::SIGTERM);
            thread::sleep(Duration::from_millis(100));
            signal_process_group(pgid, libc::SIGKILL);
            let _ = child.kill();
            let _ = child.wait();
            return None;
        }
        thread::sleep(Duration::from_millis(50));
    }
}

fn parse_systemctl_show_properties(stdout: &str) -> HashMap<String, String> {
    let mut map = HashMap::new();
    for line in stdout.lines() {
        if let Some((k, v)) = line.split_once('=') {
            let key = k.trim();
            let val = v.trim();
            if !key.is_empty() && !val.is_empty() {
                map.insert(key.to_string(), val.to_string());
            }
        }
    }
    map
}

/// Authoritative remote systemd unit query.
/// NEVER suppresses `systemctl` errors: returns `ConfirmedEnded` ONLY when `ssh` exits 0 AND
/// `systemctl --user show` exits 0 AND reports either `LoadState=not-found` (with `ActiveState`
/// absent or `inactive`) OR a non-empty `LoadState` with `ActiveState` in `inactive|failed`.
pub fn query_remote_unit_authoritative(
    host: &str,
    unit_name: &str,
    deadline: Instant,
) -> RemoteUnitCheck {
    let show_cmd = format!(
        "systemctl --user show -p LoadState -p ActiveState -p SubState -- {}",
        shell_quote(unit_name)
    );
    let Some(out) = run_ssh_bounded(host, &show_cmd, deadline) else {
        return RemoteUnitCheck::Unknown {
            reason: format!("ssh query timed out or failed to spawn for {unit_name} on {host}"),
        };
    };
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
        return RemoteUnitCheck::Unknown {
            reason: format!(
                "remote systemctl show exited {:?}{}",
                out.status.code(),
                if stderr.is_empty() {
                    String::new()
                } else {
                    format!(": {stderr}")
                }
            ),
        };
    }
    let stdout = String::from_utf8_lossy(&out.stdout);
    let props = parse_systemctl_show_properties(&stdout);
    let Some(load_state) = props.get("LoadState").map(String::as_str) else {
        return RemoteUnitCheck::Unknown {
            reason: format!("remote systemctl show returned no LoadState (stdout={:?})", stdout.trim()),
        };
    };
    let active_state = props.get("ActiveState").map(String::as_str);

    if load_state == "not-found" {
        return match active_state {
            None | Some("inactive") => RemoteUnitCheck::ConfirmedEnded {
                active_state: "not-found".to_string(),
            },
            Some(other) => RemoteUnitCheck::Unknown {
                reason: format!("LoadState=not-found with unexpected ActiveState={other}"),
            },
        };
    }

    match active_state {
        Some("inactive") | Some("failed") => RemoteUnitCheck::ConfirmedEnded {
            active_state: active_state.unwrap().to_string(),
        },
        Some(s @ ("active" | "activating" | "reloading" | "deactivating")) => {
            RemoteUnitCheck::StillActive {
                active_state: s.to_string(),
            }
        }
        Some(other) => RemoteUnitCheck::Unknown {
            reason: format!("unexpected ActiveState={other} (LoadState={load_state})"),
        },
        None => RemoteUnitCheck::Unknown {
            reason: format!("remote systemctl show returned LoadState={load_state} without ActiveState"),
        },
    }
}

/// Read remote exit file ONLY as exit-code evidence AFTER `ConfirmedEnded`.
fn read_remote_exit_code(host: &str, remote_exit: &str, deadline: Instant) -> Option<i32> {
    if remote_exit.is_empty() {
        return None;
    }
    let cmd = format!("cat {}", shell_quote(remote_exit));
    let out = run_ssh_bounded(host, &cmd, deadline)?;
    if !out.status.success() {
        return None;
    }
    String::from_utf8_lossy(&out.stdout).trim().parse::<i32>().ok()
}

fn configured_remote_stop_grace_secs() -> u64 {
    std::env::var("PEERSWARM_REMOTE_STOP_GRACE_SECS")
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .filter(|&v| v > 0)
        .unwrap_or(70)
}

/// Issue `systemctl --user stop <unit_name>` on `<host>` (without suppressing errors) and verify
/// via authoritative `systemctl --user show` that the remote unit has ended.
pub fn stop_and_verify_remote_unit(
    host: &str,
    unit_name: &str,
    timeout: Duration,
) -> RemoteUnitCheck {
    let deadline = Instant::now() + timeout;
    let stop_cmd = format!("systemctl --user stop -- {}", shell_quote(unit_name));
    let stop_out = run_ssh_bounded(host, &stop_cmd, deadline);
    let stop_err_note = match &stop_out {
        None => Some("stop command timed out or failed to spawn".to_string()),
        Some(o) if !o.status.success() => Some(format!(
            "stop exited {:?}: {}",
            o.status.code(),
            String::from_utf8_lossy(&o.stderr).trim()
        )),
        Some(_) => None,
    };

    let mut last_check = RemoteUnitCheck::Unknown {
        reason: stop_err_note
            .clone()
            .unwrap_or_else(|| "verification deadline expired".to_string()),
    };
    let mut consecutive_unknown = 0usize;

    while Instant::now() < deadline {
        let check = query_remote_unit_authoritative(host, unit_name, deadline);
        match &check {
            RemoteUnitCheck::ConfirmedEnded { .. } => return check,
            RemoteUnitCheck::StillActive { active_state } => {
                consecutive_unknown = 0;
                if matches!(active_state.as_str(), "active" | "activating") {
                    let _ = run_ssh_bounded(host, &stop_cmd, deadline);
                }
                last_check = check;
            }
            RemoteUnitCheck::Unknown { .. } => {
                consecutive_unknown += 1;
                last_check = check;
                if consecutive_unknown >= 4 {
                    return last_check;
                }
            }
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            break;
        }
        thread::sleep(remaining.min(Duration::from_millis(250)));
    }
    last_check
}

/// Poll remote unit state until authoritatively confirmed ended, honoring local signals cleanly.
/// If host remains unreachable after bounded probes, returns `Unknown` (caller MUST keep ticket fenced!).
fn wait_remote_unit_until_ended(
    host: &str,
    unit_name: &str,
    remote_exit: &str,
    stop_grace: Duration,
) -> (RemoteUnitCheck, Option<i32>) {
    let mut consecutive_unknown = 0usize;

    loop {
        let sig = REMOTE_RECEIVED_SIGNAL.load(Ordering::SeqCst);
        if sig != 0 {
            let check = stop_and_verify_remote_unit(host, unit_name, stop_grace);
            return (check, None);
        }

        let probe_deadline = Instant::now() + Duration::from_secs(10);
        match query_remote_unit_authoritative(host, unit_name, probe_deadline) {
            RemoteUnitCheck::ConfirmedEnded { active_state } => {
                let code =
                    read_remote_exit_code(host, remote_exit, Instant::now() + Duration::from_secs(8));
                return (RemoteUnitCheck::ConfirmedEnded { active_state }, code);
            }
            RemoteUnitCheck::StillActive { .. } => {
                consecutive_unknown = 0;
            }
            RemoteUnitCheck::Unknown { reason } => {
                consecutive_unknown += 1;
                if consecutive_unknown >= 4 {
                    return (RemoteUnitCheck::Unknown { reason }, None);
                }
            }
        }

        for _ in 0..5 {
            let sig = REMOTE_RECEIVED_SIGNAL.load(Ordering::SeqCst);
            if sig != 0 {
                let check = stop_and_verify_remote_unit(host, unit_name, stop_grace);
                return (check, None);
            }
            thread::sleep(Duration::from_millis(100));
        }
    }
}

/// Adopt an externally started systemd user unit into the PeerSwarm job registry.
pub fn adopt_job(
    conn: &Connection,
    unit_name: &str,
    name: Option<&str>,
    host: Option<&str>,
    peer_id: Option<&str>,
    item_id: Option<i64>,
    log_path: Option<&str>,
    workdir: Option<&str>,
) -> Result<JobRecord> {
    let unit = if unit_name.ends_with(".service") {
        unit_name.to_string()
    } else {
        format!("{unit_name}.service")
    };
    let short = name
        .map(str::to_string)
        .unwrap_or_else(|| unit.trim_end_matches(".service").to_string());
    let host_s = host.unwrap_or("local").to_string();
    let exec_mode = if host_s == "local" {
        "local"
    } else {
        "remote_direct"
    };
    let now = now_iso();
    conn.execute(
        "INSERT INTO jobs
            (name, unit_name, host, peer_id, item_id, workdir, locks_json, command,
             log_path, exit_file, status, started_at, last_checked_at, exec_mode)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, '[]', '(adopted systemd unit)', ?7, '', 'running', ?8, ?8, ?9)
         ON CONFLICT(unit_name) DO UPDATE SET
           peer_id = COALESCE(excluded.peer_id, jobs.peer_id),
           item_id = COALESCE(excluded.item_id, jobs.item_id),
           last_checked_at = excluded.last_checked_at",
        params![
            short,
            unit,
            host_s,
            peer_id,
            item_id,
            workdir.unwrap_or("."),
            log_path.unwrap_or(""),
            now,
            exec_mode,
        ],
    )?;
    let id: i64 = conn.query_row(
        "SELECT id FROM jobs WHERE unit_name = ?1",
        params![unit],
        |r| r.get(0),
    )?;
    log_event(
        conn,
        "job.adopt",
        peer_id.unwrap_or("operator"),
        &format!("Adopted systemd unit {unit} on {host_s} as job #{id}"),
        None,
    )?;
    get_job(conn, id)
}

fn emit_job_terminal_notifications(
    ws: &Workspace,
    conn: &Connection,
    rec: &JobRecord,
    status: &str,
    exit_code: i64,
) -> Result<()> {
    log_event(
        conn,
        match status {
            "succeeded" => "job.succeeded",
            "stopped" => "job.stopped",
            _ => "job.failed",
        },
        rec.peer_id.as_deref().unwrap_or("operator"),
        &format!(
            "Job #{} '{}' {} (exit={})",
            rec.id, rec.name, status, exit_code
        ),
        Some(&serde_json::json!({
            "job_id": rec.id,
            "name": rec.name,
            "host": rec.host,
            "exit_code": exit_code,
            "status": status,
            "log_path": rec.log_path,
        })),
    )?;

    // Silent failures MUST wake their owner (and master if requested) so GPUs never sit idle!
    if status == "failed" {
        let recipient = rec
            .peer_id
            .as_deref()
            .unwrap_or(&ws.config.project.master);
        let subj = format!(
            "Durable job #{} '{}' FAILED (exit={exit_code})",
            rec.id, rec.name
        );
        let body = format!(
            "Detached job #{} (`{}` on `{}`) exited with code {}.\nWorkdir: {}\nLog: {}\nRun `peerswarm job logs {}` to inspect.",
            rec.id, rec.name, rec.host, exit_code, rec.workdir, rec.log_path, rec.id
        );
        let _ = mail::send_mail(
            ws,
            conn,
            mail::SendMailInput {
                from_peer: "operator",
                to_target: recipient,
                kind: "alert",
                priority: "high",
                subject: &subj,
                body: &body,
                item_id: rec.item_id,
                tier_hint: None,
                thread_id: None,
                artifact_path: if rec.log_path.starts_with("data/") {
                    Some(rec.log_path.as_str())
                } else {
                    None
                },
                allow_nudge: true,
            },
        );
        if rec.notify_master && recipient != ws.config.project.master {
            let _ = mail::send_mail(
                ws,
                conn,
                mail::SendMailInput {
                    from_peer: recipient,
                    to_target: "master",
                    kind: "alert",
                    priority: "high",
                    subject: &subj,
                    body: &body,
                    item_id: rec.item_id,
                    tier_hint: None,
                    thread_id: None,
                    artifact_path: None,
                    allow_nudge: true,
                },
            );
        }
    }
    Ok(())
}

/// Callback executed by the job runner script upon completion; updates status and alerts on failure!
/// For `remote_supervised` jobs, refuses to mark terminal unless `remote_phase` is `'terminal'`
/// (authoritatively confirmed ended) OR dispatch never occurred (`starting`/`queued` without ticket).
pub fn mark_job_finished(
    ws: &Workspace,
    conn: &Connection,
    job_id: i64,
    exit_code: i64,
) -> Result<JobRecord> {
    let tx = ImmediateTx::begin(conn)?;
    let rec = get_job(conn, job_id)?;
    if rec.status != "running" {
        if rec.exit_code.is_none() {
            let _ = conn.execute(
                "UPDATE jobs SET exit_code = ?1, last_checked_at = ?2 WHERE id = ?3",
                params![exit_code, now_iso(), job_id],
            );
        }
        tx.commit()?;
        return get_job(conn, job_id);
    }

    if effective_exec_mode(&rec) == "remote_supervised" {
        match rec.remote_phase.as_deref() {
            Some("terminal") => {
                // Authoritatively confirmed ended and unfenced -> safe to record terminal status.
            }
            Some("starting") | Some("queued") if rec.ticket_seq.is_none() => {
                // Never dispatched remotely (e.g., lock wait timeout or canceled before grant).
                conn.execute(
                    "UPDATE jobs SET remote_phase = 'terminal' WHERE id = ?1",
                    params![job_id],
                )?;
            }
            _ => {
                // Remote dispatch occurred and termination is NOT confirmed ended!
                // Keep non-terminal (`running` / `reconciling`) and keep ticket fenced.
                let now = now_iso();
                if let Some(seq) = rec.ticket_seq {
                    let _ = conn.execute(
                        "UPDATE resource_tickets SET release_by_epoch = NULL WHERE seq = ?1",
                        params![seq],
                    );
                }
                conn.execute(
                    "UPDATE jobs SET remote_phase = 'reconciling', last_checked_at = ?1 WHERE id = ?2",
                    params![now, job_id],
                )?;
                tx.commit()?;
                return get_job(conn, job_id);
            }
        }
    }

    let status = if rec.cancel_requested {
        "stopped"
    } else if exit_code == 0 {
        "succeeded"
    } else {
        "failed"
    };
    let now = now_iso();
    conn.execute(
        "UPDATE jobs SET status = ?1, exit_code = ?2, finished_at = COALESCE(finished_at, ?3), last_checked_at = ?3 WHERE id = ?4",
        params![status, exit_code, now, job_id],
    )?;
    tx.commit()?;

    emit_job_terminal_notifications(ws, conn, &rec, status, exit_code)?;
    get_job(conn, job_id)
}

/// Reconcile a fenced `remote_supervised` job against its remote host.
/// Returns `Ok(true)` if the job transitioned to a terminal state (unfenced & released),
/// `Ok(false)` if remote termination could not be confirmed (remains fenced & non-terminal).
fn reconcile_fenced_remote_job(
    ws: &Workspace,
    conn: &Connection,
    job: &JobRecord,
    deadline: Instant,
) -> Result<bool> {
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return Ok(false);
    }
    let check = if job.cancel_requested {
        stop_and_verify_remote_unit(&job.host, &job.unit_name, remaining)
    } else {
        query_remote_unit_authoritative(&job.host, &job.unit_name, deadline)
    };

    match check {
        RemoteUnitCheck::ConfirmedEnded { active_state } => {
            let unit_base = job.unit_name.trim_end_matches(".service");
            let remote_exit = format!("/tmp/{unit_base}.exit");
            let remote_code = read_remote_exit_code(
                &job.host,
                &remote_exit,
                Instant::now() + Duration::from_secs(5).min(deadline.saturating_duration_since(Instant::now()).max(Duration::from_secs(1))),
            );
            let (status, exit_code): (&str, i64) = if job.cancel_requested {
                ("stopped", remote_code.unwrap_or(143) as i64)
            } else if let Some(code) = remote_code {
                (if code == 0 { "succeeded" } else { "failed" }, code as i64)
            } else {
                // Confirmed ended without remote exit file -> never infer success 0!
                ("failed", if active_state == "failed" { 1 } else { 137 })
            };

            let tx = ImmediateTx::begin(conn)?;
            let cur = get_job(conn, job.id)?;
            if let Some(seq) = cur.ticket_seq {
                resource::unfence_and_release_ticket_raw(conn, seq, cur.id)?;
            }
            let now = now_iso();
            let transitioned = cur.status == "running";
            if transitioned {
                conn.execute(
                    "UPDATE jobs
                        SET status = ?1,
                            exit_code = ?2,
                            remote_phase = 'terminal',
                            finished_at = COALESCE(finished_at, ?3),
                            last_checked_at = ?3
                      WHERE id = ?4",
                    params![status, exit_code, now, cur.id],
                )?;
            } else {
                conn.execute(
                    "UPDATE jobs SET remote_phase = 'terminal', last_checked_at = ?1 WHERE id = ?2",
                    params![now, cur.id],
                )?;
            }
            tx.commit()?;

            if transitioned {
                emit_job_terminal_notifications(ws, conn, &cur, status, exit_code)?;
            }
            Ok(true)
        }
        RemoteUnitCheck::StillActive { .. } | RemoteUnitCheck::Unknown { .. } => {
            mark_remote_reconciling(conn, job.id, job.ticket_seq);
            Ok(false)
        }
    }
}

fn is_local_supervisor_alive(job: &JobRecord) -> Option<bool> {
    if systemd_user_available() {
        match query_local_systemd_state(&job.unit_name) {
            LocalUnitState::Active { .. } => Some(true),
            LocalUnitState::Failed { .. } | LocalUnitState::Inactive { .. } | LocalUnitState::NotFound => Some(false),
            LocalUnitState::Unknown => None,
        }
    } else if let Some(pid) = job.pid {
        Some(is_process_alive(pid, 0))
    } else {
        None
    }
}

/// Refresh a single durable job's live status, respecting an optional overall deadline for remote
/// SSH probes. Returns `Ok(true)` if the job transitioned to a terminal state.
pub fn refresh_single_job(
    ws: &Workspace,
    conn: &Connection,
    job_id: i64,
    probe_remotes: bool,
    deadline: Option<Instant>,
) -> Result<bool> {
    let job = get_job(conn, job_id)?;
    if job.status != "running" {
        return Ok(false);
    }
    let now = now_iso();
    match effective_exec_mode(&job) {
        "local" => {
            // 1. Check exit file first (most reliable even after systemd `--collect` unloads unit)
            if let Some(exit_p) = resolve_local_exit_path(ws, &job) {
                if let Ok(raw) = std::fs::read_to_string(&exit_p) {
                    if let Ok(code) = raw.trim().parse::<i64>() {
                        let _ = mark_job_finished(ws, conn, job.id, code);
                        return Ok(true);
                    }
                }
            }
            // 2. Check systemd user unit state (authoritative — never treat query failure as exit 0)
            if systemd_user_available() {
                match query_local_systemd_state(&job.unit_name) {
                    LocalUnitState::Active { pid } => {
                        let _ = conn.execute(
                            "UPDATE jobs SET pid = COALESCE(?1, pid), last_checked_at = ?2 WHERE id = ?3",
                            params![pid, now, job.id],
                        );
                    }
                    LocalUnitState::Failed { code } => {
                        let _ = mark_job_finished(ws, conn, job.id, code.unwrap_or(1));
                        return Ok(true);
                    }
                    LocalUnitState::Inactive { code } => {
                        let _ = mark_job_finished(ws, conn, job.id, code.unwrap_or(0));
                        return Ok(true);
                    }
                    LocalUnitState::NotFound => {
                        // Re-check exit file once in case it landed right as `--collect` unloaded the unit
                        if let Some(exit_p) = resolve_local_exit_path(ws, &job) {
                            if let Ok(raw) = std::fs::read_to_string(&exit_p) {
                                if let Ok(code) = raw.trim().parse::<i64>() {
                                    let _ = mark_job_finished(ws, conn, job.id, code);
                                    return Ok(true);
                                }
                            }
                        }
                        if job.pid.is_some() {
                            let _ = mark_job_finished(ws, conn, job.id, 0);
                            return Ok(true);
                        }
                    }
                    LocalUnitState::Unknown => {
                        // Query error -> do NOT infer completion!
                    }
                }
            } else if let Some(pid) = job.pid {
                if !is_process_alive(pid, 0) {
                    if let Some(exit_p) = resolve_local_exit_path(ws, &job) {
                        if let Ok(raw) = std::fs::read_to_string(&exit_p) {
                            if let Ok(code) = raw.trim().parse::<i64>() {
                                let _ = mark_job_finished(ws, conn, job.id, code);
                                return Ok(true);
                            }
                        }
                    }
                    let _ = mark_job_finished(ws, conn, job.id, 0);
                    return Ok(true);
                }
            }
            Ok(false)
        }
        "remote_supervised" => {
            match job.remote_phase.as_deref() {
                Some("starting") => {
                    // Still inside `run_job` launch window — never reap prematurely!
                    Ok(false)
                }
                Some("terminal") => {
                    // Remote end already confirmed & unfenced; read exit code and finalize
                    let code = resolve_local_exit_path(ws, &job)
                        .and_then(|p| std::fs::read_to_string(p).ok())
                        .and_then(|raw| raw.trim().parse::<i64>().ok())
                        .or(job.exit_code)
                        .unwrap_or(if job.cancel_requested { 143 } else { 1 });
                    let _ = mark_job_finished(ws, conn, job.id, code);
                    Ok(true)
                }
                Some("queued") => {
                    // Remote dispatch has NOT occurred yet. Check local exit file first.
                    if let Some(exit_p) = resolve_local_exit_path(ws, &job) {
                        if let Ok(raw) = std::fs::read_to_string(&exit_p) {
                            if let Ok(code) = raw.trim().parse::<i64>() {
                                let after = mark_job_finished(ws, conn, job.id, code)?;
                                return Ok(after.status != "running");
                            }
                        }
                    }
                    match is_local_supervisor_alive(&job) {
                        Some(true) | None => {
                            let _ = conn.execute(
                                "UPDATE jobs SET last_checked_at = ?1 WHERE id = ?2",
                                params![now, job.id],
                            );
                            Ok(false)
                        }
                        Some(false) => {
                            // Supervisor died while still queued; re-read inside tx to avoid racing dispatch.
                            let code = resolve_local_exit_path(ws, &job)
                                .and_then(|p| std::fs::read_to_string(p).ok())
                                .and_then(|raw| raw.trim().parse::<i64>().ok())
                                .unwrap_or(if job.cancel_requested { 143 } else { 137 });
                            let after = mark_job_finished(ws, conn, job.id, code)?;
                            Ok(after.status != "running")
                        }
                    }
                }
                _ => {
                    // Phase is `dispatching` | `running` | `stopping` | `reconciling`:
                    // Remote dispatch has occurred and ticket is durably fenced!
                    let alive = is_local_supervisor_alive(&job);
                    if alive == Some(true)
                        && matches!(
                            job.remote_phase.as_deref(),
                            Some("dispatching") | Some("running")
                        )
                    {
                        let _ = conn.execute(
                            "UPDATE jobs SET last_checked_at = ?1 WHERE id = ?2",
                            params![now, job.id],
                        );
                        return Ok(false);
                    }
                    // Supervisor is gone (or job is already `reconciling`/`stopping`):
                    // NEVER infer success from dead local supervisor!
                    if alive == Some(false) {
                        mark_remote_reconciling(conn, job.id, job.ticket_seq);
                    }
                    if probe_remotes {
                        let dl = deadline.unwrap_or_else(|| Instant::now() + Duration::from_secs(12));
                        let refreshed = get_job(conn, job.id)?;
                        if refreshed.status != "running" {
                            return Ok(false);
                        }
                        return reconcile_fenced_remote_job(ws, conn, &refreshed, dl);
                    }
                    Ok(false)
                }
            }
        }
        _ => {
            // `remote_direct` (unlocked or legacy remote job)
            if !probe_remotes {
                return Ok(false);
            }
            let dl = deadline.unwrap_or_else(|| Instant::now() + Duration::from_secs(10));
            match query_remote_unit_authoritative(&job.host, &job.unit_name, dl) {
                RemoteUnitCheck::ConfirmedEnded { active_state } => {
                    let remote_exit = job.exit_file.split_once(':').map(|(_, p)| p).unwrap_or("");
                    let code = read_remote_exit_code(
                        &job.host,
                        remote_exit,
                        Instant::now() + Duration::from_secs(5).min(dl.saturating_duration_since(Instant::now()).max(Duration::from_secs(1))),
                    )
                    .map(|c| c as i64)
                    .unwrap_or(if active_state == "failed" { 1 } else { 0 });
                    let _ = mark_job_finished(ws, conn, job.id, code);
                    Ok(true)
                }
                RemoteUnitCheck::StillActive { .. } => {
                    let _ = conn.execute(
                        "UPDATE jobs SET last_checked_at = ?1 WHERE id = ?2",
                        params![now, job.id],
                    );
                    Ok(false)
                }
                RemoteUnitCheck::Unknown { .. } => Ok(false),
            }
        }
    }
}

/// Sync live status for all currently running durable jobs (locally via systemd/.exit/PID;
/// optionally over SSH for remote hosts and fenced jobs needing reconciliation).
pub fn refresh_running_jobs(ws: &Workspace, conn: &Connection, probe_remotes: bool) -> Result<usize> {
    let running = list_jobs_raw(conn, false, None, None)?;
    let mut updated = 0usize;
    for job in running {
        if job.status != "running" {
            continue;
        }
        let dl = Some(Instant::now() + Duration::from_secs(12));
        if refresh_single_job(ws, conn, job.id, probe_remotes, dl)? {
            updated += 1;
        }
    }
    Ok(updated)
}

pub fn list_jobs(
    ws: &Workspace,
    conn: &Connection,
    include_finished: bool,
    peer_filter: Option<&str>,
    host_filter: Option<&str>,
    probe_remotes: bool,
) -> Result<Vec<JobRecord>> {
    let _ = refresh_running_jobs(ws, conn, probe_remotes);
    list_jobs_raw(conn, include_finished, peer_filter, host_filter)
}

pub fn list_jobs_raw(
    conn: &Connection,
    include_finished: bool,
    peer_filter: Option<&str>,
    host_filter: Option<&str>,
) -> Result<Vec<JobRecord>> {
    let mut clauses = Vec::new();
    let mut vals: Vec<rusqlite::types::Value> = Vec::new();
    if !include_finished {
        clauses.push("status = 'running'".to_string());
    }
    if let Some(p) = peer_filter {
        clauses.push(format!("peer_id = ?{}", vals.len() + 1));
        vals.push(rusqlite::types::Value::Text(p.to_string()));
    }
    if let Some(h) = host_filter {
        clauses.push(format!("host = ?{}", vals.len() + 1));
        vals.push(rusqlite::types::Value::Text(h.to_string()));
    }
    let where_sql = if clauses.is_empty() {
        String::new()
    } else {
        format!("WHERE {}", clauses.join(" AND "))
    };
    let sql = format!(
        "SELECT {JOB_SELECT_COLS}
         FROM jobs {where_sql}
         ORDER BY CASE WHEN status = 'running' THEN 0 ELSE 1 END, id DESC
         LIMIT 100"
    );
    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt.query_map(rusqlite::params_from_iter(vals), map_job)?;
    let mut out = Vec::new();
    for r in rows {
        out.push(r?);
    }
    Ok(out)
}

pub fn resolve_job(conn: &Connection, target: &str) -> Result<JobRecord> {
    if let Ok(id) = target.parse::<i64>() {
        return get_job(conn, id);
    }
    let sql = format!(
        "SELECT {JOB_SELECT_COLS}
         FROM jobs WHERE unit_name = ?1 OR name = ?1 ORDER BY id DESC LIMIT 1"
    );
    conn.query_row(&sql, params![target], map_job)
        .optional()?
        .ok_or_else(|| anyhow::anyhow!("job '{}' not found", target))
}

pub fn get_job(conn: &Connection, id: i64) -> Result<JobRecord> {
    let sql = format!("SELECT {JOB_SELECT_COLS} FROM jobs WHERE id = ?1");
    conn.query_row(&sql, params![id], map_job)
        .optional()?
        .ok_or_else(|| anyhow::anyhow!("job #{id} not found"))
}

pub fn read_job_logs(ws: &Workspace, conn: &Connection, target: &str, lines: usize) -> Result<String> {
    let job = resolve_job(conn, target)?;
    if is_locally_supervised(&job) {
        if !job.log_path.is_empty() {
            let p = if job.log_path.starts_with('/') {
                PathBuf::from(&job.log_path)
            } else {
                ws.work_dir.join(&job.log_path)
            };
            if let Ok(content) = std::fs::read_to_string(&p) {
                let all: Vec<&str> = content.lines().collect();
                let start = all.len().saturating_sub(lines);
                return Ok(all[start..].join("\n"));
            }
        }
        // Fallback to journalctl --user
        let out = Command::new("journalctl")
            .args(["--user", "-u", &job.unit_name, "-n", &lines.to_string(), "--no-pager"])
            .output()?;
        Ok(String::from_utf8_lossy(&out.stdout).to_string())
    } else {
        let remote_path = job
            .log_path
            .split_once(':')
            .map(|(_, p)| p)
            .unwrap_or("");
        let cmd = if !remote_path.is_empty() {
            format!(
                "tail -n {lines} {} 2>/dev/null || journalctl --user -u {} -n {lines} --no-pager",
                shell_quote(remote_path),
                shell_quote(&job.unit_name)
            )
        } else {
            format!(
                "journalctl --user -u {} -n {lines} --no-pager",
                shell_quote(&job.unit_name)
            )
        };
        let out = Command::new("ssh")
            .args(["-n", "-o", "BatchMode=yes", "-o", "ConnectTimeout=8", &job.host, &cmd])
            .stdin(Stdio::null())
            .output()?;
        Ok(String::from_utf8_lossy(&out.stdout).to_string())
    }
}

fn stop_local_supervisor_unit(job: &JobRecord) -> Result<()> {
    if systemd_user_available() {
        let out = Command::new("systemctl")
            .args(["--user", "stop", &job.unit_name])
            .output()
            .context("failed invoking systemctl --user stop")?;
        if !out.status.success() {
            // Check whether unit is actually still active vs already collected/not-found
            match query_local_systemd_state(&job.unit_name) {
                LocalUnitState::NotFound
                | LocalUnitState::Inactive { .. }
                | LocalUnitState::Failed { .. } => return Ok(()),
                _ => {
                    bail!(
                        "systemctl --user stop {} failed: {}",
                        job.unit_name,
                        String::from_utf8_lossy(&out.stderr).trim()
                    );
                }
            }
        }
        Ok(())
    } else if let Some(pid) = job.pid {
        signal_process_group(pid as i32, libc::SIGTERM);
        unsafe {
            libc::kill(pid as i32, libc::SIGTERM);
        }
        let deadline = Instant::now() + Duration::from_secs(90);
        while Instant::now() < deadline && is_process_alive(pid, 0) {
            thread::sleep(Duration::from_millis(100));
        }
        if is_process_alive(pid, 0) {
            bail!(
                "local supervisor PID {pid} for {} did not exit within 90s",
                job.unit_name
            );
        }
        Ok(())
    } else {
        Ok(())
    }
}

enum StopPlan {
    StopQueuedRemote { job: JobRecord },
    StopDispatchedRemote { job: JobRecord },
    StopLocal { job: JobRecord },
    StopDirectRemote { job: JobRecord },
}

/// Gracefully stop a durable job via `systemctl --user stop` (honoring 90s teardown grace; never `kill -9`).
/// Idempotent: preserves historical terminal statuses (`succeeded`, `failed`, `stopped`).
/// For fenced remote jobs, propagates an error and keeps the lease fenced if remote termination
/// cannot be authoritatively confirmed.
pub fn stop_job(ws: &Workspace, conn: &Connection, target: &str) -> Result<JobRecord> {
    let plan = {
        let tx = ImmediateTx::begin(conn)?;
        let job = resolve_job(conn, target)?;
        if job.status != "running" {
            tx.commit()?;
            return Ok(job);
        }
        let now = now_iso();
        let p = match effective_exec_mode(&job) {
            "remote_supervised" => {
                if matches!(
                    job.remote_phase.as_deref(),
                    Some("starting") | Some("queued")
                ) {
                    // Atomically cancel BEFORE remote dispatch -> guaranteed zero-SSH!
                    conn.execute(
                        "UPDATE jobs
                            SET cancel_requested = 1,
                                remote_phase = 'terminal',
                                status = 'stopped',
                                finished_at = COALESCE(finished_at, ?1),
                                last_checked_at = ?1
                          WHERE id = ?2",
                        params![now, job.id],
                    )?;
                    StopPlan::StopQueuedRemote { job }
                } else {
                    // Remote dispatch already happened -> keep status='running' until remote stop is confirmed!
                    conn.execute(
                        "UPDATE jobs
                            SET cancel_requested = 1,
                                remote_phase = 'stopping',
                                last_checked_at = ?1
                          WHERE id = ?2",
                        params![now, job.id],
                    )?;
                    StopPlan::StopDispatchedRemote { job }
                }
            }
            "local" => {
                conn.execute(
                    "UPDATE jobs SET cancel_requested = 1, last_checked_at = ?1 WHERE id = ?2",
                    params![now, job.id],
                )?;
                StopPlan::StopLocal { job }
            }
            _ => {
                conn.execute(
                    "UPDATE jobs SET cancel_requested = 1, last_checked_at = ?1 WHERE id = ?2",
                    params![now, job.id],
                )?;
                StopPlan::StopDirectRemote { job }
            }
        };
        tx.commit()?;
        p
    };

    let remote_stop_grace = Duration::from_secs(configured_remote_stop_grace_secs());
    match plan {
        StopPlan::StopQueuedRemote { job } => {
            // Stop local supervisor (releases queued resource ticket cleanly; zero SSH calls).
            let _ = stop_local_supervisor_unit(&job);
            log_event(
                conn,
                "job.stop",
                "operator",
                &format!(
                    "Stopped queued remote job #{} '{}' ({}) before dispatch",
                    job.id, job.name, job.unit_name
                ),
                None,
            )?;
            get_job(conn, job.id)
        }
        StopPlan::StopDispatchedRemote { job } => {
            // First stop local supervisor (triggers `_remote-exec` signal handler -> remote stop + unfence).
            let _ = stop_local_supervisor_unit(&job);

            // Check whether supervisor already confirmed remote termination & unfenced the ticket.
            let cur = get_job(conn, job.id)?;
            if cur.status != "running" && cur.remote_phase.as_deref() == Some("terminal") {
                log_event(
                    conn,
                    "job.stop",
                    "operator",
                    &format!(
                        "Stopped durable remote job #{} '{}' ({})",
                        cur.id, cur.name, cur.unit_name
                    ),
                    None,
                )?;
                return Ok(cur);
            }

            // Supervisor exited without confirming remote termination (or had died earlier via SIGKILL):
            // explicitly reconcile & stop on remote host before allowing ticket release.
            let reconciled = reconcile_fenced_remote_job(
                ws,
                conn,
                &cur,
                Instant::now() + remote_stop_grace,
            )?;
            if !reconciled {
                bail!(
                    "failed to confirm termination of remote unit {} on {} for job #{}; coordinator resource lease remains fenced for reconciliation",
                    cur.unit_name,
                    cur.host,
                    cur.id
                );
            }
            let after = get_job(conn, job.id)?;
            log_event(
                conn,
                "job.stop",
                "operator",
                &format!(
                    "Stopped durable remote job #{} '{}' ({})",
                    after.id, after.name, after.unit_name
                ),
                None,
            )?;
            Ok(after)
        }
        StopPlan::StopLocal { job } => {
            stop_local_supervisor_unit(&job)?;
            let now = now_iso();
            conn.execute(
                "UPDATE jobs
                    SET status = CASE WHEN status = 'running' THEN 'stopped' ELSE status END,
                        finished_at = COALESCE(finished_at, ?1),
                        last_checked_at = ?1
                  WHERE id = ?2",
                params![now, job.id],
            )?;
            log_event(
                conn,
                "job.stop",
                "operator",
                &format!("Stopped durable job #{} '{}' ({})", job.id, job.name, job.unit_name),
                None,
            )?;
            get_job(conn, job.id)
        }
        StopPlan::StopDirectRemote { job } => {
            match stop_and_verify_remote_unit(&job.host, &job.unit_name, remote_stop_grace) {
                RemoteUnitCheck::ConfirmedEnded { .. } => {
                    let now = now_iso();
                    conn.execute(
                        "UPDATE jobs
                            SET status = CASE WHEN status = 'running' THEN 'stopped' ELSE status END,
                                finished_at = COALESCE(finished_at, ?1),
                                last_checked_at = ?1
                          WHERE id = ?2",
                        params![now, job.id],
                    )?;
                    log_event(
                        conn,
                        "job.stop",
                        "operator",
                        &format!(
                            "Stopped durable remote job #{} '{}' ({})",
                            job.id, job.name, job.unit_name
                        ),
                        None,
                    )?;
                    get_job(conn, job.id)
                }
                other => {
                    bail!(
                        "failed to confirm termination of remote unit {} on {} for job #{} ({other:?})",
                        job.unit_name,
                        job.host,
                        job.id
                    );
                }
            }
        }
    }
}

/// Block with zero LLM tokens until a durable job finishes (or timeout expires -> exit 124).
/// Probes ONLY the target job within the overall `timeout_secs` deadline.
pub fn wait_job(
    ws: &Workspace,
    conn: &Connection,
    target: &str,
    timeout_secs: u64,
) -> Result<(JobRecord, bool)> {
    let job = resolve_job(conn, target)?;
    let deadline = if timeout_secs == 0 {
        None
    } else {
        Some(Instant::now() + Duration::from_secs(timeout_secs))
    };
    loop {
        let _ = refresh_single_job(ws, conn, job.id, true, deadline);
        let cur = get_job(conn, job.id)?;
        if cur.status != "running" {
            return Ok((cur, false));
        }
        if let Some(dl) = deadline {
            let remaining = dl.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Ok((cur, true));
            }
            thread::sleep(remaining.min(Duration::from_millis(500)));
        } else {
            thread::sleep(Duration::from_millis(500));
        }
    }
}

/// Clean failed systemd user units (`systemctl --user reset-failed`) locally or on a remote host.
pub fn prune_failed_units(host: Option<&str>, prefix_filter: Option<&str>) -> Result<PruneJobsReport> {
    let host_s = host.unwrap_or("local").to_string();
    let list_output = if host_s == "local" {
        Command::new("systemctl")
            .args(["--user", "list-units", "--failed", "--no-legend", "--plain"])
            .output()
            .context("failed listing failed systemd user units")?
    } else {
        Command::new("ssh")
            .args([
                "-n",
                "-o",
                "BatchMode=yes",
                "-o",
                "ConnectTimeout=8",
                &host_s,
                "systemctl --user list-units --failed --no-legend --plain",
            ])
            .stdin(Stdio::null())
            .output()
            .with_context(|| format!("failed listing remote failed units on {host_s}"))?
    };

    let mut matched = Vec::new();
    for line in String::from_utf8_lossy(&list_output.stdout).lines() {
        let unit = line.split_whitespace().next().unwrap_or("").trim();
        if unit.is_empty() {
            continue;
        }
        if let Some(pfx) = prefix_filter {
            if !unit.starts_with(pfx) {
                continue;
            }
        }
        matched.push(unit.to_string());
    }

    for unit in &matched {
        if host_s == "local" {
            let _ = Command::new("systemctl")
                .args(["--user", "reset-failed", unit])
                .status();
        } else {
            let _ = Command::new("ssh")
                .args([
                    "-n",
                    "-o",
                    "BatchMode=yes",
                    "-o",
                    "ConnectTimeout=8",
                    &host_s,
                    &format!("systemctl --user reset-failed {}", shell_quote(unit)),
                ])
                .stdin(Stdio::null())
                .status();
        }
    }

    Ok(PruneJobsReport {
        reset_failed_units: matched,
        host: host_s,
    })
}

fn query_local_systemd_pid(unit_name: &str) -> Option<i64> {
    let out = Command::new("systemctl")
        .args(["--user", "show", "-p", "MainPID", "--value", "--", unit_name])
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let pid = String::from_utf8_lossy(&out.stdout).trim().parse::<i64>().ok()?;
    (pid > 0).then_some(pid)
}

fn query_local_systemd_state(unit_name: &str) -> LocalUnitState {
    let Ok(out) = Command::new("systemctl")
        .args([
            "--user",
            "show",
            "-p",
            "LoadState",
            "-p",
            "ActiveState",
            "-p",
            "MainPID",
            "-p",
            "ExecMainStatus",
            "--",
            unit_name,
        ])
        .output()
    else {
        return LocalUnitState::Unknown;
    };
    if !out.status.success() {
        return LocalUnitState::Unknown;
    }
    let text = String::from_utf8_lossy(&out.stdout);
    let props = parse_systemctl_show_properties(&text);
    let Some(load_state) = props.get("LoadState").map(String::as_str) else {
        return LocalUnitState::Unknown;
    };
    if load_state == "not-found" {
        return LocalUnitState::NotFound;
    }
    let pid = props
        .get("MainPID")
        .and_then(|s| s.parse::<i64>().ok())
        .filter(|&p| p > 0);
    let code = props.get("ExecMainStatus").and_then(|s| s.parse::<i64>().ok());
    match props.get("ActiveState").map(String::as_str) {
        Some("active" | "activating" | "reloading" | "deactivating") => {
            LocalUnitState::Active { pid }
        }
        Some("failed") => LocalUnitState::Failed { code },
        Some("inactive") => LocalUnitState::Inactive { code },
        _ => LocalUnitState::Unknown,
    }
}

fn map_job(r: &rusqlite::Row<'_>) -> rusqlite::Result<JobRecord> {
    Ok(JobRecord {
        id: r.get(0)?,
        name: r.get(1)?,
        unit_name: r.get(2)?,
        host: r.get(3)?,
        peer_id: r.get(4)?,
        item_id: r.get(5)?,
        workdir: r.get(6)?,
        locks_json: r.get(7)?,
        command: r.get(8)?,
        brief_path: r.get(9)?,
        log_path: r.get(10)?,
        exit_file: r.get(11)?,
        status: r.get(12)?,
        exit_code: r.get(13)?,
        pid: r.get(14)?,
        notify_master: r.get::<_, i64>(15)? != 0,
        started_at: r.get(16)?,
        finished_at: r.get(17)?,
        last_checked_at: r.get(18)?,
        exec_mode: r.get::<_, Option<String>>(19)?.unwrap_or_default(),
        ticket_seq: r.get(20)?,
        remote_phase: r.get(21)?,
        cancel_requested: r.get::<_, Option<i64>>(22)?.unwrap_or(0) != 0,
    })
}

pub fn resolve_local_log_path(ws: &Workspace, job: &JobRecord) -> Option<PathBuf> {
    if !is_locally_supervised(job) || job.log_path.is_empty() {
        return None;
    }
    let p = if Path::new(&job.log_path).is_absolute() {
        PathBuf::from(&job.log_path)
    } else {
        ws.work_dir.join(&job.log_path)
    };
    p.is_file().then_some(p)
}
