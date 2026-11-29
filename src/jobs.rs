use crate::artifact;
use crate::config::{sanitize_tmux_name, Workspace};
use crate::db::log_event;
use crate::mail;
use crate::models::{now_iso, JobRecord};
use crate::proc_util::signal_process_group;
use crate::tmux::shell_quote;
use anyhow::{bail, Context, Result};
use chrono::Utc;
use rusqlite::{params, Connection, OptionalExtension};
use serde::Serialize;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicI32, Ordering};
use std::thread;
use std::time::{Duration, Instant};

static REMOTE_RECEIVED_SIGNAL: AtomicI32 = AtomicI32::new(0);

extern "C" fn handle_remote_signal(sig: libc::c_int) {
    REMOTE_RECEIVED_SIGNAL.store(sig, Ordering::SeqCst);
}

fn install_remote_signal_handlers() {
    REMOTE_RECEIVED_SIGNAL.store(0, Ordering::SeqCst);
    unsafe {
        // Ignore SIGPIPE so cleanup & lease release never abort if stdout/stderr pipe closes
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
    pub host: String,
    pub unit_base: String,
    pub workdir: String,
    pub exit_file: PathBuf,
    pub stop_grace_secs: u64,
    pub command: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct PruneJobsReport {
    pub reset_failed_units: Vec<String>,
    pub host: String,
}

fn is_locally_supervised(job: &JobRecord) -> bool {
    if job.host == "local" {
        return true;
    }
    let remote_prefix = format!("{}:", job.host);
    // Direct remote jobs (unlocked or legacy) store `<host>:/tmp/...` in exit_file and have no
    // local supervisor unit. Locally supervised remote jobs (remote jobs with coordinator resource
    // locks) store local coordinator paths (e.g. `data/YYYY-MM-DD/job-...exit`).
    !job.exit_file.is_empty() && !job.exit_file.starts_with(&remote_prefix)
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

fn marker_path(exit_file: &Path, kind: &str) -> PathBuf {
    exit_file.with_extension(kind)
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

    let cmd_str = args
        .command
        .iter()
        .map(|a| shell_quote(a))
        .collect::<Vec<_>>()
        .join(" ");
    let locks_json = serde_json::to_string(&canonical_locks)?;
    let started_at = now_iso();

    // Insert job record first to obtain stable integer ID for callback
    conn.execute(
        "INSERT INTO jobs
            (name, unit_name, host, peer_id, item_id, workdir, locks_json, command,
             brief_path, log_path, exit_file, status, notify_master, started_at, last_checked_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, 'running', ?12, ?13, ?13)",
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
        ],
    )?;
    let job_id = conn.last_insert_rowid();

    let ps_exe = resolve_peerswarm_exe();
    let use_local_supervisor = is_local || !canonical_locks.is_empty();

    if use_local_supervisor {
        let base_exec = if is_local {
            cmd_str.clone()
        } else {
            // Remote durable job with coordinator locks: run inside a local supervisor wrapped in
            // `peerswarm resource exec` so ZERO SSH calls happen before the coordinator lease is
            // granted, and remote unit termination/cancellation is verified before lease release.
            vec![
                shell_quote(&ps_exe),
                "--root".to_string(),
                shell_quote(&ws.repo_root.display().to_string()),
                "job".to_string(),
                "_remote-exec".to_string(),
                "--host".to_string(),
                shell_quote(&host),
                "--unit".to_string(),
                shell_quote(&unit_base),
                "--workdir".to_string(),
                shell_quote(&workdir),
                "--exit-file".to_string(),
                shell_quote(&exit_full.display().to_string()),
                "--".to_string(),
                cmd_str.clone(),
            ]
            .join(" ")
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

        // Clean wrapper script avoids systemd `$VAR` expansion traps, appends directly to the log
        // file (immune to `tee` SIGPIPE under KillMode=control-group), traps TERM/INT/HUP so the
        // child (`peerswarm resource exec` / `_remote-exec`) completes remote cleanup before
        // releasing leases, writes atomic `.exit`, and notifies PeerSwarm on completion/failure.
        let script = format!(
            r#"#!/usr/bin/env bash
set -uo pipefail
export PEERSWARM_ROOT={root}
export PEERSWARM_CACHES={caches}
{peer_export}
mkdir -p {log_dir}
exec >> {log_file} 2>&1
echo "[peerswarm-job #{job_id} {unit}] started $(date -Is) host={host_lbl} workdir={wd_lbl}"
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
    echo "[peerswarm-job #{job_id} {unit}] stopped before launch $(date -Is) exit=$STATUS"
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
echo "[peerswarm-job #{job_id} {unit}] finished $(date -Is) exit=$STATUS"
printf '%s\n' "$STATUS" > {exit_file}.tmp && mv {exit_file}.tmp {exit_file}
{ps_exe} --root {root} job _finish {job_id} --exit-code "$STATUS" >/dev/null 2>&1 || true
exit "$STATUS"
"#,
            root = shell_quote(&ws.repo_root.display().to_string()),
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
            unit = unit_name,
            host_lbl = host,
            wd_lbl = workdir,
            exec_line = exec_line,
            ps_exe = shell_quote(&ps_exe),
        );
        std::fs::write(&runner_full, script)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&runner_full, std::fs::Permissions::from_mode(0o755))?;
        }

        let path_env = std::env::var("PATH").unwrap_or_else(|_| "/usr/local/bin:/usr/bin:/bin".into());
        let home_env = std::env::var("HOME").unwrap_or_else(|_| "/root".into());
        let unit_desc = if is_local {
            format!("PeerSwarm job #{job_id}: {slug}")
        } else {
            format!("PeerSwarm remote job #{job_id} ({host}): {slug}")
        };

        let launched_pid: Option<i64> = if systemd_user_available() {
            let out = Command::new("systemd-run")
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
                    &format!("--working-directory={local_workdir}"),
                    "--description",
                    &unit_desc,
                    runner_full.to_str().unwrap_or(""),
                ])
                .output()
                .context("failed invoking systemd-run --user")?;
            if !out.status.success() {
                let err = String::from_utf8_lossy(&out.stderr);
                let _ = conn.execute(
                    "UPDATE jobs SET status = 'failed', finished_at = ?1 WHERE id = ?2",
                    params![now_iso(), job_id],
                );
                bail!("systemd-run --user failed for {unit_name}: {}", err.trim());
            }
            query_local_systemd_pid(&unit_name)
        } else {
            // Fallback when systemd user manager is unavailable (e.g., minimal container/CI)
            let child = Command::new("setsid")
                .arg(&runner_full)
                .current_dir(&local_workdir)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .context("failed spawning detached fallback job")?;
            Some(child.id() as i64)
        };

        conn.execute(
            "UPDATE jobs SET pid = ?1 WHERE id = ?2",
            params![launched_pid, job_id],
        )?;
    } else {
        // Unlocked remote SSH detached systemd-run --user launch
        let remote_log = format!("/tmp/{unit_base}.log");
        let remote_exit = format!("/tmp/{unit_base}.exit");
        let remote_cmd = build_remote_unit_command(&workdir, &unit_base, &cmd_str, false, 90);
        let out = Command::new("ssh")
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
            .with_context(|| format!("failed launching remote job on {host}"))?;
        if !out.status.success() {
            let _ = conn.execute(
                "UPDATE jobs SET status = 'failed', finished_at = ?1 WHERE id = ?2",
                params![now_iso(), job_id],
            );
            bail!(
                "remote systemd-run on {host} failed: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            );
        }
        conn.execute(
            "UPDATE jobs SET log_path = ?1, exit_file = ?2 WHERE id = ?3",
            params![format!("{host}:{remote_log}"), format!("{host}:{remote_exit}"), job_id],
        )?;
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
            "locks": canonical_locks,
            "item_id": args.item_id,
        })),
    )?;

    get_job(conn, job_id)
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
    let now = now_iso();
    conn.execute(
        "INSERT INTO jobs
            (name, unit_name, host, peer_id, item_id, workdir, locks_json, command,
             log_path, exit_file, status, started_at, last_checked_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, '[]', '(adopted systemd unit)', ?7, '', 'running', ?8, ?8)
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

/// Internal supervisor executed ONLY inside `peerswarm resource exec` (after coordinator lease
/// grant) for remote durable jobs with `--locks`. Launches and waits on the remote `systemd-run
/// --user` unit, streams output to stdout/stderr (captured in the local job log), traps
/// SIGTERM/SIGINT/SIGHUP to stop & verify remote unit termination BEFORE returning (so the
/// coordinator lease is never released while the remote unit is still alive), and recovers from
/// transient SSH disconnects by polling remote unit termination before releasing the lease.
pub fn exec_remote_supervised(args: RemoteExecArgs) -> Result<i32> {
    if args.command.is_empty() {
        bail!("remote job command cannot be empty");
    }
    install_remote_signal_handlers();

    let sig0 = REMOTE_RECEIVED_SIGNAL.load(Ordering::SeqCst);
    if sig0 != 0 {
        return Ok(128 + sig0);
    }

    let unit_name = format!("{}.service", args.unit_base);
    let remote_exit = format!("/tmp/{}.exit", args.unit_base);
    let cmd_str = args
        .command
        .iter()
        .map(|a| shell_quote(a))
        .collect::<Vec<_>>()
        .join(" ");
    let stop_grace = Duration::from_secs(args.stop_grace_secs.max(5));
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

    // Record that we are about to launch the remote unit (only reached after lease grant).
    let started_marker = marker_path(&args.exit_file, "remote-started");
    if let Some(parent) = started_marker.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    let _ = std::fs::write(&started_marker, format!("{} {}\n", args.host, unit_name));

    println!(
        "[peerswarm-remote] coordinator lease acquired; launching {unit_name} on {}",
        args.host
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
            mark_remote_stopped(&args.exit_file);
            return Err(err).with_context(|| format!("failed spawning ssh for {}", args.host));
        }
    };
    let ssh_pgid = child.id() as i32;

    loop {
        let sig = REMOTE_RECEIVED_SIGNAL.load(Ordering::SeqCst);
        if sig != 0 {
            eprintln!(
                "[peerswarm-remote] received signal {sig}; stopping remote unit {unit_name} on {} before releasing lease",
                args.host
            );
            stop_and_verify_remote_unit(&args.host, &unit_name, stop_grace);
            signal_process_group(ssh_pgid, libc::SIGTERM);
            wait_child_bounded(&mut child, Duration::from_secs(3));
            mark_remote_stopped(&args.exit_file);
            return Ok(128 + sig);
        }

        if let Some(status) = child.try_wait()? {
            let post_sig = REMOTE_RECEIVED_SIGNAL.load(Ordering::SeqCst);
            if post_sig != 0 {
                eprintln!(
                    "[peerswarm-remote] received signal {post_sig}; stopping remote unit {unit_name} on {} before releasing lease",
                    args.host
                );
                stop_and_verify_remote_unit(&args.host, &unit_name, stop_grace);
                mark_remote_stopped(&args.exit_file);
                return Ok(128 + post_sig);
            }

            match status.code() {
                None => {
                    // Local ssh was terminated by a signal (e.g. systemd KillMode=control-group
                    // delivered SIGTERM to ssh microseconds before our handler ran). Wait briefly
                    // for our signal to settle and ALWAYS stop & verify the remote unit before
                    // releasing the coordinator lease.
                    thread::sleep(Duration::from_millis(50));
                    let sig_eff = {
                        let s = REMOTE_RECEIVED_SIGNAL.load(Ordering::SeqCst);
                        if s != 0 {
                            s
                        } else {
                            status.signal().unwrap_or(libc::SIGTERM)
                        }
                    };
                    eprintln!(
                        "[peerswarm-remote] local ssh signaled ({sig_eff}); stopping remote unit {unit_name} on {} before releasing lease",
                        args.host
                    );
                    stop_and_verify_remote_unit(&args.host, &unit_name, stop_grace);
                    mark_remote_stopped(&args.exit_file);
                    return Ok(128 + sig_eff);
                }
                Some(255) => {
                    // SSH transport error / disconnect: verify remote unit termination before
                    // releasing the coordinator lease so we never double-book a running host.
                    eprintln!(
                        "[peerswarm-remote] ssh exited 255 for {unit_name} on {}; verifying remote unit exit before releasing lease",
                        args.host
                    );
                    let code = wait_remote_unit_after_disconnect(
                        &args.host,
                        &unit_name,
                        &remote_exit,
                        stop_grace,
                    );
                    mark_remote_stopped(&args.exit_file);
                    return Ok(code);
                }
                Some(code) => {
                    mark_remote_stopped(&args.exit_file);
                    return Ok(code);
                }
            }
        }

        thread::sleep(Duration::from_millis(100));
    }
}

fn mark_remote_stopped(exit_file: &Path) {
    let _ = std::fs::write(marker_path(exit_file, "remote-stopped"), now_iso());
}

fn wait_child_bounded(child: &mut Child, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Ok(Some(_)) = child.try_wait() {
            return;
        }
        thread::sleep(Duration::from_millis(50));
    }
    let _ = child.kill();
    let _ = child.wait();
}

fn run_ssh_bounded(host: &str, remote_cmd: &str, deadline: Instant) -> Option<std::process::Output> {
    if Instant::now() >= deadline {
        return None;
    }
    let mut cmd = Command::new("ssh");
    cmd.args([
        "-n",
        "-o",
        "BatchMode=yes",
        "-o",
        "ConnectTimeout=10",
        host,
        remote_cmd,
    ])
    .stdin(Stdio::null())
    .stdout(Stdio::piped())
    .stderr(Stdio::null());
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
            let _ = child.wait();
            return None;
        }
        thread::sleep(Duration::from_millis(50));
    }
}

/// Issue `systemctl --user stop <unit_name>` on `<host>` and verify the remote unit reaches an
/// inactive/failed/dead/collected state before returning.
fn stop_and_verify_remote_unit(host: &str, unit_name: &str, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    let stop_cmd = format!(
        "systemctl --user stop {} 2>/dev/null || true",
        shell_quote(unit_name)
    );
    let _ = run_ssh_bounded(host, &stop_cmd, deadline);

    let show_cmd = format!(
        "systemctl --user show -p ActiveState --value {} 2>/dev/null || true",
        shell_quote(unit_name)
    );
    while Instant::now() < deadline {
        if let Some(out) = run_ssh_bounded(host, &show_cmd, deadline) {
            if out.status.success() {
                let state = String::from_utf8_lossy(&out.stdout).trim().to_string();
                if state.is_empty() || matches!(state.as_str(), "inactive" | "failed" | "dead") {
                    eprintln!(
                        "[peerswarm-remote] verified remote unit {unit_name} on {host} stopped (state={})",
                        if state.is_empty() { "collected" } else { state.as_str() }
                    );
                    return;
                }
                if matches!(state.as_str(), "active" | "activating") {
                    let _ = run_ssh_bounded(host, &stop_cmd, deadline);
                }
            }
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            break;
        }
        thread::sleep(remaining.min(Duration::from_millis(250)));
    }
    eprintln!(
        "[peerswarm-remote] warning: timed out verifying remote unit {unit_name} stop on {host}"
    );
}

/// Poll remote unit state after an unexpected SSH exit 255 until the unit verifiably terminates,
/// honoring local termination signals cleanly.
fn wait_remote_unit_after_disconnect(
    host: &str,
    unit_name: &str,
    remote_exit: &str,
    stop_grace: Duration,
) -> i32 {
    let probe_cmd = format!(
        "systemctl --user show -p ActiveState -p ExecMainStatus --value {} 2>/dev/null; echo '---'; cat {} 2>/dev/null || true",
        shell_quote(unit_name),
        shell_quote(remote_exit)
    );
    let mut consecutive_failures = 0usize;

    loop {
        let sig = REMOTE_RECEIVED_SIGNAL.load(Ordering::SeqCst);
        if sig != 0 {
            stop_and_verify_remote_unit(host, unit_name, stop_grace);
            return 128 + sig;
        }

        let probe_deadline = Instant::now() + Duration::from_secs(12);
        match run_ssh_bounded(host, &probe_cmd, probe_deadline) {
            Some(out) if out.status.success() => {
                consecutive_failures = 0;
                let txt = String::from_utf8_lossy(&out.stdout);
                let (sys_part, exit_part) = txt.split_once("---").unwrap_or((&txt, ""));
                if let Ok(code) = exit_part.trim().parse::<i32>() {
                    return code;
                }
                let mut lines = sys_part.lines();
                let active = lines.next().unwrap_or("").trim();
                let status_code = lines.next().and_then(|s| s.trim().parse::<i32>().ok());
                match active {
                    "active" | "activating" | "reloading" | "deactivating" => {
                        // Still running on remote host; keep holding coordinator lease!
                    }
                    "failed" => {
                        return status_code.filter(|&c| c != 0).unwrap_or(1);
                    }
                    "inactive" | "dead" | "" => {
                        // No remote exit file found -> either initial SSH failed before starting
                        // the unit or it died abnormally. Never report false success (0).
                        return status_code.filter(|&c| c != 0).unwrap_or(255);
                    }
                    _ => {}
                }
            }
            _ => {
                consecutive_failures += 1;
                if consecutive_failures >= 5 {
                    eprintln!(
                        "[peerswarm-remote] unable to reach {host} after {consecutive_failures} probe attempts; returning 255"
                    );
                    return 255;
                }
            }
        }

        for _ in 0..10 {
            let sig = REMOTE_RECEIVED_SIGNAL.load(Ordering::SeqCst);
            if sig != 0 {
                stop_and_verify_remote_unit(host, unit_name, stop_grace);
                return 128 + sig;
            }
            thread::sleep(Duration::from_millis(100));
        }
    }
}

/// Callback executed by the job runner script upon completion; updates status and alerts on failure!
pub fn mark_job_finished(
    ws: &Workspace,
    conn: &Connection,
    job_id: i64,
    exit_code: i64,
) -> Result<JobRecord> {
    let rec = get_job(conn, job_id)?;
    if rec.status != "running" {
        if rec.exit_code.is_none() {
            let _ = conn.execute(
                "UPDATE jobs SET exit_code = ?1, last_checked_at = ?2 WHERE id = ?3",
                params![exit_code, now_iso(), job_id],
            );
        }
        return get_job(conn, job_id);
    }
    let stop_requested = resolve_local_exit_path(ws, &rec)
        .map(|p| marker_path(&p, "stopping").exists())
        .unwrap_or(false);
    let status = if stop_requested {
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
        let subj = format!("Durable job #{} '{}' FAILED (exit={exit_code})", rec.id, rec.name);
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

    get_job(conn, job_id)
}

/// Sync live status for all currently running durable jobs (locally via systemd/.exit/PID;
/// optionally over SSH for remote hosts).
pub fn refresh_running_jobs(ws: &Workspace, conn: &Connection, probe_remotes: bool) -> Result<usize> {
    let running = list_jobs_raw(conn, false, None, None)?;
    let mut updated = 0usize;
    let now = now_iso();

    for job in running {
        if job.status != "running" {
            continue;
        }
        if is_locally_supervised(&job) {
            // 1. Check exit file first (most reliable even after systemd `--collect` unloads unit)
            if let Some(exit_p) = resolve_local_exit_path(ws, &job) {
                if let Ok(raw) = std::fs::read_to_string(&exit_p) {
                    if let Ok(code) = raw.trim().parse::<i64>() {
                        let _ = mark_job_finished(ws, conn, job.id, code);
                        updated += 1;
                        continue;
                    }
                }
            }
            // 2. Check systemd user unit state or fallback PID
            if systemd_user_available() {
                let (state, pid, code) = query_local_systemd_state(&job.unit_name);
                match state.as_str() {
                    "active" | "activating" | "reloading" => {
                        let _ = conn.execute(
                            "UPDATE jobs SET pid = COALESCE(?1, pid), last_checked_at = ?2 WHERE id = ?3",
                            params![pid, now, job.id],
                        );
                    }
                    "failed" => {
                        let _ = mark_job_finished(ws, conn, job.id, code.unwrap_or(1));
                        updated += 1;
                    }
                    "inactive" | "dead" | "" => {
                        // With `--collect`, a unit that exited 0 disappears immediately!
                        let c = code.unwrap_or(0);
                        let _ = mark_job_finished(ws, conn, job.id, c);
                        updated += 1;
                    }
                    _ => {}
                }
            } else if let Some(pid) = job.pid {
                if !crate::proc_util::is_process_alive(pid, 0) {
                    let _ = mark_job_finished(ws, conn, job.id, 0);
                    updated += 1;
                }
            }
        } else if probe_remotes {
            let probe_cmd = format!(
                "systemctl --user show -p ActiveState -p ExecMainStatus --value {} 2>/dev/null; echo '---'; cat {} 2>/dev/null || true",
                shell_quote(&job.unit_name),
                shell_quote(job.exit_file.split_once(':').map(|(_, p)| p).unwrap_or(""))
            );
            if let Ok(out) = Command::new("ssh")
                .args([
                    "-o",
                    "BatchMode=yes",
                    "-o",
                    "ConnectTimeout=5",
                    &job.host,
                    &probe_cmd,
                ])
                .output()
            {
                if out.status.success() {
                    let txt = String::from_utf8_lossy(&out.stdout);
                    let (sys_part, exit_part) = txt.split_once("---").unwrap_or((&txt, ""));
                    if let Ok(code) = exit_part.trim().parse::<i64>() {
                        let _ = mark_job_finished(ws, conn, job.id, code);
                        updated += 1;
                        continue;
                    }
                    let mut lines = sys_part.lines();
                    let active = lines.next().unwrap_or("").trim();
                    let status_code = lines.next().and_then(|s| s.trim().parse::<i64>().ok());
                    if active == "failed" {
                        let _ = mark_job_finished(ws, conn, job.id, status_code.unwrap_or(1));
                        updated += 1;
                    } else if active == "inactive" || active.is_empty() {
                        let _ = mark_job_finished(ws, conn, job.id, status_code.unwrap_or(0));
                        updated += 1;
                    } else {
                        let _ = conn.execute(
                            "UPDATE jobs SET last_checked_at = ?1 WHERE id = ?2",
                            params![now, job.id],
                        );
                    }
                }
            }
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
        "SELECT id, name, unit_name, host, peer_id, item_id, workdir, locks_json, command,
                brief_path, log_path, exit_file, status, exit_code, pid, notify_master,
                started_at, finished_at, last_checked_at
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
    conn.query_row(
        "SELECT id, name, unit_name, host, peer_id, item_id, workdir, locks_json, command,
                brief_path, log_path, exit_file, status, exit_code, pid, notify_master,
                started_at, finished_at, last_checked_at
         FROM jobs WHERE unit_name = ?1 OR name = ?1 ORDER BY id DESC LIMIT 1",
        params![target],
        map_job,
    )
    .optional()?
    .ok_or_else(|| anyhow::anyhow!("job '{}' not found", target))
}

pub fn get_job(conn: &Connection, id: i64) -> Result<JobRecord> {
    conn.query_row(
        "SELECT id, name, unit_name, host, peer_id, item_id, workdir, locks_json, command,
                brief_path, log_path, exit_file, status, exit_code, pid, notify_master,
                started_at, finished_at, last_checked_at
         FROM jobs WHERE id = ?1",
        params![id],
        map_job,
    )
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
            format!("tail -n {lines} {} 2>/dev/null || journalctl --user -u {} -n {lines} --no-pager", shell_quote(remote_path), shell_quote(&job.unit_name))
        } else {
            format!("journalctl --user -u {} -n {lines} --no-pager", shell_quote(&job.unit_name))
        };
        let out = Command::new("ssh")
            .args(["-o", "BatchMode=yes", "-o", "ConnectTimeout=8", &job.host, &cmd])
            .output()?;
        Ok(String::from_utf8_lossy(&out.stdout).to_string())
    }
}

/// Gracefully stop a durable job via `systemctl --user stop` (honoring 90s teardown grace; never `kill -9`).
pub fn stop_job(ws: &Workspace, conn: &Connection, target: &str) -> Result<JobRecord> {
    let job = resolve_job(conn, target)?;
    let local_exit_path = resolve_local_exit_path(ws, &job);

    if is_locally_supervised(&job) {
        if let Some(ref exit_p) = local_exit_path {
            let _ = std::fs::write(marker_path(exit_p, "stopping"), now_iso());
        }
        if systemd_user_available() {
            let _ = Command::new("systemctl")
                .args(["--user", "stop", &job.unit_name])
                .status();
        } else if let Some(pid) = job.pid {
            crate::proc_util::signal_process_group(pid as i32, libc::SIGTERM);
            unsafe {
                libc::kill(pid as i32, libc::SIGTERM);
            }
            let deadline = Instant::now() + Duration::from_secs(90);
            while Instant::now() < deadline && crate::proc_util::is_process_alive(pid, 0) {
                thread::sleep(Duration::from_millis(100));
            }
        }
        // Fallback safety net: if this locally supervised remote job had already started on the
        // remote host and its local supervisor was killed abnormally before confirming remote
        // stop, explicitly stop & verify the remote unit now.
        if job.host != "local" {
            let needs_fallback_remote_stop = local_exit_path
                .as_ref()
                .map(|p| {
                    marker_path(p, "remote-started").exists()
                        && !marker_path(p, "remote-stopped").exists()
                })
                .unwrap_or(false);
            if needs_fallback_remote_stop {
                stop_and_verify_remote_unit(&job.host, &job.unit_name, Duration::from_secs(70));
                if let Some(ref exit_p) = local_exit_path {
                    mark_remote_stopped(exit_p);
                }
            }
        }
    } else {
        let _ = Command::new("ssh")
            .args([
                "-n",
                "-o",
                "BatchMode=yes",
                "-o",
                "ConnectTimeout=10",
                &job.host,
                &format!("systemctl --user stop {}", shell_quote(&job.unit_name)),
            ])
            .stdin(Stdio::null())
            .status();
    }
    let now = now_iso();
    conn.execute(
        "UPDATE jobs SET status = 'stopped', finished_at = COALESCE(finished_at, ?1), last_checked_at = ?1 WHERE id = ?2",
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

/// Block with zero LLM tokens until a durable job finishes (or timeout expires -> exit 124).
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
    let needs_remote_probe = !is_locally_supervised(&job);
    loop {
        let _ = refresh_running_jobs(ws, conn, needs_remote_probe);
        let cur = get_job(conn, job.id)?;
        if cur.status != "running" {
            return Ok((cur, false));
        }
        if let Some(dl) = deadline {
            if Instant::now() >= dl {
                return Ok((cur, true));
            }
        }
        thread::sleep(Duration::from_millis(500));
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
                "-o",
                "BatchMode=yes",
                "-o",
                "ConnectTimeout=8",
                &host_s,
                "systemctl --user list-units --failed --no-legend --plain",
            ])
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
                    "-o",
                    "BatchMode=yes",
                    "-o",
                    "ConnectTimeout=8",
                    &host_s,
                    &format!("systemctl --user reset-failed {}", shell_quote(unit)),
                ])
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
        .args(["--user", "show", "-p", "MainPID", "--value", unit_name])
        .output()
        .ok()?;
    let pid = String::from_utf8_lossy(&out.stdout).trim().parse::<i64>().ok()?;
    (pid > 0).then_some(pid)
}

fn query_local_systemd_state(unit_name: &str) -> (String, Option<i64>, Option<i64>) {
    let Ok(out) = Command::new("systemctl")
        .args([
            "--user",
            "show",
            "-p",
            "ActiveState",
            "-p",
            "MainPID",
            "-p",
            "ExecMainStatus",
            "--value",
            unit_name,
        ])
        .output()
    else {
        return (String::new(), None, None);
    };
    let text = String::from_utf8_lossy(&out.stdout);
    let mut lines = text.lines();
    let state = lines.next().unwrap_or("").trim().to_string();
    let pid = lines
        .next()
        .and_then(|s| s.trim().parse::<i64>().ok())
        .filter(|&p| p > 0);
    let code = lines.next().and_then(|s| s.trim().parse::<i64>().ok());
    (state, pid, code)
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
