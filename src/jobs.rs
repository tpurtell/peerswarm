use crate::artifact;
use crate::config::{sanitize_tmux_name, WorkerCompatPolicy, Workspace};
use crate::db::{self, log_event};
use crate::mail;
use crate::models::{now_iso, JobRecord};
use crate::proc_util::{
    ancestor_pids, current_pid_and_ticks, is_process_alive, read_proc_stat, signal_pid, signal_process_group,
};
use crate::resource;
use crate::tmux::shell_quote;
use anyhow::{bail, Context, Result};
use chrono::{DateTime, Utc};
use rusqlite::{params, Connection, OptionalExtension};
use serde::Serialize;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::io::{Read, Seek, SeekFrom, Write};
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc};
use std::thread;
use std::time::{Duration, Instant};

const JOB_SELECT_COLS: &str = "id, name, unit_name, host, peer_id, item_id, workdir, locks_json, command,
                brief_path, log_path, exit_file, status, exit_code, pid, pid_start_ticks, notify_master,
                started_at, finished_at, last_checked_at, exec_mode, ticket_seq, remote_phase,
                cancel_requested, terminate_requested, launcher_pid, launcher_pid_start_ticks,
                remote_units_dir, retried_from_job_id";

const EXIT_REMOTE_CLAIM_FENCED: i32 = 85;
const EXIT_SIGKILL: i64 = 137;
const OOMD_JOURNAL_TIMEOUT: Duration = Duration::from_secs(2);
const OOMD_MIN_REMAINING_BUDGET: Duration = Duration::from_millis(50);
const OOMD_JOURNAL_MAX_BYTES: usize = 64 * 1024;
const OOMD_JOURNAL_MAX_LINES: &str = "128";
const OOMD_MAX_LINES: usize = 4;
const OOMD_MAX_LINE_LEN: usize = 400;
const OOMD_CONTAINER_LOOKBACK_SECS: i64 = 90;
const REMOTE_EXEC_BUSY_MAX_RETRIES: u32 = 16;
const REMOTE_EXEC_BUSY_MAX_WAIT: Duration = Duration::from_secs(30);
const TERMINAL_NOTIFY_BUSY_MAX_RETRIES: u32 = 8;
const TERMINAL_NOTIFY_BUSY_MAX_WAIT: Duration = Duration::from_secs(10);
static REMOTE_RECEIVED_SIGNAL: AtomicI32 = AtomicI32::new(0);
static C1_COMPAT_SIGNAL: AtomicI32 = AtomicI32::new(0);
static COLLECTOR_ROTATE_IDX: AtomicUsize = AtomicUsize::new(0);

extern "C" fn handle_remote_signal(sig: libc::c_int) {
    REMOTE_RECEIVED_SIGNAL.store(sig, Ordering::SeqCst);
}

/// Signal handler for C1 pre-dispatch `worker-compat` checks.
/// If multiple distinct stop signals arrive while the guard is active (e.g. `SIGINT` then
/// `SIGTERM`), `AtomicI32::store` retains the latest signal number, which is either consumed
/// once by the probe/`check_c1_late_signal` `Err` path OR re-delivered once to the restored
/// handler by outermost `Drop` (never lost, never handled twice).
extern "C" fn handle_c1_compat_signal(sig: libc::c_int) {
    C1_COMPAT_SIGNAL.store(sig, Ordering::SeqCst);
}

struct C1SigState {
    depth: usize,
    old_term: libc::sigaction,
    old_int: libc::sigaction,
    old_hup: libc::sigaction,
    replaced_term: bool,
    replaced_int: bool,
    replaced_hup: bool,
}

// SAFETY: `C1SigState` is only accessed while holding `C1_SIG_LOCK`.
unsafe impl Send for C1SigState {}

static C1_SIG_LOCK: std::sync::OnceLock<std::sync::Mutex<C1SigState>> = std::sync::OnceLock::new();

/// Scoped RAII signal handler for C1 pre-dispatch `worker-compat` SSH checks (Review #283 NIT 3,
/// Review #307 [IMPORTANT 2]).
/// Ensures stopping `peerswarm job run` (`SIGTERM`/`SIGINT`/`SIGHUP`) during C1 interrupts the
/// SSH probe, kills & reaps its entire process group, and restores prior signal handlers on drop.
/// Preserves `SIG_IGN` dispositions (e.g. `nohup` SIGHUP, backgrounded script SIGINT) untouched.
struct ScopedC1SignalGuard;

impl ScopedC1SignalGuard {
    fn install() -> Self {
        let lock = C1_SIG_LOCK.get_or_init(|| {
            std::sync::Mutex::new(C1SigState {
                depth: 0,
                old_term: unsafe { std::mem::zeroed() },
                old_int: unsafe { std::mem::zeroed() },
                old_hup: unsafe { std::mem::zeroed() },
                replaced_term: false,
                replaced_int: false,
                replaced_hup: false,
            })
        });
        let mut guard = lock.lock().unwrap_or_else(|e| e.into_inner());
        let st = &mut *guard;
        if st.depth == 0 {
            C1_COMPAT_SIGNAL.store(0, Ordering::SeqCst);
            st.replaced_term = false;
            st.replaced_int = false;
            st.replaced_hup = false;
            unsafe {
                let mut sa: libc::sigaction = std::mem::zeroed();
                sa.sa_sigaction = handle_c1_compat_signal as *const () as usize;
                libc::sigemptyset(&mut sa.sa_mask);
                sa.sa_flags = 0;
                for (sig, old, replaced) in [
                    (libc::SIGTERM, &mut st.old_term, &mut st.replaced_term),
                    (libc::SIGINT, &mut st.old_int, &mut st.replaced_int),
                    (libc::SIGHUP, &mut st.old_hup, &mut st.replaced_hup),
                ] {
                    if libc::sigaction(sig, std::ptr::null(), old) == 0
                        && old.sa_sigaction != libc::SIG_IGN
                    {
                        if libc::sigaction(sig, &sa, std::ptr::null_mut()) == 0 {
                            *replaced = true;
                        }
                    }
                }
            }
        }
        st.depth += 1;
        Self
    }
}

impl Drop for ScopedC1SignalGuard {
    fn drop(&mut self) {
        let mut pending_to_reraise = 0;
        if let Some(lock) = C1_SIG_LOCK.get() {
            let mut st = lock.lock().unwrap_or_else(|e| e.into_inner());
            if st.depth > 0 {
                st.depth -= 1;
                if st.depth == 0 {
                    unsafe {
                        if st.replaced_term {
                            libc::sigaction(libc::SIGTERM, &st.old_term, std::ptr::null_mut());
                        }
                        if st.replaced_int {
                            libc::sigaction(libc::SIGINT, &st.old_int, std::ptr::null_mut());
                        }
                        if st.replaced_hup {
                            libc::sigaction(libc::SIGHUP, &st.old_hup, std::ptr::null_mut());
                        }
                    }
                    st.replaced_term = false;
                    st.replaced_int = false;
                    st.replaced_hup = false;
                    // Review #311 [NIT 1]: consume any unconsumed signal that arrived between
                    // `check_c1_late_signal` and `Drop`, and re-deliver it AFTER releasing the
                    // lock so the restored original disposition handles it (zero lost-signal gap).
                    pending_to_reraise = C1_COMPAT_SIGNAL.swap(0, Ordering::SeqCst);
                }
            }
        }
        if pending_to_reraise != 0 {
            unsafe {
                libc::raise(pending_to_reraise);
            }
        }
    }
}

fn check_c1_late_signal(host: &str) -> Result<()> {
    // Review #307 NIT 4 & Review #311 NIT 1: atomically consume `C1_COMPAT_SIGNAL` so an
    // already-handled Err abort does not double-raise in `Drop`, while any signal arriving
    // after this check is still re-raised by `Drop` to the restored handler.
    let late_sig = C1_COMPAT_SIGNAL.swap(0, Ordering::SeqCst);
    if late_sig != 0 {
        bail!(
            "[peerswarm-worker-compat] compatibility check for host '{host}' interrupted by signal {late_sig}; \
             aborted cleanly before creating any job row, lease, or sync"
        );
    }
    Ok(())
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

#[derive(Debug, Clone, Default)]
pub struct ColabRunOptions {
    pub gpu: Option<String>,
    pub high_mem: bool,
    pub cu_cap: Option<f64>,
    pub provision_timeout: Option<u64>,
    pub sync_in: Vec<String>,
    pub sync_out: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct RunJobArgs {
    pub name: String,
    pub peer_id: Option<String>,
    pub host: Option<String>,
    pub lane: Option<String>,
    pub colab: Option<ColabRunOptions>,
    pub item_id: Option<i64>,
    pub workdir: Option<PathBuf>,
    pub locks: Vec<String>,
    pub exclusive: bool,
    pub wait_fenced: bool,
    pub allow_drained: bool,
    pub wait: Option<u64>,
    pub max_run: Option<u64>,
    pub brief_path: Option<String>,
    pub notify_master: bool,
    pub sync: bool,
    pub sync_slug: Option<String>,
    pub retried_from_job_id: Option<i64>,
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

#[derive(Debug, Clone, PartialEq, Eq)]
enum RemoteFenceCheck {
    /// Exclusive non-blocking `flock` succeeded and `/tmp/<unit>.claim/fenced` was durably written:
    /// no remote launcher currently holds the claim lock, and any delayed launch arriving later
    /// will observe `fenced` under `flock -x` and exit 85 without starting `systemd-run`.
    FencedQuiescent,
    /// A remote SSH launcher still holds `/tmp/<unit>.claim/launch.lock`.
    LauncherAlive,
    /// Could not authoritatively evaluate or fence the remote claim (SSH failure/timeout/error).
    Unknown { reason: String },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReconcileOutcome {
    Finalized,
    PendingHostHealthy,
    PendingHostUnreachable,
}

#[derive(Debug, Clone)]
enum LocalUnitState {
    Active { pid: Option<i64> },
    Failed { code: Option<i64> },
    Inactive { code: Option<i64> },
    NotFound,
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LocalSupervisorState {
    Alive,
    Ended,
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
        "colab" => "colab",
        "remote_supervised" => "remote_supervised",
        "remote_direct" => "remote_direct",
        _ => {
            if job.host == "local" {
                "local"
            } else if job.host == "colab" {
                "colab"
            } else {
                "remote_direct"
            }
        }
    }
}

fn is_locally_supervised(job: &JobRecord) -> bool {
    matches!(
        effective_exec_mode(job),
        "local" | "colab" | "remote_supervised"
    )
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

/// Check the *named* path we will embed in a durable runner, not the current
/// process's mapped inode. Atomic replacement is fine; a missing/nonexecutable
/// replacement is not. A later deployment must keep this stable path usable.
fn validate_peerswarm_exe(path: &Path) -> Result<()> {
    use std::os::unix::{ffi::OsStrExt, fs::PermissionsExt};
    let metadata = std::fs::metadata(path)
        .with_context(|| format!("PeerSwarm executable {} is unavailable; set PEERSWARM_BIN to a usable path", path.display()))?;
    if !metadata.is_file() || metadata.permissions().mode() & 0o111 == 0 {
        bail!("PeerSwarm executable {} is not an executable regular file; set PEERSWARM_BIN", path.display());
    }
    let c_path = std::ffi::CString::new(path.as_os_str().as_bytes())?;
    // SAFETY: access reads the NUL-terminated path for the duration of this call.
    if unsafe { libc::access(c_path.as_ptr(), libc::X_OK) } != 0 {
        bail!("PeerSwarm executable {} is not executable: {}", path.display(), std::io::Error::last_os_error());
    }
    Ok(())
}

fn resolve_peerswarm_exe_from(
    explicit: Option<&str>,
    current: std::io::Result<PathBuf>,
    search_path: &std::ffi::OsStr,
    cwd: &Path,
) -> Result<String> {
    use std::os::unix::ffi::OsStrExt;
    let resolve_named = |name: &str| -> Result<PathBuf> {
        if name.contains('/') {
            Ok(cwd.join(name)) // also preserves a stable absolute path or explicit symlink
        } else {
            std::env::split_paths(search_path)
                .map(|dir| cwd.join(dir).join(name))
                .find(|p| validate_peerswarm_exe(p).is_ok())
                .with_context(|| format!("PeerSwarm executable {name:?} not found on PATH; set PEERSWARM_BIN"))
        }
    };
    let path = match explicit.map(str::trim).filter(|s| !s.is_empty()) {
        Some(name) => resolve_named(name)?, // an invalid explicit override must not silently fall back
        None => match current {
            Ok(path) => {
                // Linux appends this marker to /proc/self/exe when an atomic
                // rebuild unlinks the running binary. The replacement must be
                // checked at its plain pathname, never embed the proc marker.
                let bytes = path.as_os_str().as_bytes();
                let name = std::ffi::OsStr::from_bytes(bytes.strip_suffix(b" (deleted)").unwrap_or(bytes));
                cwd.join(name)
            }
            Err(_) => resolve_named("peerswarm")?,
        },
    };
    validate_peerswarm_exe(&path)?;
    // Runner shell scripts are UTF-8; never silently substitute lossy path bytes.
    path.into_os_string().into_string().map_err(|_| anyhow::anyhow!("PeerSwarm executable path is not UTF-8"))
}

pub(crate) fn resolve_peerswarm_exe() -> Result<String> {
    let explicit = std::env::var_os("PEERSWARM_BIN");
    let explicit = explicit.as_deref().map(|s| s.to_str().context("PEERSWARM_BIN is not UTF-8")).transpose()?;
    let path = std::env::var_os("PATH").unwrap_or_else(|| "/usr/local/bin:/usr/bin:/bin".into());
    resolve_peerswarm_exe_from(explicit, std::env::current_exe(), &path, &std::env::current_dir()?)
}

/// `--max-run` for a local job that holds no lock: TERM at the limit, KILL 30 s later, and exit 124
/// as a lease overrun does. The job's wrapper script records that exit like any other.
fn lockless_max_run_exec(max_run_secs: u64, exec_line: &str) -> String {
    format!("timeout --signal=TERM --kill-after=30 {max_run_secs} {exec_line}")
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
          WHERE id = ?3 AND status IN ('running', 'staging', 'dispatching')",
        params![phase, now, job_id],
    );
    let _ = conn.execute(
        "UPDATE colab_jobs
            SET state = 'failed',
                stop_reason = COALESCE(stop_reason, 'launch_failed'),
                ended_at = COALESCE(ended_at, ?1),
                teardown_verified = 1
          WHERE job_id = ?2 AND state = 'provisioning' AND endpoint IS NULL",
        params![now, job_id],
    );
}

/// Step 1 of serialized `remote_direct` dispatch: atomically CAS `'staging' -> 'dispatching'`
/// right before invoking SSH, persisting exact remote artifact paths in the same transaction.
/// While `'dispatching'`, collector refresh leaves the job untouched until SSH acks or the
/// launcher exits. Returns `Ok(false)` if canceled/finalized during staging (caller MUST NOT SSH).
pub fn claim_remote_direct_dispatch(
    conn: &Connection,
    job_id: i64,
    exact_log: &str,
    exact_exit: &str,
    remote_units_dir: &str,
) -> Result<bool> {
    let tx = ImmediateTx::begin(conn)?;
    let n = conn.execute(
        "UPDATE jobs
            SET status = 'dispatching',
                log_path = ?1,
                exit_file = ?2,
                remote_units_dir = ?3,
                last_checked_at = ?4
          WHERE id = ?5 AND status = 'staging' AND cancel_requested = 0",
        params![exact_log, exact_exit, remote_units_dir, now_iso(), job_id],
    )?;
    tx.commit()?;
    Ok(n > 0)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemoteDirectComplete {
    /// Atomically promoted `'dispatching' -> 'running'`.
    Running,
    /// `stop_job` set `cancel_requested = 1` while SSH launch was in-flight; caller MUST stop the
    /// just-launched remote unit before finalizing!
    CancelRequested,
    /// Job already left `'dispatching'` (terminal).
    AlreadyTransitioned,
}

/// Step 2a of serialized `remote_direct` dispatch (on SSH launch success): atomically promote
/// `'dispatching' -> 'running'` ONLY if `cancel_requested == 0`.
pub fn complete_remote_direct_dispatch(conn: &Connection, job_id: i64) -> Result<RemoteDirectComplete> {
    let tx = ImmediateTx::begin(conn)?;
    let cur = get_job(conn, job_id)?;
    if cur.status != "dispatching" {
        tx.commit()?;
        return Ok(RemoteDirectComplete::AlreadyTransitioned);
    }
    if cur.cancel_requested {
        tx.commit()?;
        return Ok(RemoteDirectComplete::CancelRequested);
    }
    let n = conn.execute(
        "UPDATE jobs
            SET status = 'running',
                last_checked_at = ?1
          WHERE id = ?2 AND status = 'dispatching' AND cancel_requested = 0",
        params![now_iso(), job_id],
    )?;
    tx.commit()?;
    if n > 0 {
        Ok(RemoteDirectComplete::Running)
    } else {
        Ok(RemoteDirectComplete::AlreadyTransitioned)
    }
}

/// Step 2b of serialized `remote_direct` dispatch (on SSH launch failure): atomically transition
/// `'dispatching' -> 'failed'` (never overwriting an already-terminal state).
pub fn fail_remote_direct_dispatch(conn: &Connection, job_id: i64) -> Result<bool> {
    let tx = ImmediateTx::begin(conn)?;
    let now = now_iso();
    let n = conn.execute(
        "UPDATE jobs
            SET status = 'failed',
                exit_code = 1,
                finished_at = COALESCE(finished_at, ?1),
                last_checked_at = ?1
          WHERE id = ?2 AND status = 'dispatching'",
        params![now, job_id],
    )?;
    tx.commit()?;
    Ok(n > 0)
}

/// Durable jobs are meant to survive a long resource backlog. Keep this separate
/// from the shorter interactive resource exec/hold defaults.
const DEFAULT_DURABLE_LEASE_WAIT_SECS: u64 = 24 * 60 * 60;
const MAX_DURABLE_LEASE_WAIT_SECS: u64 = 10 * 365 * 24 * 60 * 60;

fn durable_lease_wait(locks: &[String], requested: Option<u64>) -> Result<Option<u64>> {
    if locks.is_empty() {
        if requested.is_some() {
            bail!("--wait requires at least one lock via --locks");
        }
        return Ok(None);
    }
    let seconds = requested.unwrap_or(DEFAULT_DURABLE_LEASE_WAIT_SECS);
    // Bound the delay itself, not just the Instant addition at submission;
    // the detached resource process can start later.
    if seconds > MAX_DURABLE_LEASE_WAIT_SECS {
        bail!("--wait exceeds the maximum durable lease wait of {MAX_DURABLE_LEASE_WAIT_SECS} seconds");
    }
    // resource exec uses a monotonic Instant deadline; reject overflow before
    // creating a durable job or resource ticket.
    if Instant::now().checked_add(Duration::from_secs(seconds)).is_none() {
        bail!("--wait is too large to represent a monotonic deadline");
    }
    Ok(Some(seconds))
}

/// Launch a crash-proof detached background job (using `systemd-run --user --collect` in its own
/// cgroup slice, locally or over SSH on a cluster host), capturing logs & exit status in SQLite
/// and alerting the owning peer (and optionally master) on failure.
pub fn run_job(ws: &Workspace, conn: &Connection, args: RunJobArgs) -> Result<JobRecord> {
    run_job_with_compat_policy(ws, conn, args).map(|(rec, _)| rec)
}

/// Same as `run_job`, also returning the exact `WorkerCompatPolicy` enforced for remote launches
/// (`None` for local/colab jobs) so CLI output never recomputes policy from config (Review #311 NIT 2).
pub fn run_job_with_compat_policy(
    ws: &Workspace,
    conn: &Connection,
    args: RunJobArgs,
) -> Result<(JobRecord, Option<WorkerCompatPolicy>)> {
    run_job_with_slots(ws, conn, &[], args)
}

fn valid_wip_name(name: &str, limit: usize) -> bool {
    name.len() <= limit
        && name.as_bytes().first().is_some_and(u8::is_ascii_alphanumeric)
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
}

// Always inside the job insertion or registration transaction. Never replace earlier
// claims: parallel build arms, clone sources and auto-named destinations can coexist.
fn append_wip_slots(conn: &Connection, id: i64, slots: &[String], root: &str) -> Result<()> {
    for value in slots {
        let (instance, slot) = match value.split_once('/') {
            Some((inst, name)) if valid_wip_name(inst, 41) => (inst, name),
            None => ("", value.as_str()),
            _ => bail!("invalid WIP instance in {value:?}"),
        };
        if !valid_wip_name(slot, 64) {
            bail!("invalid WIP slot in {value:?}");
        }
        conn.execute(
            "INSERT INTO job_wip_slots (job_id, instance, slot, root_path)
             VALUES (?1, ?2, ?3, ?4) ON CONFLICT DO NOTHING",
            params![id, instance, slot, root],
        )?;
    }
    Ok(())
}

pub(crate) fn register_wip(
    conn: &Connection,
    id: i64,
    unit: &str,
    slots: &[String],
    root: Option<&Path>,
) -> Result<()> {
    let root = match root {
        Some(path) if path.is_absolute() => path.to_str().context("non-UTF8 WIP root")?,
        Some(_) => bail!("WIP root must be absolute"),
        None => "",
    };
    // Path::components normalizes away interior "." before we can reject it.
    if root.contains(['\0', '\r', '\n']) || root.split('/').any(|part| matches!(part, "." | "..")) {
        bail!("invalid WIP root path");
    }
    let tx = ImmediateTx::begin(conn)?;
    let active: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM jobs WHERE id=?1 AND unit_name=?2
         AND host='local' AND status='running')",
        params![id, unit],
        |row| row.get(0),
    )?;
    if !active {
        bail!("cannot register WIP slots for inactive or mismatched local job #{id}");
    }
    append_wip_slots(conn, id, slots, root)?;
    tx.commit()
}

pub(crate) fn run_job_with_slots(
    ws: &Workspace,
    conn: &Connection,
    wip_slots: &[String],
    args: RunJobArgs,
) -> Result<(JobRecord, Option<WorkerCompatPolicy>)> {
    if args.command.is_empty() {
        bail!("job command cannot be empty");
    }
    let slug = sanitize_unit_slug(&args.name);
    if slug.is_empty() {
        bail!("job --name must contain alphanumeric characters");
    }
    if let Some(prev_id) = args.retried_from_job_id {
        if prev_id <= 0 {
            bail!("--retries job id must be positive");
        }
        let exists: bool = conn
            .query_row("SELECT 1 FROM jobs WHERE id = ?1", params![prev_id], |_| Ok(true))
            .optional()?
            .unwrap_or(false);
        if !exists {
            bail!("--retries job #{prev_id} not found");
        }
        if let Some(existing_succ) = conn
            .query_row(
                "SELECT id FROM jobs WHERE retried_from_job_id = ?1 LIMIT 1",
                params![prev_id],
                |r| r.get::<_, i64>(0),
            )
            .optional()?
        {
            bail!("--retries job #{prev_id} is already explicitly retried by job #{existing_succ}");
        }
    }
    let requested_host = args
        .host
        .as_deref()
        .map(str::trim)
        .filter(|h| !h.is_empty() && *h != "local" && *h != "localhost");
    // `--host <this machine>` (its own name or alias) runs as a local job. Dispatching it over SSH
    // would start a second unit under the local supervisor's own unit name on the same systemd
    // user manager, which systemd refuses ("already loaded"), leaving the job stuck on its own unit.
    let self_host = requested_host
        .filter(|h| *h != "colab" && ws.is_this_host(h))
        .map(str::to_string);
    let raw_host = requested_host
        .filter(|_| self_host.is_none())
        .map(str::to_string);
    let lane_arg = args
        .lane
        .as_deref()
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty());
    let self_host_as_local = self_host.is_some() && lane_arg.as_deref() != Some("colab");
    if let Some(h) = self_host.as_deref().filter(|_| self_host_as_local) {
        let sync_note = if args.sync {
            " (--sync skipped: the job runs in its local workdir)"
        } else {
            ""
        };
        eprintln!("[peerswarm-job] --host {h} is this machine; running as a local job{sync_note}");
    }

    let lane = match lane_arg.filter(|l| !(self_host_as_local && l == "remote")) {
        Some(l) if l == "local" => {
            if raw_host.is_some() {
                bail!("--lane local cannot be combined with remote --host");
            }
            "local"
        }
        Some(l) if l == "remote" => {
            if raw_host.is_none() {
                bail!("--lane remote requires --host <ssh_host>");
            }
            "remote"
        }
        Some(l) if l == "colab" => {
            if let Some(h) = raw_host.as_ref().or(self_host.as_ref()) {
                if h != "colab" {
                    bail!("--lane colab cannot be combined with --host '{h}'");
                }
            }
            "colab"
        }
        Some(other) => {
            bail!("unsupported --lane '{other}' (expected local, remote, or colab)");
        }
        None => {
            if raw_host.is_some() {
                "remote"
            } else {
                "local"
            }
        }
    };

    let is_colab = lane == "colab";
    let is_local = lane == "local";
    let host = if is_colab {
        "colab".to_string()
    } else {
        raw_host.unwrap_or_else(|| "local".to_string())
    };

    let colab_opts = args.colab.clone().unwrap_or_default();
    if !is_colab {
        if colab_opts.gpu.is_some()
            || colab_opts.high_mem
            || colab_opts.cu_cap.is_some()
            || colab_opts.provision_timeout.is_some()
            || !colab_opts.sync_in.is_empty()
            || !colab_opts.sync_out.is_empty()
        {
            bail!("--gpu, --high-mem, --cu-cap, --provision-timeout, --sync-in, and --sync-out require --lane colab");
        }
    }

    struct ResolvedColabSpec {
        gpu_type: String,
        high_mem: bool,
        cu_cap: f64,
        max_run_secs: u64,
        provision_timeout_secs: u64,
        sync_in: Vec<String>,
        sync_out: Vec<String>,
    }

    let colab_spec = if is_colab {
        if !ws.config.colab.enabled {
            bail!("Colab overflow lane is disabled; set `[colab] enabled = true` in peerswarm.toml to enable --lane colab");
        }
        if args.sync || args.sync_slug.is_some() {
            bail!("--sync / --sync-slug are for SSH remote hosts; use --sync-in / --sync-out with --lane colab");
        }
        let gpu_type = colab_opts
            .gpu
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(ws.config.colab.default_gpu.trim())
            .to_ascii_uppercase();
        if gpu_type.is_empty() {
            bail!("Colab --gpu cannot be empty");
        }
        let cu_cap = colab_opts.cu_cap.unwrap_or(ws.config.colab.default_cu_cap);
        if !cu_cap.is_finite() || cu_cap <= 0.0 {
            bail!("--cu-cap must be a finite positive number (got {cu_cap})");
        }
        let max_run_secs = args.max_run.unwrap_or(ws.config.colab.default_max_run_secs);
        if max_run_secs == 0 {
            bail!("--max-run must be > 0 for --lane colab");
        }
        let provision_timeout_secs = colab_opts
            .provision_timeout
            .unwrap_or(ws.config.colab.provision_timeout_secs);
        if provision_timeout_secs == 0 {
            bail!("--provision-timeout must be > 0");
        }
        let base_wd = args
            .workdir
            .clone()
            .unwrap_or_else(|| std::env::current_dir().unwrap_or_else(|_| ws.repo_root.clone()));
        for spec in &colab_opts.sync_in {
            let (local_p, _) = crate::colab::parse_sync_spec(spec, "--sync-in")?;
            let resolved = if Path::new(&local_p).is_absolute() {
                PathBuf::from(&local_p)
            } else {
                base_wd.join(&local_p)
            };
            if !resolved.exists() {
                bail!(
                    "--sync-in local source '{}' does not exist",
                    resolved.display()
                );
            }
        }
        for spec in &colab_opts.sync_out {
            let _ = crate::colab::parse_sync_spec(spec, "--sync-out")?;
        }
        Some(ResolvedColabSpec {
            gpu_type,
            high_mem: colab_opts.high_mem,
            cu_cap,
            max_run_secs,
            provision_timeout_secs,
            sync_in: colab_opts.sync_in,
            sync_out: colab_opts.sync_out,
        })
    } else {
        None
    };

    if args.sync_slug.is_some() && !args.sync {
        bail!("--sync-slug requires --sync");
    }
    // `--sync` to this machine has nothing to copy: the local job runs in its own workdir.
    let sync = args.sync && !(is_local && self_host_as_local);
    if sync && is_local {
        bail!("--sync requires a remote --host");
    }

    let has_nonempty_locks = args.locks.iter().any(|l| !l.trim().is_empty());
    if args.exclusive && !has_nonempty_locks {
        bail!("--exclusive requires at least one lock via --locks");
    }

    let (canonical_locks, exec_locks) = if has_nonempty_locks {
        let parsed = ws.parse_resource_request(&args.locks)?;
        if args.exclusive && parsed.has_pool_counts() {
            bail!("--exclusive cannot be combined with counted pool requests (<pool>:<N>)");
        }
        let exec_toks = exec_lock_tokens_preserving_legacy_aliases(ws, &parsed);
        (parsed.canonical_tokens, exec_toks)
    } else {
        (Vec::new(), Vec::new())
    };

    let lease_wait_secs = durable_lease_wait(&canonical_locks, args.wait)?;

    // Item #85 (N6): `--lane colab` manages its own concurrency via `[colab] max_concurrent_jobs`
    // and does not accept local/SSH resource locks.
    if is_colab && !canonical_locks.is_empty() {
        bail!(
            "--lane colab manages capacity via [colab] max_concurrent_jobs and does not accept --locks [{}] (omit --locks for Colab jobs)",
            canonical_locks.join(", ")
        );
    }

    // Fail-closed host-scoped lock validation (Item #85): remote jobs (--host <remote>) must
    // never acquire coordinator-local locks (e.g. build, cpu-gate, gpu0, gpu1, sparks) or
    // another remote host's locks.
    if !is_local && !canonical_locks.is_empty() {
        crate::resource::validate_locks_for_remote_host(ws, &host, &canonical_locks)?;
    }

    // Item #85 (I1): refuse multi-lock requests that combine a `pressure_check` resource with
    // any other lock so pressure delays on one host can never stall unrelated resources.
    if !canonical_locks.is_empty() {
        crate::resource::validate_pressure_lock_combination(ws, &canonical_locks)?;
    }

    let capped_build_jobs =
        crate::resource::effective_default_build_jobs(ws, &canonical_locks).map(|max_jobs| {
            let existing = std::env::var("CARGO_BUILD_JOBS").ok();
            crate::resource::clamp_build_jobs(existing.as_deref(), max_jobs)
        });

    let exec_mode = if is_colab {
        "colab"
    } else if is_local {
        "local"
    } else if !canonical_locks.is_empty() {
        "remote_supervised"
    } else {
        "remote_direct"
    };
    let is_remote_supervised = exec_mode == "remote_supervised";
    let use_local_supervisor = exec_mode != "remote_direct";
    // Resolve a usable, stable local pathname before allocating any job row or
    // touching remote sync/dispatch. Remote-direct jobs use the remote command
    // path, not this local supervisor binary.
    let ps_exe = use_local_supervisor.then(resolve_peerswarm_exe).transpose()?;

    // Local pre-registration validation for --sync: verify clean source repo + complete recursive
    // gitlink manifest BEFORE making any SSH compatibility check or inserting a durable job row,
    // bounded by the same overall sync deadline (Review #267 NIT 10).
    let sync_plan = if sync {
        let sync_deadline = Instant::now() + Duration::from_secs(configured_sync_timeout_secs());
        let sync_slug_raw = args.sync_slug.as_deref().unwrap_or(&slug);
        let sync_slug = sanitize_unit_slug(sync_slug_raw);
        if sync_slug.is_empty() {
            bail!("--sync-slug must contain alphanumeric characters");
        }
        let peer_slug = sanitize_unit_slug(args.peer_id.as_deref().unwrap_or("shared"));
        let peer_slug = if peer_slug.is_empty() {
            "shared".to_string()
        } else {
            peer_slug
        };
        let source_dir = args
            .workdir
            .clone()
            .unwrap_or_else(|| std::env::current_dir().unwrap_or_else(|_| ws.repo_root.clone()));
        let snapshot = inspect_local_git_tree(&source_dir, sync_deadline)?;
        Some((snapshot, peer_slug, sync_slug, sync_deadline))
    } else {
        None
    };

    // Council #36 Pre-B1 / Review #267 I1: Per-host coordinator-to-worker protocol/feature
    // compatibility check (defaults to `Required` for every host/alias unless explicitly set to
    // `worker_compat = "legacy"` by exact host name in `[[remote_hosts]]`).
    // Runs BEFORE any job row, lease, `--sync` transfer, worker write, or remote unit creation!
    let remote_compat_policy = if !is_local && !is_colab {
        let policy = crate::worker_compat::remote_worker_compat_policy(ws, &host);
        match policy {
            WorkerCompatPolicy::Required => {
                // Review #283 NIT 3: catch SIGTERM/SIGINT/SIGHUP during C1 so stopping `job run`
                // immediately kills & reaps the SSH process group without leaving an orphan SSH.
                let _c1_sig_guard = ScopedC1SignalGuard::install();
                match crate::worker_compat::probe_remote_worker_compat_with_interrupt(
                    ws,
                    &host,
                    Duration::from_secs(crate::worker_compat::WORKER_COMPAT_PROBE_TIMEOUT_SECS),
                    Some(&C1_COMPAT_SIGNAL),
                ) {
                    Ok(_) => {
                        check_c1_late_signal(&host)?;
                    }
                    Err(crate::worker_compat::WorkerCompatProbeError::Interrupted(sig)) => {
                        // Consume handled signal so `_c1_sig_guard`'s `Drop` does not re-raise it
                        // after we already cleaned up SSH and are returning a clean Err (Review #311 NIT 1).
                        C1_COMPAT_SIGNAL.swap(0, Ordering::SeqCst);
                        bail!(
                            "[peerswarm-worker-compat] compatibility check for host '{host}' interrupted by signal {sig}; \
                             SSH probe cleaned up before creating any job row, lease, or sync"
                        );
                    }
                    Err(crate::worker_compat::WorkerCompatProbeError::Failed(err)) => {
                        return Err(err);
                    }
                }
            }
            WorkerCompatPolicy::Legacy => {
                eprintln!(
                    "[peerswarm-worker-compat] host '{host}' uses worker_compat=legacy (skipping coordinator/unit worker-compat checks)"
                );
            }
        }
        Some(policy)
    } else {
        None
    };

    let mut workdir = args
        .workdir
        .clone()
        .unwrap_or_else(|| {
            if is_local || is_colab {
                std::env::current_dir().unwrap_or_else(|_| ws.repo_root.clone())
            } else {
                PathBuf::from(".")
            }
        })
        .display()
        .to_string();

    let stamp = Utc::now().format("%Y%m%d-%H%M%S").to_string();
    // The remote receipt is bound to a fresh launch generation, including across a
    // restored coordinator DB or reuse of the same name within a timestamp second.
    // The suffix also version-marks receipts without changing the DB schema or worker
    // protocol. Already queued/running pre-upgrade units retain their old format.
    // The generation is persisted as part of every new job's unit identity.
    // Remote receipt format already uses this suffix; local integer receipts
    // stay unchanged. Never reuse a generation for a retry or DB restore.
    let job_generation = uuid::Uuid::new_v4().simple().to_string();
    let stamp = format!("{stamp}-r1-{job_generation}");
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

    let (launcher_pid, launcher_ticks) = current_pid_and_ticks();
    // Unlocked `remote_direct` jobs start in `'staging'` while `--sync` and `probe_remote_layout`
    // run so the collector can never prematurely finalize a not-yet-dispatched job; dispatch
    // requires an atomic `'staging' -> 'running'` CAS right before SSH launch.
    let initial_status = if use_local_supervisor {
        "running"
    } else {
        "staging"
    };

    // Register durable job row FIRST to allocate the unique monotonic `job_id` before any
    // remote sync materialization or launch (ensures immutable per-job generations and durable
    // failure recording if sync/probe/launch fails). Re-check explicit `--retries` 1-to-1
    // uniqueness atomically inside ImmediateTx so concurrent launches cannot fork a chain.
    let job_id = {
        let tx = ImmediateTx::begin(conn)?;
        if let Some(prev_id) = args.retried_from_job_id {
            if let Some(existing_succ) = conn
                .query_row(
                    "SELECT id FROM jobs WHERE retried_from_job_id = ?1 LIMIT 1",
                    params![prev_id],
                    |r| r.get::<_, i64>(0),
                )
                .optional()?
            {
                bail!(
                    "--retries job #{prev_id} is already explicitly retried by job #{existing_succ}"
                );
            }
        }
        if let Some(ref cspec) = colab_spec {
            let max_conc = ws.config.colab.max_concurrent_jobs.max(1) as i64;
            // Hold concurrency capacity until remote absence is POSITIVELY verified
            // (`teardown_verified = 1`). Dead supervisors and `teardown_unverified` rows
            // continue holding a slot until verified absent via `job stop`, `colab reap`,
            // or the orphan watchdog!
            let held_count: i64 = conn.query_row(
                "SELECT COUNT(*)
                   FROM colab_jobs
                  WHERE teardown_verified = 0
                     OR state IN ('provisioning', 'running', 'tearing_down', 'teardown_unverified')",
                [],
                |r| r.get(0),
            )?;
            if held_count >= max_conc {
                bail!(
                    "Colab concurrency cap reached ({held_count}/{max_conc} active or teardown-unverified Colab jobs); wait for running jobs to finish or verify/reap unverified sessions via `peerswarm colab reap`"
                );
            }
            let _ = cspec;
        }
        conn.execute(
            "INSERT INTO jobs
                (name, unit_name, host, peer_id, item_id, workdir, locks_json, command,
                 brief_path, log_path, exit_file, status, notify_master, started_at, last_checked_at,
                 exec_mode, ticket_seq, remote_phase, cancel_requested, terminate_requested,
                 launcher_pid, launcher_pid_start_ticks, remote_units_dir, retried_from_job_id)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?14, ?15, NULL, ?16, 0, 0, ?17, ?18, NULL, ?19)",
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
                initial_status,
                if args.notify_master { 1 } else { 0 },
                started_at,
                exec_mode,
                initial_remote_phase,
                launcher_pid,
                launcher_ticks,
                args.retried_from_job_id,
            ],
        )?;
        let jid = conn.last_insert_rowid();
        append_wip_slots(conn, jid, wip_slots, "")?;
        if let Some(ref cspec) = colab_spec {
            let session_name =
                crate::colab::make_session_name(&ws.config.colab.session_prefix, jid, &slug);
            let config_path = crate::colab::job_colab_config_path(ws, jid);
            conn.execute(
                "INSERT INTO colab_jobs
                    (job_id, session_name, endpoint, config_path, gpu_type, high_mem,
                     cu_cap, max_run_secs, state, created_at, teardown_verified)
                 VALUES (?1, ?2, NULL, ?3, ?4, ?5, ?6, ?7, 'provisioning', ?8, 0)",
                params![
                    jid,
                    session_name,
                    config_path.display().to_string(),
                    cspec.gpu_type,
                    if cspec.high_mem { 1 } else { 0 },
                    cspec.cu_cap,
                    cspec.max_run_secs as i64,
                    started_at,
                ],
            )?;
        }
        tx.commit()?;
        jid
    };

    if remote_compat_policy == Some(WorkerCompatPolicy::Legacy) {
        let _ = log_event(
            conn,
            "job.worker_compat_legacy",
            args.peer_id.as_deref().unwrap_or("operator"),
            &format!(
                "Job #{job_id} '{slug}' on host '{host}' enqueued under explicit worker_compat=legacy (compat checks skipped)"
            ),
            Some(&serde_json::json!({
                "job_id": job_id,
                "name": slug,
                "host": host,
                "phase": "enqueue",
                "worker_compat": "legacy",
            })),
        );
    }

    // If --sync is enabled, materialize an immutable per-job generation `tasks/<slug>/j<job_id>`
    // with bounded overall deadline, and record the resolved remote workdir & remote_units_dir.
    let mut resolved_remote_layout: Option<RemoteLayout> = None;
    if let Some((snapshot, peer_slug, sync_slug, sync_deadline)) = sync_plan {
        match sync_git_to_remote(
            ws,
            &host,
            &snapshot,
            &peer_slug,
            &sync_slug,
            job_id,
            sync_deadline,
        ) {
            Ok(sync_res) => {
                workdir = sync_res.worktree_path.clone();
                let layout = RemoteLayout {
                    remote_units_dir: sync_res.remote_units_dir.clone(),
                    remote_repo_root: Some(sync_res.remote_repo_root.clone()),
                    remote_state_dir: Some(sync_res.remote_state_dir.clone()),
                };
                if use_local_supervisor {
                    conn.execute(
                        "UPDATE jobs SET workdir = ?1, remote_units_dir = ?2, last_checked_at = ?3 WHERE id = ?4",
                        params![workdir, layout.remote_units_dir, now_iso(), job_id],
                    )?;
                } else {
                    let exact_log = format!("{host}:{}/{unit_base}.log", layout.remote_units_dir);
                    let exact_exit = format!("{host}:{}/{unit_base}.exit", layout.remote_units_dir);
                    conn.execute(
                        "UPDATE jobs SET workdir = ?1, log_path = ?2, exit_file = ?3, remote_units_dir = ?4, last_checked_at = ?5 WHERE id = ?6",
                        params![
                            workdir,
                            exact_log,
                            exact_exit,
                            layout.remote_units_dir,
                            now_iso(),
                            job_id
                        ],
                    )?;
                }
                resolved_remote_layout = Some(layout);
            }
            Err(err) => {
                // Redact any secrets/tokens before persisting sync failure diagnostics to the
                // local job log file and event log, so `peerswarm job logs <id>` and Dashboard
                // `/api/job-log` (or raw artifact preview) surface the redacted error for both
                // locked (`remote_supervised`) and unlocked (`remote_direct`) jobs whenever the
                // local log file can be written.
                let raw_err = format!("{err:#}");
                let safe_err = crate::sessions::redact_secrets_for_workspace(ws, &raw_err);
                let diag = format!(
                    "[peerswarm-job #{job_id} {unit_name}] sync_failed {} host={host}\nGit --sync failed: {safe_err}\n",
                    now_iso()
                );
                let target_log = if let Some(ref lp) = log_full {
                    Some(lp.clone())
                } else {
                    artifact::today_dir(ws)
                        .ok()
                        .map(|d| d.join(format!("job-{slug}-{stamp}.log")))
                };
                if let Some(lp) = target_log {
                    if let Some(parent) = lp.parent() {
                        let _ = std::fs::create_dir_all(parent);
                    }
                    if std::fs::write(&lp, &diag).is_ok() {
                        let rel = lp
                            .strip_prefix(&ws.work_dir)
                            .unwrap_or(&lp)
                            .display()
                            .to_string();
                        let _ = conn.execute(
                            "UPDATE jobs SET log_path = ?1, last_checked_at = ?2 WHERE id = ?3",
                            params![rel, now_iso(), job_id],
                        );
                    }
                }
                mark_launch_failed(conn, job_id, is_remote_supervised);
                let _ = log_event(
                    conn,
                    "job.sync_failed",
                    args.peer_id.as_deref().unwrap_or("operator"),
                    &format!("Git --sync failed for job #{job_id} '{slug}' on {host}: {safe_err}"),
                    Some(&serde_json::json!({
                        "job_id": job_id,
                        "name": slug,
                        "host": host,
                        "error": safe_err,
                    })),
                );
                return Err(anyhow::anyhow!("{safe_err}"));
            }
        }
    }

    if let Some(ps_exe) = ps_exe {
        // A sync/compatibility probe may have taken time. Refuse before writing
        // a runner if the previously validated pathname has since disappeared.
        if let Err(err) = validate_peerswarm_exe(Path::new(&ps_exe)) {
            mark_launch_failed(conn, job_id, is_remote_supervised);
            return Err(err).context("local job executable became unavailable before launch");
        }
        let today = today.unwrap();
        let log_full = log_full.unwrap();
        let exit_full = exit_full.unwrap();
        let runner_full = runner_full.unwrap();

        let base_exec = if is_colab {
            let cspec = colab_spec.as_ref().expect("colab_spec present for colab lane");
            let mut inner = vec![
                shell_quote(&ps_exe),
                "--root".to_string(),
                shell_quote(&ws.repo_root.display().to_string()),
                "colab".to_string(),
                "_supervise".to_string(),
                "--job-id".to_string(),
                job_id.to_string(),
                "--provision-timeout".to_string(),
                cspec.provision_timeout_secs.to_string(),
            ];
            for si in &cspec.sync_in {
                inner.push("--sync-in".to_string());
                inner.push(shell_quote(si));
            }
            for so in &cspec.sync_out {
                inner.push("--sync-out".to_string());
                inner.push(shell_quote(so));
            }
            inner.push("--".to_string());
            inner.push(cmd_str.clone());
            inner.join(" ")
        } else if is_local {
            cmd_str.clone()
        } else {
            // Remote durable job with coordinator locks: run inside a local supervisor wrapped in
            // `peerswarm resource exec` so ZERO layout/fence/unit SSH calls happen before the
            // coordinator lease is granted (after C1 pre-enqueue `worker-compat` passes when
            // required), and the ticket is durably fenced in SQLite until authoritative remote
            // termination is confirmed (Review #267 NIT 9).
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
        if let Some(wait_secs) = lease_wait_secs {
            let mut r_args = vec![
                shell_quote(&ps_exe),
                "--root".to_string(),
                shell_quote(&ws.repo_root.display().to_string()),
                "resource".to_string(),
                "exec".to_string(),
                "--locks".to_string(),
                shell_quote(&exec_locks.join(",")),
                "--wait".to_string(),
                wait_secs.to_string(),
            ];
            if args.exclusive {
                r_args.push("--exclusive".to_string());
            }
            if args.wait_fenced {
                r_args.push("--wait-fenced".to_string());
            }
            if args.allow_drained {
                r_args.push("--allow-drained".to_string());
            }
            if let Some(mr) = args.max_run {
                r_args.push("--max-run".to_string());
                r_args.push(mr.to_string());
            }
            if is_remote_supervised {
                // Fenced remote leases may extend past local timeouts during network/stop recovery;
                // never backfill ahead of older queued tickets or advertise a finite release_by_epoch.
                r_args.push("--no-backfill".to_string());
            }
            if let Some(ref peer) = args.peer_id {
                r_args.push("--owner".to_string());
                r_args.push(shell_quote(peer));
            }
            r_args.push("--".to_string());
            r_args.push(base_exec);
            exec_line = r_args.join(" ");
        } else if is_local {
            // A local job with no lock has no `resource exec` to enforce --max-run, so `timeout` does (#214).
            if let Some(mr) = args.max_run.filter(|mr| *mr > 0) {
                exec_line = lockless_max_run_exec(mr, &exec_line);
            }
        }

        let local_workdir = if is_local || is_colab {
            workdir.clone()
        } else {
            ws.repo_root.display().to_string()
        };

        // Clean wrapper script (Item #86):
        // - Propagates PEERSWARM_ROOT, PEERSWARM_STATE_DIR, PEERSWARM_CACHES, PEERSWARM_PEER
        // - Saves original systemd unit stdout on FD 3 for compact lifecycle lines ONLY
        //   (`started`, `stopped before launch`, `finished`, `ERROR`) so verbose job output
        //   NEVER duplicates into journald or triggers `user@1000.service` rate-limit drops
        // - Routes 100% of job stdout/stderr directly to `{log_file}` (zero `tee` pipe buffer
        //   loss or SIGPIPE risk on stop/crash; FD 3 closed in child)
        // - Quotes all diagnostic fields safely via printf
        // - Traps TERM/INT/HUP, captures the 80s stop deadline at signal time (safely below
        //   TimeoutStopSec=90s), launches the child in its own process group (`set -m`), forwards
        //   SIGTERM to every non-runner process group in session `$$` (`ps -o pid=,pgid=,stat= -s $$`),
        //   and drains session `$$` until no other process group remains (SIGKILLing stragglers at
        //   the deadline). This lets direct supervisors (`resource exec` / `_remote-exec` /
        //   `_supervise`), `bash -c` chains, and inner `timeout` / `set -m` groups complete cleanup
        //   while `setsid` lock holders stay isolated in separate sessions.
        let item_export = args
            .item_id
            .map(|iid| format!("export PEERSWARM_ITEM_ID={iid}"))
            .unwrap_or_default();
        let build_jobs_export = capped_build_jobs
            .map(|n| format!("export CARGO_BUILD_JOBS={n}"))
            .unwrap_or_default();
        // Review #168 (B1): Propagate test tmux isolation ONLY when test isolation is active
        // (empty in normal production runs -> zero change to production job scripts/units!).
        let test_tmux_env = crate::tmux::test_tmux_isolation_job_env();
        let test_tmux_export = if test_tmux_env.is_empty() {
            String::new()
        } else {
            let mut lines = vec!["unset TMUX TMUX_TMPDIR PEERSWARM_TMUX_SOCKET".to_string()];
            for (k, v) in &test_tmux_env {
                lines.push(format!("export {k}={}", shell_quote(v)));
            }
            lines.join("\n")
        };
        let compat_policy_export = remote_compat_policy
            .map(|p| {
                format!(
                    "export {}={}",
                    crate::worker_compat::ENV_ENQUEUE_WORKER_COMPAT,
                    p.as_str()
                )
            })
            .unwrap_or_default();
        let compat_start_tag = if remote_compat_policy == Some(WorkerCompatPolicy::Legacy) {
            " worker_compat=legacy"
        } else {
            ""
        };
        let lease_wait_start_tag = lease_wait_secs
            .map(|seconds| format!(" lease_wait_secs={seconds}"))
            .unwrap_or_default();
        let script = format!(
            r#"#!/usr/bin/env bash
set -uo pipefail
export PEERSWARM_ROOT={root}
export PEERSWARM_STATE_DIR={state_dir}
export PEERSWARM_CACHES={caches}
export PEERSWARM_JOB_ID={job_id}
export PEERSWARM_JOB_UNIT={unit_q}
{ephemeral_export}
{peer_export}
{item_export}
{build_jobs_export}
{compat_policy_export}
{test_tmux_export}
exec 3>&1
if ! ( mkdir -p {log_dir} && : >>{log_file} ) 2>/dev/null; then
    printf '[peerswarm-job #%s %s] ERROR: failed opening log file %s\n' {job_id} {unit_q} {log_file} >&3 2>/dev/null || true
    ( printf '1\n' > {exit_file}.tmp && mv -f {exit_file}.tmp {exit_file} ) 2>/dev/null || true
    {ps_exe} --root {root} job _finish {job_id} --exit-code 1 >/dev/null 2>&1 || true
    exec 3>&-
    exit 1
fi
exec >>{log_file} 2>&1
_START_LINE="$(printf '[peerswarm-job #%s %s] started %s host=%s workdir=%s%s%s' {job_id} {unit_q} "$(date -Is)" {host_q} {wd_q} {compat_start_tag_q} {lease_wait_start_tag_q})"
printf '%s\n' "$_START_LINE"
printf '%s\n' "$_START_LINE" >&3 2>/dev/null || true
RUNNER_SID=""
RUNNER_PGID=""
IFS=$' \t\n' read -r RUNNER_SID RUNNER_PGID <<< "$(ps -o sid=,pgid= -p $$ 2>/dev/null || true)" || true
[ -n "$RUNNER_PGID" ] || RUNNER_PGID=$$
CHILD_PID=""
CHILD_REAPED=0
SIGNALED=0
STOP_REQUESTED=0
CHILD_SIGNALED=0
STOP_DEADLINE=""
session_job_pgids() {{
    local _ps_out _p _g _st _seen=" " _pgids=""
    if [ "$RUNNER_SID" = "$$" ] && _ps_out="$(ps -o pid=,pgid=,stat= -s "$$" 2>/dev/null)"; then
        while IFS=$' \t' read -r _p _g _st; do
            [ -n "${{_p:-}}" ] || continue
            [ "$_p" != "$$" ] || continue
            [ -n "${{_g:-}}" ] && [ "$_g" != "$RUNNER_PGID" ] || continue
            case "${{_st:-}}" in Z*) continue ;; esac
            case "$_seen" in
                *" $_g "*) ;;
                *)
                    _seen="${{_seen}}${{_g}} "
                    _pgids="${{_pgids:+$_pgids }}$_g"
                    ;;
            esac
        done <<< "$_ps_out"
    elif [ -n "$CHILD_PID" ] && kill -0 -- "-$CHILD_PID" 2>/dev/null; then
        _pgids="$CHILD_PID"
    fi
    printf '%s' "$_pgids"
}}
signal_job_session() {{
    local _sig="$1" _pgids _pg
    [ -n "$CHILD_PID" ] || return 0
    set +m
    if [ "$_sig" = "TERM" ]; then
        CHILD_SIGNALED=1
    fi
    _pgids="$(session_job_pgids)"
    if [ -n "$_pgids" ]; then
        for _pg in $_pgids; do
            kill "-$_sig" -- "-$_pg" 2>/dev/null || true
        done
    elif [ "$RUNNER_SID" != "$$" ] && [ "$CHILD_REAPED" -eq 0 ]; then
        kill "-$_sig" "$CHILD_PID" 2>/dev/null || true
    fi
}}
on_signal() {{
    SIGNALED=1
    STOP_REQUESTED=1
    if [ -z "$STOP_DEADLINE" ]; then
        STOP_DEADLINE=$((SECONDS + 80))
    fi
    signal_job_session TERM
}}
trap 'on_signal' TERM INT HUP
if [ "$STOP_REQUESTED" -eq 1 ]; then
    STATUS=143
    _STOP_LINE="$(printf '[peerswarm-job #%s %s] stopped before launch %s exit=%s' {job_id} {unit_q} "$(date -Is)" "$STATUS")"
    printf '%s\n' "$_STOP_LINE"
    printf '%s\n' "$_STOP_LINE" >&3 2>/dev/null || true
    if ! ( printf '%s\n' "$STATUS" > {exit_file}.tmp && mv -f {exit_file}.tmp {exit_file} ); then
        printf '[peerswarm-job #%s %s] ERROR: failed publishing exit file %s\n' {job_id} {unit_q} {exit_file} >&3 2>/dev/null || true
    fi
    {ps_exe} --root {root} job _finish {job_id} --exit-code "$STATUS" >/dev/null 2>&1 || true
    exec 3>&-
    exit "$STATUS"
fi
set +e
# Own process group; without -m, bash also starts a background command with INT and QUIT ignored.
set -m
{exec_line} </dev/null 3>&- &
CHILD_PID=$!
set +m
if [ "$STOP_REQUESTED" -eq 1 ] && [ "$CHILD_SIGNALED" -eq 0 ]; then
    signal_job_session TERM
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
CHILD_REAPED=1
if [ "$STOP_REQUESTED" -eq 1 ]; then
    if [ -z "$STOP_DEADLINE" ]; then
        STOP_DEADLINE=$((SECONDS + 80))
    fi
    while [ "$SECONDS" -lt "$STOP_DEADLINE" ] && [ -n "$(session_job_pgids)" ]; do
        sleep 0.1
    done
    if [ -n "$(session_job_pgids)" ]; then
        signal_job_session KILL
    fi
fi
CHILD_PID=""
set -e
if ! ( printf '%s\n' "$STATUS" > {exit_file}.tmp && mv -f {exit_file}.tmp {exit_file} ); then
    printf '[peerswarm-job #%s %s] ERROR: failed publishing exit file %s\n' {job_id} {unit_q} {exit_file} >&3 2>/dev/null || true
    printf '[peerswarm-job #%s %s] ERROR: failed publishing exit file %s\n' {job_id} {unit_q} {exit_file} >&2 || true
    STATUS=1
fi
_END_LINE="$(printf '[peerswarm-job #%s %s] finished %s exit=%s' {job_id} {unit_q} "$(date -Is)" "$STATUS")"
printf '%s\n' "$_END_LINE"
printf '%s\n' "$_END_LINE" >&3 2>/dev/null || true
{ps_exe} --root {root} job _finish {job_id} --exit-code "$STATUS" >/dev/null 2>&1 || true
exec 3>&-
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
            item_export = item_export,
            build_jobs_export = build_jobs_export,
            compat_policy_export = compat_policy_export,
            test_tmux_export = test_tmux_export,
            log_dir = shell_quote(&today.display().to_string()),
            log_file = shell_quote(&log_full.display().to_string()),
            exit_file = shell_quote(&exit_full.display().to_string()),
            job_id = job_id,
            unit_q = shell_quote(&unit_name),
            // For a remote supervisor this local script only dispatches; the
            // actual worker environment is generated in build_remote_unit_command.
            ephemeral_export = if is_local && !is_colab {
                format!("export PEERSWARM_JOB_GEN={}\nexport PEERSWARM_JOB_WORKSPACE={}\nexport PEERSWARM_WIP_REGISTRAR={}",
                    shell_quote(&job_generation), shell_quote(&crate::ephemeral::workspace_id(ws)), shell_quote(&ps_exe))
            } else { "unset PEERSWARM_JOB_GEN PEERSWARM_JOB_WORKSPACE PEERSWARM_WIP_REGISTRAR".to_string() },
            host_q = shell_quote(&host),
            wd_q = shell_quote(&workdir),
            compat_start_tag_q = shell_quote(compat_start_tag),
            lease_wait_start_tag_q = shell_quote(&lease_wait_start_tag),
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

        // Re-check durable job state right before spawning local supervisor (in case `job stop`
        // canceled this job while `--sync` was in progress).
        {
            let cur = get_job(conn, job_id)?;
            if cur.status != "running" || cur.cancel_requested {
                bail!(
                    "job #{job_id} was canceled or finalized before launch (status={}); refusing spawn",
                    cur.status
                );
            }
        }

        if let Err(err) = validate_peerswarm_exe(Path::new(&ps_exe)) {
            mark_launch_failed(conn, job_id, is_remote_supervised);
            return Err(err).context("local job executable became unavailable before dispatch");
        }
        let launched_pid: Option<i64> = if systemd_user_available() {
            let mut srun_args: Vec<String> = vec![
                "--user".into(),
                "--unit".into(),
                unit_base.clone(),
                "--collect".into(),
                "--expand-environment=no".into(),
                // Use `KillMode=mixed` (Item #1797): `runner_full` runs as session leader (`sid == $$`),
                // launches its direct child in a separate process group (`set -m`), traps TERM/INT/HUP,
                // anchors an 80s stop deadline at signal time (below `TimeoutStopSec=90s`), forwards
                // SIGTERM to every non-runner process group in session `$$`, and drains session `$$`
                // (SIGKILLing any remaining session groups at the deadline) before running `_finish`.
                // This lets direct scripts, `bash -c` chains, and inner `timeout` / `set -m` groups run
                // EXIT/TERM cleanup (stop remote containers, `resource drop`) while `setsid` lock
                // holders (`peerswarm resource hold`) stay isolated in separate sessions; once MainPID
                // exits or `TimeoutStopSec=90s` elapses, systemd SIGKILLs every remaining process in
                // the unit's control group.
                "--property=KillMode=mixed".into(),
                "--property=TimeoutStopSec=90s".into(),
                format!("--setenv=PATH={path_env}"),
                format!("--setenv=HOME={home_env}"),
                format!("--setenv=PEERSWARM_STATE_DIR={state_dir_env}"),
                format!("--setenv=PEERSWARM_JOB_ID={job_id}"),
                format!("--setenv=PEERSWARM_JOB_UNIT={unit_name}"),
            ];
            if is_local && !is_colab {
                let receipt = format!("{}.ephemeral", exit_full.display());
                if let Some(property) = crate::ephemeral::stop_post_property(ws, job_id, &unit_name, &receipt) {
                    srun_args.push(property);
                }
            }
            if let Some(iid) = args.item_id {
                srun_args.push(format!("--setenv=PEERSWARM_ITEM_ID={iid}"));
            }
            if let Some(bj) = capped_build_jobs {
                srun_args.push(format!("--setenv=CARGO_BUILD_JOBS={bj}"));
            }
            for (k, v) in &test_tmux_env {
                srun_args.push(format!("--setenv={k}={v}"));
            }
            srun_args.push(format!("--working-directory={local_workdir}"));
            srun_args.push("--description".into());
            srun_args.push(unit_desc.clone());
            srun_args.push(runner_full.to_str().unwrap_or("").into());
            let out = match Command::new("systemd-run").args(&srun_args).output()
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
            let mut setsid_cmd = Command::new("setsid");
            setsid_cmd
                .arg(&runner_full)
                .current_dir(&local_workdir)
                .env("PEERSWARM_STATE_DIR", &state_dir_env)
                .env("PEERSWARM_JOB_ID", job_id.to_string())
                .env("PEERSWARM_JOB_UNIT", &unit_name);
            if let Some(iid) = args.item_id {
                setsid_cmd.env("PEERSWARM_ITEM_ID", iid.to_string());
            }
            for (k, v) in &test_tmux_env {
                setsid_cmd.env(k, v);
            }
            // systemd starts its units with default signals; do the same here. A caller that
            // ignores INT or QUIT would otherwise pass that on, and a shell cannot undo it (#1818).
            unsafe {
                setsid_cmd.pre_exec(|| {
                    libc::signal(libc::SIGINT, libc::SIG_DFL);
                    libc::signal(libc::SIGQUIT, libc::SIG_DFL);
                    Ok(())
                });
            }
            let child = match setsid_cmd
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

        let launched_pid_ticks = launched_pid.and_then(|p| read_proc_stat(p).map(|s| s.start_ticks));
        conn.execute(
            "UPDATE jobs SET pid = COALESCE(?1, pid), pid_start_ticks = COALESCE(?2, pid_start_ticks) WHERE id = ?3",
            params![launched_pid, launched_pid_ticks, job_id],
        )?;
        if is_remote_supervised {
            // Only advance `starting` -> `queued` (never regress if supervisor already moved past `queued`).
            conn.execute(
                "UPDATE jobs SET remote_phase = 'queued', last_checked_at = ?1 WHERE id = ?2 AND remote_phase = 'starting'",
                params![now_iso(), job_id],
            )?;
        }
    } else {
        // Unlocked remote SSH detached systemd-run --user launch:
        // Probe the exact remote_units_dir + log/exit paths while still in `'staging'`, then
        // atomically CAS `'staging' -> 'dispatching'` BEFORE SSH so collector/stop cannot finalize
        // mid-flight, and promote `'dispatching' -> 'running'` ONLY after SSH launch acks!
        let layout = match resolved_remote_layout {
            Some(l) => l,
            None => {
                match probe_remote_layout(ws, &host, &workdir, Instant::now() + Duration::from_secs(12)) {
                    Ok(l) => l,
                    Err(err) => {
                        mark_launch_failed(conn, job_id, false);
                        return Err(err);
                    }
                }
            }
        };
        let exact_log = format!("{host}:{}/{unit_base}.log", layout.remote_units_dir);
        let exact_exit = format!("{host}:{}/{unit_base}.exit", layout.remote_units_dir);
        if !claim_remote_direct_dispatch(
            conn,
            job_id,
            &exact_log,
            &exact_exit,
            &layout.remote_units_dir,
        )? {
            let cur = get_job(conn, job_id)?;
            bail!(
                "job #{job_id} was canceled or finalized during staging (status={}); refusing remote dispatch",
                cur.status
            );
        }
        let remote_cmd = build_remote_unit_command(
            ws,
            &host,
            remote_compat_policy.unwrap_or(WorkerCompatPolicy::Required),
            &layout,
            &workdir,
            &unit_base,
            &cmd_str,
            false,
            managed_remote_stop_budget(configured_remote_stop_grace_secs()),
            None,
            job_id,
            args.item_id,
        );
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
                let _ = fail_remote_direct_dispatch(conn, job_id);
                return Err(err).with_context(|| format!("failed launching remote job on {host}"));
            }
        };
        if !out.status.success() {
            let _ = fail_remote_direct_dispatch(conn, job_id);
            bail!(
                "remote systemd-run on {host} failed: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            );
        }
        match complete_remote_direct_dispatch(conn, job_id)? {
            RemoteDirectComplete::Running | RemoteDirectComplete::AlreadyTransitioned => {}
            RemoteDirectComplete::CancelRequested => {
                // `stop_job` arrived while SSH launch was in-flight: stop the just-started remote
                // unit and any labelled Docker containers immediately before leaving `'dispatching'`.
                let stop_grace = Duration::from_secs(configured_remote_stop_grace_secs());
                let stop_deadline = Instant::now() + stop_grace;
                match stop_and_verify_remote_unit(&host, &unit_name, stop_grace) {
                    RemoteUnitCheck::ConfirmedEnded { .. } => {
                        let ctr_deadline =
                            stop_deadline.max(Instant::now() + Duration::from_secs(5).min(stop_grace));
                        match crate::docker_teardown::stop_and_verify_remote_job_containers(
                            ws,
                            &host,
                            job_id,
                            &unit_name,
                            ctr_deadline,
                        ) {
                            crate::docker_teardown::DockerTeardownCheck::ConfirmedClear { .. } => {
                                let tx = ImmediateTx::begin(conn)?;
                                let now = now_iso();
                                conn.execute(
                                    "UPDATE jobs
                                        SET status = 'stopped',
                                            finished_at = COALESCE(finished_at, ?1),
                                            last_checked_at = ?1
                                      WHERE id = ?2 AND status = 'dispatching'",
                                    params![now, job_id],
                                )?;
                                tx.commit()?;
                                let _ = log_event(
                                    conn,
                                    "job.stop",
                                    "operator",
                                    &format!(
                                        "Stopped remote job #{job_id} '{slug}' ({unit_name}) canceled during dispatch"
                                    ),
                                    None,
                                );
                                bail!("job #{job_id} was canceled during remote dispatch and stopped cleanly");
                            }
                            other => {
                                let tx = ImmediateTx::begin(conn)?;
                                conn.execute(
                                    "UPDATE jobs SET status = 'running', last_checked_at = ?1 WHERE id = ?2 AND status = 'dispatching'",
                                    params![now_iso(), job_id],
                                )?;
                                tx.commit()?;
                                bail!(
                                    "job #{job_id} was canceled during remote dispatch and unit ended, but remote Docker container teardown returned {other:?}"
                                );
                            }
                        }
                    }
                    other => {
                        // Remote unit could not be confirmed stopped -> promote to `'running'`
                        // with `cancel_requested = 1` so future `stop_job`/collector tracks it!
                        let tx = ImmediateTx::begin(conn)?;
                        conn.execute(
                            "UPDATE jobs SET status = 'running', last_checked_at = ?1 WHERE id = ?2 AND status = 'dispatching'",
                            params![now_iso(), job_id],
                        )?;
                        tx.commit()?;
                        bail!(
                            "job #{job_id} was canceled during remote dispatch, but remote stop verification returned {other:?}"
                        );
                    }
                }
            }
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
            "lease_wait_secs": lease_wait_secs,
            "item_id": args.item_id,
        })),
    )?;

    // Keep board phase honest: starting a durable job attached to an `open` item
    // automatically promotes it to `in_progress` (leaving `review`/`blocked`/`done`/
    // `cancelled` untouched and preserving any existing owner).
    if let Some(item_id) = args.item_id {
        let now = now_iso();
        if let Ok(tx) = ImmediateTx::begin(conn) {
            let promoted = conn
                .execute(
                    "UPDATE items
                     SET status = 'in_progress',
                         owner_peer = COALESCE(owner_peer, ?1),
                         updated_at = ?2
                     WHERE id = ?3 AND status = 'open'",
                    params![args.peer_id.as_deref(), now, item_id],
                )
                .unwrap_or(0);
            if tx.commit().is_ok() && promoted > 0 {
                let _ = log_event(
                    conn,
                    "item.update",
                    args.peer_id.as_deref().unwrap_or("system"),
                    &format!(
                        "Auto-promoted item #{item_id} open -> in_progress on durable job #{job_id} start"
                    ),
                    Some(&serde_json::json!({
                        "item_id": item_id,
                        "job_id": job_id,
                        "status": "in_progress",
                        "auto_promoted": true,
                    })),
                );
            }
        }
        crate::watch::auto_resolve_watches_for_item_action(
            conn,
            args.peer_id.as_deref(),
            item_id,
            "job start",
            false,
        );
    }

    if let Some(seconds) = lease_wait_secs {
        // Keep JSON stdout compatible; submission visibility also works for
        // callers using --json. The runner startup line and job.start event
        // retain the effective wait as a durable receipt.
        eprintln!("Durable job #{job_id}: resource lease wait {seconds}s (separate from --max-run)");
    }
    Ok((get_job(conn, job_id)?, remote_compat_policy))
}

#[derive(Debug, Clone)]
pub(crate) struct RemoteLayout {
    pub(crate) remote_units_dir: String,
    pub(crate) remote_repo_root: Option<String>,
    pub(crate) remote_state_dir: Option<String>,
}

pub(crate) struct RemoteLeaseEnv<'a> {
    pub(crate) locks_csv: &'a str,
    pub(crate) fence_id: &'a str,
    pub(crate) remote_host: &'a str,
    pub(crate) claim_dir: &'a str,
    pub(crate) parent_alloc_slots_json: &'a str,
    pub(crate) parent_exclusive: bool,
    pub(crate) parent_release_by_epoch: Option<f64>,
    pub(crate) compat_prefix: Option<&'a str>,
    pub(crate) default_build_jobs: Option<u32>,
}

fn state_dir_basename(ws: &Workspace) -> &str {
    Path::new(&ws.config.project.state_dir)
        .file_name()
        .and_then(|s| s.to_str())
        .filter(|s| !s.is_empty())
        .unwrap_or("peerswarm.state")
}

/// Derive canonical `RemoteLayout` from an already-persisted `remote_units_dir` (e.g. from `--sync`)
/// without an extra SSH round-trip.
fn layout_from_persisted_units_dir(ws: &Workspace, remote_units_dir: &str) -> RemoteLayout {
    let state_name = state_dir_basename(ws);
    let suffix = format!("/{state_name}/work/data/remote-units");
    if let Some(repo_prefix) = remote_units_dir.strip_suffix(&suffix) {
        if !repo_prefix.is_empty() {
            return RemoteLayout {
                remote_units_dir: remote_units_dir.to_string(),
                remote_repo_root: Some(repo_prefix.to_string()),
                remote_state_dir: Some(format!("{repo_prefix}/{state_name}")),
            };
        }
    }
    RemoteLayout {
        remote_units_dir: remote_units_dir.to_string(),
        remote_repo_root: None,
        remote_state_dir: None,
    }
}

/// Resolve the persisted claim/artifact directory for reconciliation & exit-file reads.
/// - Legacy pre-migration rows (`remote_units_dir == None`) conservatively use `"/tmp"` so
///   staged rollout of `peerswarm.state/` on a remote host NEVER shifts an in-flight job's claim
///   namespace mid-lifecycle.
/// - Corrupted/non-absolute `Some(...)` fails closed so reconciliation retains the allocation.
fn reconcile_remote_units_dir(job: &JobRecord) -> Result<&str> {
    match job.remote_units_dir.as_deref() {
        None => Ok("/tmp"),
        Some(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() || !trimmed.starts_with('/') {
                bail!(
                    "job #{} has invalid persisted remote_units_dir {:?}",
                    job.id,
                    s
                );
            }
            Ok(trimmed)
        }
    }
}

/// One-shot bounded SSH probe to decide a remote job's canonical `remote_units_dir`, `PEERSWARM_ROOT`,
/// and `PEERSWARM_STATE_DIR` ONCE before dispatch so the exact resolved path is persisted immutably
/// in `jobs.remote_units_dir` and reused by launch, cancellation, log retrieval, and reconciliation.
fn probe_remote_layout(
    ws: &Workspace,
    host: &str,
    workdir: &str,
    deadline: Instant,
) -> Result<RemoteLayout> {
    let state_name = state_dir_basename(ws);
    let proj_name = ws.config.project.name.trim();
    let state_q = shell_quote(state_name);
    let wd_q = shell_quote(workdir);
    let proj_check = if !proj_name.is_empty() && proj_name != "cuteafd" {
        let proj_q = shell_quote(proj_name);
        format!(
            "if [ -z \"$_ps_state\" ] && [ -d \"$HOME/Developer/\"{proj_q}\"/\"{st_q} ]; then _ps_repo=\"$(cd \"$HOME/Developer/\"{proj_q} && pwd -P)\"; _ps_state=\"$_ps_repo/\"{st_q}; fi; ",
            proj_q = proj_q,
            st_q = state_q,
        )
    } else {
        String::new()
    };
    let script = format!(
        "# PEERSWARM_LAYOUT_PROBE\n\
         _ps_repo=\"\"; _ps_state=\"\"; _ps_wd={wd_q}; \
         if [ \"$_ps_wd\" = \".\" ] || [ -z \"$_ps_wd\" ]; then _ps_cur=\"$PWD\"; else _ps_cur=\"$_ps_wd\"; fi; \
         case \"$_ps_cur\" in /*) ;; *) _ps_cur=\"$PWD/$_ps_cur\" ;; esac; \
         while [ -n \"$_ps_cur\" ] && [ \"$_ps_cur\" != \"/\" ]; do \
           if [ -d \"$_ps_cur/\"{st_q} ]; then _ps_repo=\"$(cd \"$_ps_cur\" && pwd -P)\"; _ps_state=\"$_ps_repo/\"{st_q}; break; fi; \
           if [ \"$(basename \"$_ps_cur\")\" = {st_q} ] && [ -d \"$_ps_cur\" ]; then _ps_state=\"$(cd \"$_ps_cur\" && pwd -P)\"; _ps_repo=\"$(dirname \"$_ps_state\")\"; break; fi; \
           _ps_next=\"$(dirname \"$_ps_cur\")\"; [ \"$_ps_next\" = \"$_ps_cur\" ] && break; _ps_cur=\"$_ps_next\"; \
         done; \
         {proj_check}\
         if [ -z \"$_ps_state\" ] && [ -d \"$HOME/Developer/cuteafd/\"{st_q} ]; then _ps_repo=\"$(cd \"$HOME/Developer/cuteafd\" && pwd -P)\"; _ps_state=\"$_ps_repo/\"{st_q}; fi; \
         if [ -n \"$_ps_state\" ]; then \
           printf 'REMOTE_UNITS_DIR=%s/work/data/remote-units\\n' \"$_ps_state\"; \
           printf 'REMOTE_STATE_DIR=%s\\n' \"$_ps_state\"; \
           [ -n \"$_ps_repo\" ] && printf 'REMOTE_REPO_ROOT=%s\\n' \"$_ps_repo\"; \
         else \
           printf 'REMOTE_UNITS_DIR=/tmp\\n'; \
         fi",
        wd_q = wd_q,
        st_q = state_q,
        proj_check = proj_check,
    );
    let Some(out) = run_ssh_bounded(host, &script, deadline) else {
        bail!("remote layout probe on {host} timed out or failed to spawn");
    };
    if !out.status.success() {
        bail!(
            "remote layout probe on {host} failed (exit {:?}): {}",
            out.status.code(),
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    let stdout = String::from_utf8_lossy(&out.stdout);
    let mut remote_units_dir: Option<String> = None;
    let mut remote_repo_root: Option<String> = None;
    let mut remote_state_dir: Option<String> = None;
    for line in stdout.lines() {
        if let Some(v) = line.strip_prefix("REMOTE_UNITS_DIR=") {
            let t = v.trim();
            if !t.is_empty() {
                remote_units_dir = Some(t.to_string());
            }
        } else if let Some(v) = line.strip_prefix("REMOTE_REPO_ROOT=") {
            let t = v.trim();
            if !t.is_empty() {
                remote_repo_root = Some(t.to_string());
            }
        } else if let Some(v) = line.strip_prefix("REMOTE_STATE_DIR=") {
            let t = v.trim();
            if !t.is_empty() {
                remote_state_dir = Some(t.to_string());
            }
        }
    }
    let Some(rdir) = remote_units_dir else {
        bail!("remote layout probe on {host} returned no REMOTE_UNITS_DIR (stdout={stdout:?})");
    };
    if !rdir.starts_with('/') {
        bail!("remote layout probe on {host} returned non-absolute REMOTE_UNITS_DIR={rdir:?}");
    }
    Ok(RemoteLayout {
        remote_units_dir: rdir,
        remote_repo_root,
        remote_state_dir,
    })
}

// Preserve the original outer stop budget; reserve time for the cleanup hook
// within it. Explicit very short grace periods may leave no safe hook budget;
// in that case discovery backstop remains available and no release is inferred.
fn managed_remote_stop_budget(grace: u64) -> u64 {
    if grace >= 15 {
        grace.saturating_sub(10).min(60)
    } else {
        grace.saturating_sub(1).max(1)
    }
}

fn managed_remote_hook_budget(stop_budget: u64) -> u64 {
    // Leave a minimum of five seconds for stopping the payload and reserve
    // at least one second plus the two-second outer timeout kill grace.
    let hook = stop_budget
        .saturating_sub(5)
        .min(crate::ephemeral::HOOK_TOTAL_SECS);
    if hook >= 3 { hook } else { 0 }
}

/// Build the remote shell command that launches `systemd-run --user` on the target host using
/// the EXACT persisted `layout.remote_units_dir` (no runtime filesystem guessing!).
/// When `wait_pipe` is true (used for `remote_supervised` fenced jobs):
/// - Acquires exclusive kernel `flock` on `<rdir>/<unit>.claim/launch.lock`
/// - Refuses with exit 85 if `<rdir>/<unit>.claim/fenced` exists
/// - Atomically writes `<rdir>/<unit>.claim/active_fence` with `<job_id>:<ticket_seq>` while held
/// - Forwards `PEERSWARM_HOST_ROLE=worker`, `PEERSWARM_LOCKS_HELD`, `PEERSWARM_REMOTE_FENCE_ID`,
///   `PEERSWARM_REMOTE_HOST`, `PEERSWARM_REMOTE_CLAIM_DIR`, parent slot/exclusivity/deadline metadata,
///   and canonical `PEERSWARM_ROOT`/`PEERSWARM_STATE_DIR` into the remote unit environment.
/// The remote wrapper checks BOTH payload status AND log/exit-file publication so silent
/// artifact-write failures never report exit 0.
#[allow(clippy::too_many_arguments)]
pub(crate) fn build_remote_unit_command(
    ws: &Workspace,
    host: &str,
    compat_policy: WorkerCompatPolicy,
    layout: &RemoteLayout,
    workdir: &str,
    unit_base: &str,
    cmd_str: &str,
    wait_pipe: bool,
    stop_timeout_secs: u64,
    lease_env: Option<&RemoteLeaseEnv<'_>>,
    job_id: i64,
    item_id: Option<i64>,
) -> String {
    let rdir = &layout.remote_units_dir;
    let remote_log = format!("{rdir}/{unit_base}.log");
    let remote_exit = format!("{rdir}/{unit_base}.exit");
    let wait_flags = if wait_pipe { "--wait --pipe " } else { "" };
    let publish_exit = if has_remote_receipt_generation(unit_base) {
        // Literal launch identity, not environment or systemd manager metadata.
        format!(
            "printf 'peerswarm-exit-v1 %s %s %s\\n' {job_id} {} \"$ST\"",
            shell_quote(&format!("{unit_base}.service")),
        )
    } else {
        "printf '%s\\n' \"$ST\"".to_string()
    };
    let publish_exit = format!(
        "{publish_exit} > \"${{PEERSWARM_REMOTE_EXIT}}.tmp\" && mv -f \"${{PEERSWARM_REMOTE_EXIT}}.tmp\" \"$PEERSWARM_REMOTE_EXIT\""
    );
    // Council #36 Pre-B1 / Review #267 I1 & I2:
    // - Under `Required` (default): verify worker compatibility at remote unit startup with an
    //   exact positive verification line + timeout + bounded read BEFORE running the payload.
    // - Under explicit `Legacy` (e.g. kakapo/cassowary until approved cutover): skip the worker
    //   binary check so hosts without `peerswarm` keep working, emitting ONE clear startup log line.
    let guarded_cmd = match compat_policy {
        WorkerCompatPolicy::Required => {
            let startup_compat =
                crate::worker_compat::build_worker_startup_compat_check_snippet(ws, host);
            format!("{startup_compat} && ( {cmd_str} )")
        }
        WorkerCompatPolicy::Legacy => {
            let host_q = shell_quote(host);
            format!(
                "printf '[peerswarm-remote #%s] worker_compat=legacy host=%s (startup compat check skipped by explicit config)\\n' \"${{PEERSWARM_JOB_ID:-?}}\" {host_q}; ( {cmd_str} )"
            )
        }
    };
    // Item #86:
    // - When `wait_pipe` is true (`remote_supervised`), `systemd-run --wait --pipe` binds unit
    //   stdout/stderr directly to the SSH pipe (bypassing remote journald), and the coordinator's
    //   local runner script routes that SSH stream ONLY to the local job log file (not journald).
    //   `tee -a "$PEERSWARM_REMOTE_LOG"` keeps both the remote copy and the live coordinator log.
    // - When `wait_pipe` is false (`remote_direct`), `systemd-run` defaults unit stdout/stderr to
    //   remote journald, so we save FD 3 for compact lifecycle lines ONLY and redirect all job
    //   stdout/stderr directly to `"$PEERSWARM_REMOTE_LOG"` (closing FD 3 in the payload).
    let body = if wait_pipe {
        format!(
            "set +e; ( {cmd} ) 2>&1 | tee -a \"$PEERSWARM_REMOTE_LOG\"; _PS=(\"${{PIPESTATUS[@]}}\"); ST=\"${{_PS[0]:-1}}\"; TEE_ST=\"${{_PS[1]:-1}}\"; if [ \"$ST\" -eq 0 ] && [ \"$TEE_ST\" -ne 0 ]; then ST=\"$TEE_ST\"; fi; if ! ( {publish_exit} ); then echo \"[peerswarm-remote] ERROR: failed publishing remote exit file $PEERSWARM_REMOTE_EXIT\" >&2; exit 1; fi; exit \"$ST\"",
            cmd = guarded_cmd,
        )
    } else {
        format!(
            "exec 3>&1; set +e; if ! ( : >>\"$PEERSWARM_REMOTE_LOG\" ) 2>/dev/null; then ST=1; printf '[peerswarm-remote #%s] ERROR: failed opening remote log %s\\n' \"${{PEERSWARM_JOB_ID:-?}}\" \"$PEERSWARM_REMOTE_LOG\" >&3 2>/dev/null || true; ( {publish_exit} ) 2>/dev/null || true; exec 3>&-; exit \"$ST\"; fi; exec >>\"$PEERSWARM_REMOTE_LOG\" 2>&1; printf '[peerswarm-remote #%s] started %s\\n' \"${{PEERSWARM_JOB_ID:-?}}\" \"$(date -Is)\" >&3 2>/dev/null || true; ( {cmd} ) 3>&-; ST=$?; if ! ( {publish_exit} ); then printf '[peerswarm-remote #%s] ERROR: failed publishing remote exit file %s\\n' \"${{PEERSWARM_JOB_ID:-?}}\" \"$PEERSWARM_REMOTE_EXIT\" >&3 2>/dev/null || true; echo \"[peerswarm-remote] ERROR: failed publishing remote exit file $PEERSWARM_REMOTE_EXIT\" >&2 || true; exec 3>&-; exit 1; fi; printf '[peerswarm-remote #%s] finished %s exit=%s\\n' \"${{PEERSWARM_JOB_ID:-?}}\" \"$(date -Is)\" \"$ST\" >&3 2>/dev/null || true; exec 3>&-; exit \"$ST\"",
            cmd = guarded_cmd,
        )
    };
    let mut extra_setenv = format!(
        " --setenv=PEERSWARM_HOST_ROLE=worker {} {}",
        shell_quote(&format!("--setenv=PEERSWARM_JOB_ID={job_id}")),
        shell_quote(&format!("--setenv=PEERSWARM_JOB_UNIT={unit_base}.service")),
    );
    let unit_name = format!("{unit_base}.service");
    let mut actual_stop_timeout_secs = stop_timeout_secs;
    let cleanup_property = if let Some(gen) = crate::ephemeral::generation(&unit_name) {
        for (key, value) in [("PEERSWARM_JOB_GEN", gen.to_string()),
                             ("PEERSWARM_JOB_WORKSPACE", crate::ephemeral::workspace_id(ws))] {
            extra_setenv.push(' ');
            extra_setenv.push_str(&shell_quote(&format!("--setenv={key}={value}")));
        }
        let hook_budget = managed_remote_hook_budget(stop_timeout_secs);
        crate::ephemeral::stop_post_property_with_budget(
            ws, job_id, &unit_name, &format!("{remote_exit}.ephemeral"), hook_budget,
        )
            .map(|property| {
                actual_stop_timeout_secs = stop_timeout_secs - hook_budget;
                format!("{} ", shell_quote(&property))
            })
            .unwrap_or_default()
    } else {
        // No generation on queued pre-upgrade remote jobs: explicitly clear any
        // stale inherited environment and do not install a cleanup hook.
        extra_setenv.push_str(" --setenv=PEERSWARM_JOB_GEN= --setenv=PEERSWARM_JOB_WORKSPACE=");
        String::new()
    };
    if let Some(iid) = item_id {
        extra_setenv.push(' ');
        extra_setenv.push_str(&shell_quote(&format!("--setenv=PEERSWARM_ITEM_ID={iid}")));
    }
    if let Some(ref repo_root) = layout.remote_repo_root {
        extra_setenv.push(' ');
        extra_setenv.push_str(&shell_quote(&format!("--setenv=PEERSWARM_ROOT={repo_root}")));
    }
    if let Some(ref state_dir) = layout.remote_state_dir {
        extra_setenv.push(' ');
        extra_setenv.push_str(&shell_quote(&format!(
            "--setenv=PEERSWARM_STATE_DIR={state_dir}"
        )));
    }
    if let Some(le) = lease_env {
        extra_setenv.push(' ');
        extra_setenv.push_str(&shell_quote(&format!(
            "--setenv=PEERSWARM_LOCKS_HELD={}",
            le.locks_csv
        )));
        extra_setenv.push(' ');
        extra_setenv.push_str(&shell_quote(&format!(
            "--setenv=PEERSWARM_REMOTE_FENCE_ID={}",
            le.fence_id
        )));
        extra_setenv.push(' ');
        extra_setenv.push_str(&shell_quote(&format!(
            "--setenv=PEERSWARM_REMOTE_HOST={}",
            le.remote_host
        )));
        extra_setenv.push(' ');
        extra_setenv.push_str(&shell_quote(&format!(
            "--setenv=PEERSWARM_REMOTE_CLAIM_DIR={}",
            le.claim_dir
        )));
        extra_setenv.push(' ');
        extra_setenv.push_str(&shell_quote(&format!(
            "--setenv=PEERSWARM_PARENT_ALLOC_SLOTS={}",
            le.parent_alloc_slots_json
        )));
        extra_setenv.push(' ');
        extra_setenv.push_str(&shell_quote(&format!(
            "--setenv=PEERSWARM_PARENT_EXCLUSIVE={}",
            if le.parent_exclusive { "1" } else { "0" }
        )));
        if let Some(rel) = le.parent_release_by_epoch {
            extra_setenv.push(' ');
            extra_setenv.push_str(&shell_quote(&format!(
                "--setenv=PEERSWARM_PARENT_RELEASE_BY_EPOCH={rel:.3}"
            )));
        }
        if let Some(pfx) = le.compat_prefix {
            extra_setenv.push(' ');
            extra_setenv.push_str(&shell_quote(&format!(
                "--setenv={}_LOCKS_HELD={}",
                pfx, le.locks_csv
            )));
        }
        if let Some(bj) = le.default_build_jobs {
            extra_setenv.push(' ');
            extra_setenv.push_str(&shell_quote(&format!("--setenv=CARGO_BUILD_JOBS={bj}")));
        }
    }
    // Remote worker units intentionally keep `KillMode=control-group`: the remote `bash -lc`
    // main process runs the payload in a subshell/pipeline with no signal-forwarding trap, so
    // `KillMode=mixed` would SIGKILL the payload as soon as `bash -lc` dies on SIGTERM without
    // delivering graceful SIGTERM to the payload. Coordinator leases are held inside the
    // coordinator's local supervisor unit (`KillMode=mixed`), never on worker hosts.
    let launch_part = format!(
        "cd {wd} && systemd-run --user --unit={unit} --collect {wait_flags}--expand-environment=no --property=KillMode=control-group --property=TimeoutStopSec={stop_to}s {cleanup_property}--setenv=PATH=\"$PATH\" --setenv=HOME=\"$HOME\" {rlog_env} {rexit_env}{extra_setenv} --working-directory=\"$PWD\" -- /usr/bin/env bash -lc {body}",
        wd = shell_quote(workdir),
        unit = shell_quote(unit_base),
        wait_flags = wait_flags,
        stop_to = actual_stop_timeout_secs,
        cleanup_property = cleanup_property,
        rlog_env = shell_quote(&format!("--setenv=PEERSWARM_REMOTE_LOG={remote_log}")),
        rexit_env = shell_quote(&format!("--setenv=PEERSWARM_REMOTE_EXIT={remote_exit}")),
        extra_setenv = extra_setenv,
        body = shell_quote(&body),
    );
    if wait_pipe {
        let claim_dir = format!("{rdir}/{unit_base}.claim");
        let claim_lock = format!("{claim_dir}/launch.lock");
        let claim_fenced = format!("{claim_dir}/fenced");
        let active_fence = format!("{claim_dir}/active_fence");
        let active_fence_tmp = format!("{claim_dir}/active_fence.tmp");
        let active_marker_step = if let Some(le) = lease_env {
            format!(
                "printf '%s\\n' {fid} > {aftmp} && mv -f {aftmp} {af} || exit {fenced_rc}; trap 'rm -f {af}' EXIT; ",
                fid = shell_quote(le.fence_id),
                aftmp = shell_quote(&active_fence_tmp),
                af = shell_quote(&active_fence),
                fenced_rc = EXIT_REMOTE_CLAIM_FENCED,
            )
        } else {
            String::new()
        };
        format!(
            "mkdir -p {rdir_q} {cdir_q} || exit {fenced_rc}; exec 9>{clock_q} || exit {fenced_rc}; flock -x 9 || exit {fenced_rc}; if [ -f {cfenced_q} ]; then exit {fenced_rc}; fi; {active_marker_step}{launch}",
            rdir_q = shell_quote(rdir),
            cdir_q = shell_quote(&claim_dir),
            clock_q = shell_quote(&claim_lock),
            cfenced_q = shell_quote(&claim_fenced),
            fenced_rc = EXIT_REMOTE_CLAIM_FENCED,
            active_marker_step = active_marker_step,
            launch = launch_part,
        )
    } else {
        format!("mkdir -p {} && {launch_part}", shell_quote(rdir))
    }
}

fn paths_match(a: &Path, b: &Path) -> bool {
    match (a.canonicalize(), b.canonicalize()) {
        (Ok(ca), Ok(cb)) => ca == cb,
        _ => a == b,
    }
}

#[derive(Debug)]
enum PreCheckTransition {
    CanceledBeforeDispatch,
    ReadyToDispatch {
        ticket_seq: i64,
        existing_remote_units_dir: Option<String>,
    },
}

#[derive(Debug)]
enum FenceTransition {
    CanceledBeforeDispatch,
    Fenced {
        ticket_seq: i64,
        locks: Vec<String>,
        alloc_slots: BTreeMap<String, Vec<i64>>,
        exclusive: bool,
        release_by_epoch: Option<f64>,
    },
}

fn retry_remote_exec_db_op<T, F>(conn: &Connection, mut op: F) -> Result<T>
where
    F: FnMut() -> Result<T>,
{
    let deadline = Instant::now() + REMOTE_EXEC_BUSY_MAX_WAIT;
    db::retry_sqlite_busy_bounded_with_sleep(
        REMOTE_EXEC_BUSY_MAX_RETRIES,
        REMOTE_EXEC_BUSY_MAX_WAIT,
        db::SQLITE_BUSY_RETRY_BASE,
        db::SQLITE_BUSY_RETRY_MAX,
        |dur| db::sleep_interruptible_flag(dur, &REMOTE_RECEIVED_SIGNAL),
        || {
            let remaining = deadline.saturating_duration_since(Instant::now());
            let _busy_guard = db::BusyTimeoutRefGuard::clamp(conn, remaining);
            op()
        },
    )
}

fn open_remote_exec_db(ws: &Workspace) -> Result<Connection> {
    open_remote_exec_db_with_cap(ws, REMOTE_EXEC_BUSY_MAX_WAIT, db::DEFAULT_SQLITE_BUSY_TIMEOUT)
}

fn open_remote_exec_db_with_cap(
    ws: &Workspace,
    max_wait: Duration,
    per_attempt_cap: Duration,
) -> Result<Connection> {
    let deadline = Instant::now() + max_wait;
    db::retry_sqlite_busy_bounded_with_sleep(
        REMOTE_EXEC_BUSY_MAX_RETRIES,
        max_wait,
        db::SQLITE_BUSY_RETRY_BASE,
        db::SQLITE_BUSY_RETRY_MAX,
        |dur| db::sleep_interruptible_flag(dur, &REMOTE_RECEIVED_SIGNAL),
        || {
            let remaining = deadline.saturating_duration_since(Instant::now());
            db::open_workspace_db_with_busy_cap(ws, remaining.min(per_attempt_cap))
        },
    )
}

fn retry_terminal_notify_write<T, F>(conn: &Connection, mut op: F) -> Result<T>
where
    F: FnMut() -> Result<T>,
{
    let deadline = Instant::now() + TERMINAL_NOTIFY_BUSY_MAX_WAIT;
    db::retry_sqlite_busy_bounded(
        TERMINAL_NOTIFY_BUSY_MAX_RETRIES,
        TERMINAL_NOTIFY_BUSY_MAX_WAIT,
        db::SQLITE_BUSY_RETRY_BASE,
        db::SQLITE_BUSY_RETRY_MAX,
        || {
            let remaining = deadline.saturating_duration_since(Instant::now());
            let _busy_guard = db::BusyTimeoutRefGuard::clamp(conn, remaining);
            op()
        },
    )
}

/// Pre-dispatch validation (ZERO SSH): verify held ticket ownership, slot allocations, and
/// cancellation state BEFORE probing the remote host layout.
fn precheck_remote_dispatch(
    ws: &Workspace,
    conn: &Connection,
    args: &RemoteExecArgs,
) -> Result<PreCheckTransition> {
    let ticket_raw = std::env::var("PEERSWARM_RESOURCE_TICKET")
        .context("_remote-exec requires PEERSWARM_RESOURCE_TICKET from an active `peerswarm resource exec` lease")?;
    let ticket_seq: i64 = ticket_raw
        .trim()
        .parse()
        .with_context(|| format!("invalid PEERSWARM_RESOURCE_TICKET '{}'", ticket_raw))?;
    precheck_remote_dispatch_with_ticket(ws, conn, args, ticket_seq)
}

fn precheck_remote_dispatch_with_ticket(
    ws: &Workspace,
    conn: &Connection,
    args: &RemoteExecArgs,
    ticket_seq: i64,
) -> Result<PreCheckTransition> {
    let expected_unit = format!("{}.service", args.unit_base);
    let ancestors: HashSet<(i64, i64)> = ancestor_pids(std::process::id() as i64).into_iter().collect();

    retry_remote_exec_db_op(conn, || {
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
            return Ok(PreCheckTransition::CanceledBeforeDispatch);
        }

        tx.commit()?;
        Ok(PreCheckTransition::ReadyToDispatch {
            ticket_seq,
            existing_remote_units_dir: job.remote_units_dir,
        })
    })
}

/// Atomically verify DB identity, held ticket ownership/allocations, serialize cancellation
/// against remote dispatch, and persist the immutable `remote_units_dir` alongside fencing.
/// If canceled before dispatch, returns `CanceledBeforeDispatch` without fencing so
/// `resource exec` releases immediately. Otherwise atomically sets
/// `resource_tickets.fenced_job_id = job_id` and `jobs.ticket_seq, remote_phase = 'dispatching', remote_units_dir`.
fn validate_and_fence_remote_dispatch(
    ws: &Workspace,
    conn: &Connection,
    args: &RemoteExecArgs,
    ticket_seq: i64,
    remote_units_dir: &str,
) -> Result<FenceTransition> {
    let expected_unit = format!("{}.service", args.unit_base);
    let ancestors: HashSet<(i64, i64)> = ancestor_pids(std::process::id() as i64).into_iter().collect();

    retry_remote_exec_db_op(conn, || {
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
        let ticket_row: Option<(String, i64, i64, i64, Option<i64>, Option<f64>)> = conn
            .query_row(
                "SELECT state, pid, pid_start_ticks, exclusive, fenced_job_id, release_by_epoch
                   FROM resource_tickets
                  WHERE seq = ?1",
                params![ticket_seq],
                |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                    ))
                },
            )
            .optional()?;
        let Some((t_state, t_pid, t_ticks, t_excl_i, t_fenced, t_release_by)) = ticket_row else {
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

        let mut alloc_slots: BTreeMap<String, Vec<i64>> = BTreeMap::new();
        {
            let mut stmt = conn.prepare(
                "SELECT resource, slot_index FROM resource_allocations WHERE ticket_seq = ?1 ORDER BY resource, slot_index",
            )?;
            let rows = stmt.query_map(params![ticket_seq], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))
            })?;
            for row in rows {
                let (res, slot) = row?;
                alloc_slots.entry(res).or_default().push(slot);
            }
        }
        for req in &required_locks {
            let held_cnt = alloc_slots.get(req).map(Vec::len).unwrap_or(0);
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

        // Atomic cancel check BEFORE fencing or spawning remote unit!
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

        // Atomically fence the held ticket and persist the immutable remote_units_dir BEFORE spawning SSH.
        let now = now_iso();
        conn.execute(
            "UPDATE resource_tickets SET fenced_job_id = ?1 WHERE seq = ?2 AND state = 'held'",
            params![job.id, ticket_seq],
        )?;
        conn.execute(
            "UPDATE jobs
                SET ticket_seq = ?1,
                    remote_phase = 'dispatching',
                    remote_units_dir = COALESCE(remote_units_dir, ?2),
                    last_checked_at = ?3
              WHERE id = ?4",
            params![ticket_seq, remote_units_dir, now, job.id],
        )?;
        tx.commit()?;
        Ok(FenceTransition::Fenced {
            ticket_seq,
            locks: required_locks,
            alloc_slots,
            exclusive: t_exclusive,
            release_by_epoch: t_release_by,
        })
    })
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
        // `reconcile_fenced_remote_job` unconditionally enforces the remote `flock + fenced` claim
        // protocol across all non-terminal phases, so transitioning to `'reconciling'` clearly
        // surfaces recovery state without weakening dispatch quiescence.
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

fn check_max_run_elapsed(conn: &Connection, ticket_seq: i64) -> bool {
    let row: Option<(Option<i64>, Option<String>)> = conn
        .query_row(
            "SELECT max_run_secs, granted_at FROM resource_tickets WHERE seq = ?1",
            params![ticket_seq],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()
        .ok()
        .flatten();
    let Some((Some(max_secs), Some(granted_s))) = row else {
        return false;
    };
    let Ok(granted_dt) = DateTime::parse_from_rfc3339(&granted_s) else {
        return false;
    };
    let elapsed_ms = Utc::now()
        .signed_duration_since(granted_dt.with_timezone(&Utc))
        .num_milliseconds();
    elapsed_ms >= (max_secs.saturating_mul(1000)).saturating_sub(300)
}

/// Atomically unfence & release the coordinator ticket AND publish the terminal job outcome
/// (`status`, `exit_code`, `finished_at`, `remote_phase = 'terminal'`) in ONE `BEGIN IMMEDIATE`
/// transaction so no concurrent refresh can ever observe `remote_phase='terminal'` with
/// `status='running'` or infer a bogus exit code.
/// MUST ONLY be invoked after `RemoteUnitCheck::ConfirmedEnded` (or if `ssh` failed to spawn
/// before any remote dispatch occurred).
fn finalize_fenced_remote_job_atomic(
    ws: &Workspace,
    conn: &Connection,
    job_id: i64,
    ticket_seq: Option<i64>,
    status: &str,
    exit_code: i64,
) -> Result<()> {
    let (rec_before, transitioned) = {
        let tx = ImmediateTx::begin(conn)?;
        if let Some(seq) = ticket_seq {
            resource::unfence_and_release_ticket_raw(conn, seq, job_id)?;
        }
        let cur = get_job(conn, job_id)?;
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
                params![status, exit_code, now, job_id],
            )?;
        } else {
            conn.execute(
                "UPDATE jobs
                    SET remote_phase = 'terminal',
                        exit_code = COALESCE(exit_code, ?1),
                        last_checked_at = ?2
                  WHERE id = ?3",
                params![exit_code, now, job_id],
            )?;
        }
        tx.commit()?;
        (cur, transitioned)
    };
    if transitioned {
        emit_job_terminal_notifications(ws, conn, &rec_before, status, exit_code)?;
    }
    Ok(())
}

/// Internal supervisor executed ONLY inside `peerswarm resource exec` (after coordinator lease
/// grant) for remote durable jobs with `--locks`.
///
/// Invariant: Once remote dispatch becomes possible, the coordinator allocation remains durably
/// fenced in SQLite until both dispatch resolution and authoritative remote lifecycle termination
/// (`ConfirmedEnded`) are established, independently of local process lifetime.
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

    if ws.is_this_host(&args.host) {
        // A row queued before `job run` mapped `--host <this machine>` to a local job: launching it
        // would reuse this supervisor's own unit name and wait on itself. Fail it now, before any
        // fence, so `resource exec` releases the lease when we exit.
        let conn = open_remote_exec_db(ws)?;
        let _ = finalize_fenced_remote_job_atomic(ws, &conn, args.job_id, None, "failed", 1);
        bail!(
            "job #{}: --host {} is this machine; rerun it without --host (a local job) instead of over SSH",
            args.job_id,
            args.host
        );
    }

    install_remote_signal_handlers();
    // Record our parent (`peerswarm resource exec`) PID so if the local supervisor is SIGKILLed
    // in non-systemd (`setsid`) environments, this child does not linger orphaned and race with
    // `reconcile_fenced_remote_job` (matching systemd `KillMode=mixed`/`control-group` crash semantics).
    let initial_ppid = unsafe { libc::getppid() };

    let conn = match open_remote_exec_db(ws) {
        Ok(c) => c,
        Err(err) => {
            let sig = REMOTE_RECEIVED_SIGNAL.load(Ordering::SeqCst);
            if sig != 0 {
                return Ok(128 + sig);
            }
            return Err(err);
        }
    };
    let (pre_ticket_seq, existing_remote_units_dir) =
        match precheck_remote_dispatch(ws, &conn, &args)? {
            PreCheckTransition::CanceledBeforeDispatch => {
                eprintln!(
                    "[peerswarm-remote] job #{} canceled before remote dispatch; exiting with zero SSH calls",
                    args.job_id
                );
                return Ok(143);
            }
            PreCheckTransition::ReadyToDispatch {
                ticket_seq,
                existing_remote_units_dir,
            } => (ticket_seq, existing_remote_units_dir),
        };

    // Council #36 Pre-B1 / Review #267 I1, I3, I4:
    // Resolve effective compat policy for this queued job:
    // - Pre-upgrade queued jobs (no PEERSWARM_ENQUEUE_WORKER_COMPAT) follow live `peerswarm.toml`.
    // - Post-upgrade queued jobs NEVER silently downgrade from `required` to `legacy` if config
    //   changes while queued (and tighten immediately if config moved `legacy` -> `required`).
    // - Any policy drift or `legacy` bypass is explicitly logged + recorded in `events`.
    let enqueue_compat_policy = crate::worker_compat::parse_enqueue_worker_compat_env(
        std::env::var(crate::worker_compat::ENV_ENQUEUE_WORKER_COMPAT)
            .ok()
            .as_deref(),
    );
    let live_compat_policy = crate::worker_compat::remote_worker_compat_policy(ws, &args.host);
    let effective_compat_policy = crate::worker_compat::resolve_queued_worker_compat_policy(
        enqueue_compat_policy,
        live_compat_policy,
    );
    if let Some(enq) = enqueue_compat_policy {
        if enq != live_compat_policy {
            let note = format!(
                "Job #{} on host '{}' saw worker_compat config change while queued (enqueue={}, config={} -> enforcing {})",
                args.job_id,
                args.host,
                enq.as_str(),
                live_compat_policy.as_str(),
                effective_compat_policy.as_str()
            );
            eprintln!("[peerswarm-worker-compat] {note}");
            let _ = log_event(
                &conn,
                "job.worker_compat_policy_drift",
                "supervisor",
                &note,
                Some(&serde_json::json!({
                    "job_id": args.job_id,
                    "host": args.host,
                    "enqueue_policy": enq.as_str(),
                    "config_policy": live_compat_policy.as_str(),
                    "effective_policy": effective_compat_policy.as_str(),
                })),
            );
        }
    }

    match effective_compat_policy {
        WorkerCompatPolicy::Required => {
            // Re-verify remote worker compatibility immediately after lease grant and BEFORE
            // fencing or launching the remote unit (never cached; catches worker binary changes
            // while queued; propagates supervisor stop signal; fails closed without fencing so
            // the coordinator lease releases cleanly!).
            match crate::worker_compat::probe_remote_worker_compat_with_interrupt(
                ws,
                &args.host,
                Duration::from_secs(crate::worker_compat::WORKER_COMPAT_PROBE_TIMEOUT_SECS),
                Some(&REMOTE_RECEIVED_SIGNAL),
            ) {
                Ok(_) => {}
                Err(crate::worker_compat::WorkerCompatProbeError::Interrupted(sig)) => {
                    let exit_code = 128 + sig;
                    eprintln!(
                        "[peerswarm-worker-compat] job #{} interrupted by signal {} during pre-launch compatibility check; releasing lease without fencing",
                        args.job_id, sig
                    );
                    let _ = finalize_fenced_remote_job_atomic(
                        ws,
                        &conn,
                        args.job_id,
                        None,
                        "stopped",
                        exit_code as i64,
                    );
                    return Ok(exit_code);
                }
                Err(crate::worker_compat::WorkerCompatProbeError::Failed(err)) => {
                    let safe_msg =
                        crate::worker_compat::sanitize_stderr_for_error(ws, &format!("{err:#}"), 400);
                    eprintln!("{safe_msg}");
                    let _ = log_event(
                        &conn,
                        "job.worker_compat_refused",
                        "supervisor",
                        &format!(
                            "Job #{} on host '{}' refused at post-lease worker-compat check: {safe_msg}",
                            args.job_id, args.host
                        ),
                        Some(&serde_json::json!({
                            "job_id": args.job_id,
                            "host": args.host,
                            "phase": "post_lease",
                            "error": safe_msg,
                        })),
                    );
                    let _ = finalize_fenced_remote_job_atomic(
                        ws,
                        &conn,
                        args.job_id,
                        None,
                        "failed",
                        1,
                    );
                    // Review #283 NIT 7: return the already-redacted, length-bounded message so
                    // raw unredacted parser details never reach the job log.
                    return Err(anyhow::anyhow!("{safe_msg}"));
                }
            }
        }
        WorkerCompatPolicy::Legacy => {
            let note = format!(
                "Job #{} on host '{}' running under explicit worker_compat=legacy (post-lease & startup compat checks skipped)",
                args.job_id, args.host
            );
            eprintln!("[peerswarm-remote #{}] {note}", args.job_id);
            let _ = log_event(
                &conn,
                "job.worker_compat_legacy",
                "supervisor",
                &note,
                Some(&serde_json::json!({
                    "job_id": args.job_id,
                    "host": args.host,
                    "phase": "post_lease",
                    "enqueue_policy": enqueue_compat_policy.map(|p| p.as_str()),
                    "worker_compat": "legacy",
                })),
            );
        }
    }

    // Resolve the remote units directory ONCE before fencing/launching so the exact path is
    // durably persisted in `jobs.remote_units_dir` and never re-guessed during recovery!
    let layout = match existing_remote_units_dir {
        Some(ref persisted) if !persisted.trim().is_empty() && persisted.starts_with('/') => {
            layout_from_persisted_units_dir(ws, persisted.trim())
        }
        Some(ref bad) => {
            let _ = finalize_fenced_remote_job_atomic(ws, &conn, args.job_id, None, "failed", 1);
            bail!("job #{} has invalid persisted remote_units_dir {:?}", args.job_id, bad);
        }
        None => {
            match probe_remote_layout(
                ws,
                &args.host,
                &args.workdir,
                Instant::now() + Duration::from_secs(12),
            ) {
                Ok(l) => l,
                Err(err) => {
                    // Zero remote unit started -> mark failed without fencing so ticket releases cleanly!
                    let _ = finalize_fenced_remote_job_atomic(
                        ws,
                        &conn,
                        args.job_id,
                        None,
                        "failed",
                        1,
                    );
                    return Err(err);
                }
            }
        }
    };

    let (ticket_seq, fenced_locks, alloc_slots, parent_exclusive, parent_release_by) =
        match validate_and_fence_remote_dispatch(
            ws,
            &conn,
            &args,
            pre_ticket_seq,
            &layout.remote_units_dir,
        )? {
            FenceTransition::CanceledBeforeDispatch => {
                eprintln!(
                    "[peerswarm-remote] job #{} canceled before remote dispatch; exiting cleanly",
                    args.job_id
                );
                return Ok(143);
            }
            FenceTransition::Fenced {
                ticket_seq,
                locks,
                alloc_slots,
                exclusive,
                release_by_epoch,
            } => (ticket_seq, locks, alloc_slots, exclusive, release_by_epoch),
        };

    let unit_name = format!("{}.service", args.unit_base);
    let cmd_str = args
        .command
        .iter()
        .map(|a| shell_quote(a))
        .collect::<Vec<_>>()
        .join(" ");
    let stop_grace = Duration::from_secs(args.stop_grace_secs.max(1));
    // Remote unit TimeoutStopSec sits strictly below our stop_grace so `systemctl --user stop`
    // completes before `peerswarm resource exec` hits its outer stop-grace SIGKILL.
    let remote_stop_timeout = if crate::ephemeral::generation(&unit_name).is_some() {
        managed_remote_stop_budget(args.stop_grace_secs)
    } else {
        args.stop_grace_secs.saturating_sub(10).clamp(5, 60)
    };
    let locks_csv = fenced_locks.join(",");
    let fence_id = format!("{}:{}", args.job_id, ticket_seq);
    let claim_dir = format!("{}/{}.claim", layout.remote_units_dir, args.unit_base);
    let parent_alloc_slots_json = serde_json::to_string(&alloc_slots)?;
    let default_build_jobs =
        crate::resource::effective_default_build_jobs(ws, &fenced_locks).map(|max_jobs| {
            let existing = std::env::var("CARGO_BUILD_JOBS").ok();
            crate::resource::clamp_build_jobs(existing.as_deref(), max_jobs)
        });
    let lease_env = RemoteLeaseEnv {
        locks_csv: &locks_csv,
        fence_id: &fence_id,
        remote_host: &args.host,
        claim_dir: &claim_dir,
        parent_alloc_slots_json: &parent_alloc_slots_json,
        parent_exclusive,
        parent_release_by_epoch: parent_release_by,
        compat_prefix: ws.config.resources.compat_env_prefix.as_deref(),
        default_build_jobs,
    };
    let job_item_id = get_job(&conn, args.job_id).ok().and_then(|j| j.item_id);
    let remote_cmd = build_remote_unit_command(
        ws,
        &args.host,
        effective_compat_policy,
        &layout,
        &args.workdir,
        &args.unit_base,
        &cmd_str,
        true,
        remote_stop_timeout,
        Some(&lease_env),
        args.job_id,
        job_item_id,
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
            let _ = finalize_fenced_remote_job_atomic(
                ws,
                &conn,
                args.job_id,
                Some(ticket_seq),
                "failed",
                1,
            );
            return Err(err).with_context(|| format!("failed spawning ssh for {}", args.host));
        }
    };
    let ssh_pgid = child.id() as i32;
    // Do NOT prematurely advance `remote_phase = 'running'` before remote launch resolution;
    // keep `'dispatching'` durable until remote exit/reconciliation resolves the flock claim.

    loop {
        if unsafe { libc::getppid() } != initial_ppid {
            // Parent `peerswarm resource exec` died abruptly (SIGKILL/OOM); mirror systemd
            // `KillMode=mixed`/`control-group` cgroup SIGKILL semantics by terminating our local
            // ssh client and exiting without unfencing so `reconcile_fenced_remote_job` owns crash
            // recovery deterministically.
            signal_process_group(ssh_pgid, libc::SIGKILL);
            let _ = child.kill();
            let _ = child.wait();
            return Ok(137);
        }
        let sig = REMOTE_RECEIVED_SIGNAL.load(Ordering::SeqCst);
        if sig != 0 {
            return handle_remote_signal_stop(
                ws,
                &conn,
                args.job_id,
                ticket_seq,
                &args.host,
                &layout.remote_units_dir,
                &args.unit_base,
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
                    ws,
                    &conn,
                    args.job_id,
                    ticket_seq,
                    &args.host,
                    &layout.remote_units_dir,
                    &args.unit_base,
                    &unit_name,
                    None,
                    post_sig,
                    stop_grace,
                );
            }

            match status.code() {
                None => {
                    // Local ssh was terminated by a signal (e.g. session-wide SIGTERM from
                    // runner_full, legacy systemd KillMode=control-group, or an external signal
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
                        ws,
                        &conn,
                        args.job_id,
                        ticket_seq,
                        &args.host,
                        &layout.remote_units_dir,
                        &args.unit_base,
                        &unit_name,
                        None,
                        sig_eff,
                        stop_grace,
                    );
                }
                Some(EXIT_REMOTE_CLAIM_FENCED) => {
                    // Reconciler already fenced our remote claim before `systemd-run` started.
                    eprintln!(
                        "[peerswarm-remote] remote claim for {unit_name} on {} was fenced (exit {EXIT_REMOTE_CLAIM_FENCED}); exiting cleanly",
                        args.host
                    );
                    return Ok(EXIT_REMOTE_CLAIM_FENCED);
                }
                Some(255) => {
                    // SSH transport error / disconnect: hold the fenced allocation until remote
                    // claim quiescence AND remote unit termination are authoritatively confirmed.
                    eprintln!(
                        "[peerswarm-remote] ssh exited 255 for {unit_name} on {}; verifying remote claim & unit termination before unfencing ticket #{ticket_seq}",
                        args.host
                    );
                    return resolve_remote_after_ssh_exit(
                        ws,
                        &conn,
                        args.job_id,
                        ticket_seq,
                        &args.host,
                        &layout.remote_units_dir,
                        &args.unit_base,
                        &unit_name,
                        None,
                        stop_grace,
                    );
                }
                Some(code) => {
                    // Always require authoritative remote claim fence + ConfirmedEnded before unfencing!
                    return resolve_remote_after_ssh_exit(
                        ws,
                        &conn,
                        args.job_id,
                        ticket_seq,
                        &args.host,
                        &layout.remote_units_dir,
                        &args.unit_base,
                        &unit_name,
                        Some(code),
                        stop_grace,
                    );
                }
            }
        }

        thread::sleep(Duration::from_millis(100));
    }
}

fn persist_terminate_intent(conn: &Connection, job_id: i64) {
    let _ = conn.execute(
        "UPDATE jobs
            SET terminate_requested = 1,
                remote_phase = CASE WHEN remote_phase = 'terminal' THEN 'terminal' ELSE 'stopping' END,
                last_checked_at = ?1
          WHERE id = ?2",
        params![now_iso(), job_id],
    );
}

#[allow(clippy::too_many_arguments)]
fn handle_remote_signal_stop(
    ws: &Workspace,
    conn: &Connection,
    job_id: i64,
    ticket_seq: i64,
    host: &str,
    remote_units_dir: &str,
    unit_base: &str,
    unit_name: &str,
    in_flight_ssh: Option<(&mut Child, i32)>,
    sig: i32,
    stop_grace: Duration,
) -> Result<i32> {
    eprintln!(
        "[peerswarm-remote] received signal {sig}; persisting termination intent, resolving launch ssh, fencing claim, and stopping remote unit {unit_name} on {host} before unfencing ticket #{ticket_seq}"
    );
    // Persist timeout/signal termination intent durably BEFORE cleanup so supervisor loss never
    // leaves a timed-out remote workload running past its limit during later reconciliation.
    persist_terminate_intent(conn, job_id);

    // Close launch-vs-stop race: terminate and reap the local launch SSH child BEFORE
    // fencing the remote claim & stopping the remote unit.
    if let Some((child, pgid)) = in_flight_ssh {
        terminate_child_pgid(child, pgid, Duration::from_secs(3));
    }

    let stop_deadline = Instant::now() + stop_grace;
    match stop_and_verify_remote_unit_fenced(
        host,
        remote_units_dir,
        unit_base,
        unit_name,
        stop_grace,
    ) {
        RemoteUnitCheck::ConfirmedEnded { active_state } => {
            let ctr_deadline =
                stop_deadline.max(Instant::now() + Duration::from_secs(5).min(stop_grace));
            match crate::docker_teardown::stop_and_verify_remote_job_containers(
                ws,
                host,
                job_id,
                unit_name,
                ctr_deadline,
            ) {
                crate::docker_teardown::DockerTeardownCheck::ConfirmedClear { detail } => {
                    eprintln!(
                        "[peerswarm-remote] fenced claim, confirmed remote unit {unit_name} on {host} ended ({active_state}), and confirmed remote containers clear ({detail}); atomically finalizing and unfencing ticket #{ticket_seq}"
                    );
                    let cancel_req: bool = conn
                        .query_row(
                            "SELECT cancel_requested FROM jobs WHERE id = ?1",
                            params![job_id],
                            |r| r.get::<_, i64>(0),
                        )
                        .map(|v| v != 0)
                        .unwrap_or(false);
                    let (status, exit_code) = if cancel_req {
                        ("stopped", (128 + sig) as i64)
                    } else if check_max_run_elapsed(conn, ticket_seq) {
                        ("failed", resource::EXIT_MAX_RUN_OVERRAN as i64)
                    } else {
                        ("failed", (128 + sig) as i64)
                    };
                    finalize_fenced_remote_job_atomic(
                        ws,
                        conn,
                        job_id,
                        Some(ticket_seq),
                        status,
                        exit_code,
                    )?;
                    Ok(128 + sig)
                }
                other => {
                    eprintln!(
                        "[peerswarm-remote] WARNING: remote unit {unit_name} on {host} ended ({active_state}), but remote Docker container teardown NOT confirmed ({other:?}); keeping ticket #{ticket_seq} FENCED for reconciliation"
                    );
                    mark_remote_reconciling(conn, job_id, Some(ticket_seq));
                    Ok(128 + sig)
                }
            }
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
fn confirm_remote_containers_and_finalize(
    ws: &Workspace,
    conn: &Connection,
    job_id: i64,
    ticket_seq: i64,
    host: &str,
    unit_name: &str,
    status: &str,
    final_code: i32,
    stop_grace: Duration,
) -> Result<i32> {
    let ctr_deadline = Instant::now() + stop_grace;
    match crate::docker_teardown::stop_and_verify_remote_job_containers(
        ws,
        host,
        job_id,
        unit_name,
        ctr_deadline,
    ) {
        crate::docker_teardown::DockerTeardownCheck::ConfirmedClear { .. } => {
            finalize_fenced_remote_job_atomic(
                ws,
                conn,
                job_id,
                Some(ticket_seq),
                status,
                final_code as i64,
            )?;
            Ok(final_code)
        }
        other => {
            eprintln!(
                "[peerswarm-remote] WARNING: remote Docker container teardown for job #{job_id} ({unit_name}) on {host} NOT confirmed ({other:?}); keeping ticket #{ticket_seq} FENCED for reconciliation"
            );
            mark_remote_reconciling(conn, job_id, Some(ticket_seq));
            Ok(if final_code == 0 { 75 } else { final_code })
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn resolve_remote_after_ssh_exit(
    ws: &Workspace,
    conn: &Connection,
    job_id: i64,
    ticket_seq: i64,
    host: &str,
    remote_units_dir: &str,
    unit_base: &str,
    unit_name: &str,
    observed_ssh_code: Option<i32>,
    stop_grace: Duration,
) -> Result<i32> {
    let check_deadline = Instant::now() + Duration::from_secs(15);
    // For transport disconnect (`observed_ssh_code == None`), fence the remote claim first so a
    // still-alive remote sshd launcher cannot be misread as `not-found`.
    let initial = if observed_ssh_code.is_none() {
        match claim_remote_fence(host, remote_units_dir, unit_base, check_deadline) {
            RemoteFenceCheck::FencedQuiescent => {
                query_remote_unit_authoritative(host, unit_name, check_deadline)
            }
            RemoteFenceCheck::LauncherAlive => RemoteUnitCheck::StillActive {
                active_state: "launcher-alive".to_string(),
            },
            RemoteFenceCheck::Unknown { reason } => RemoteUnitCheck::Unknown { reason },
        }
    } else {
        query_remote_unit_authoritative(host, unit_name, check_deadline)
    };

    match initial {
        RemoteUnitCheck::ConfirmedEnded { active_state } => {
            // systemd-run --wait can report zero when the user manager dies and
            // its unit accounting is lost. Only the command wrapper's receipt can
            // establish successful completion, even on a normal SSH return.
            let receipt = read_remote_exit_code_for_unit(
                host,
                remote_units_dir,
                unit_base,
                job_id,
                Instant::now() + Duration::from_secs(8),
            );
            let final_code = remote_completion_code(receipt, observed_ssh_code, &active_state);
            let cancel_req: bool = conn
                .query_row(
                    "SELECT cancel_requested FROM jobs WHERE id = ?1",
                    params![job_id],
                    |r| r.get::<_, i64>(0),
                )
                .map(|v| v != 0)
                .unwrap_or(false);
            let (status, final_code) = if cancel_req {
                ("stopped", final_code)
            } else if final_code != 0 && check_max_run_elapsed(conn, ticket_seq) {
                ("failed", resource::EXIT_MAX_RUN_OVERRAN)
            } else if final_code == 0 {
                ("succeeded", 0)
            } else {
                ("failed", final_code)
            };
            confirm_remote_containers_and_finalize(
                ws,
                conn,
                job_id,
                ticket_seq,
                host,
                unit_name,
                status,
                final_code,
                stop_grace,
            )
        }
        RemoteUnitCheck::StillActive { .. } => {
            // Remote unit or launcher is still running despite SSH exiting! Keep holding & polling.
            let (check, exit_opt) = wait_remote_unit_until_ended(
                conn,
                job_id,
                host,
                remote_units_dir,
                unit_base,
                unit_name,
                stop_grace,
            );
            match check {
                RemoteUnitCheck::ConfirmedEnded { active_state } => {
                    let sig = REMOTE_RECEIVED_SIGNAL.load(Ordering::SeqCst);
                    let cancel_req: bool = conn
                        .query_row(
                            "SELECT cancel_requested FROM jobs WHERE id = ?1",
                            params![job_id],
                            |r| r.get::<_, i64>(0),
                        )
                        .map(|v| v != 0)
                        .unwrap_or(false);
                    let (status, final_code) = if sig != 0 {
                        if cancel_req {
                            ("stopped", 128 + sig)
                        } else if check_max_run_elapsed(conn, ticket_seq) {
                            ("failed", resource::EXIT_MAX_RUN_OVERRAN)
                        } else {
                            ("failed", 128 + sig)
                        }
                    } else {
                        let c = remote_completion_code(exit_opt, observed_ssh_code, &active_state);
                        let st = if cancel_req {
                            "stopped"
                        } else if c == 0 {
                            "succeeded"
                        } else {
                            "failed"
                        };
                        (st, c)
                    };
                    confirm_remote_containers_and_finalize(
                        ws,
                        conn,
                        job_id,
                        ticket_seq,
                        host,
                        unit_name,
                        status,
                        final_code,
                        stop_grace,
                    )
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
                let (check, exit_opt) = wait_remote_unit_until_ended(
                    conn,
                    job_id,
                    host,
                    remote_units_dir,
                    unit_base,
                    unit_name,
                    stop_grace,
                );
                if let RemoteUnitCheck::ConfirmedEnded { active_state } = check {
                    let sig = REMOTE_RECEIVED_SIGNAL.load(Ordering::SeqCst);
                    let cancel_req: bool = conn
                        .query_row(
                            "SELECT cancel_requested FROM jobs WHERE id = ?1",
                            params![job_id],
                            |r| r.get::<_, i64>(0),
                        )
                        .map(|v| v != 0)
                        .unwrap_or(false);
                    let (status, final_code) = if sig != 0 {
                        if cancel_req {
                            ("stopped", 128 + sig)
                        } else if check_max_run_elapsed(conn, ticket_seq) {
                            ("failed", resource::EXIT_MAX_RUN_OVERRAN)
                        } else {
                            ("failed", 128 + sig)
                        }
                    } else {
                        let c = remote_completion_code(exit_opt, None, &active_state);
                        let st = if cancel_req {
                            "stopped"
                        } else if c == 0 {
                            "succeeded"
                        } else {
                            "failed"
                        };
                        (st, c)
                    };
                    return confirm_remote_containers_and_finalize(
                        ws,
                        conn,
                        job_id,
                        ticket_seq,
                        host,
                        unit_name,
                        status,
                        final_code,
                        stop_grace,
                    );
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

pub(crate) enum BoundedSshOutcome {
    Output(std::process::Output),
    Interrupted(i32),
    TimedOut,
    OutputExceeded { stream: &'static str },
    SpawnFailed(String),
}

fn read_pipe_bounded(
    mut reader: impl Read,
    max_bytes: Option<usize>,
    overflow_flag: Option<Arc<AtomicBool>>,
) -> Vec<u8> {
    match max_bytes {
        None => {
            let mut buf = Vec::new();
            let mut chunk = [0u8; 4096];
            loop {
                match reader.read(&mut chunk) {
                    Ok(0) => break,
                    Ok(n) => buf.extend_from_slice(&chunk[..n]),
                    Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(_) => break,
                }
            }
            buf
        }
        Some(cap) => {
            let mut buf = Vec::with_capacity(cap.min(4096));
            let mut chunk = [0u8; 2048];
            loop {
                match reader.read(&mut chunk) {
                    Ok(0) => break,
                    Ok(n) => {
                        if buf.len() < cap {
                            let take = (cap - buf.len()).min(n);
                            buf.extend_from_slice(&chunk[..take]);
                        }
                        if let Some(ref flag) = overflow_flag {
                            if buf.len() >= cap {
                                flag.store(true, Ordering::SeqCst);
                                break;
                            }
                        }
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(_) => break,
                }
            }
            buf
        }
    }
}

/// Non-reaping child exit probe on Linux (`waitid(..., WNOWAIT)`) so strict process-group cleanup
/// can signal `-pgid` BEFORE reaping the leader PID, eliminating any PID-reuse window (Review #283 NIT 4).
#[cfg(target_os = "linux")]
fn child_exited_without_reaping(pid: u32) -> std::io::Result<bool> {
    let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
    let rc = unsafe {
        libc::waitid(
            libc::P_PID,
            pid as libc::id_t,
            &mut info,
            libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
        )
    };
    if rc != 0 {
        return Err(std::io::Error::last_os_error());
    }
    let si_pid = unsafe { info.si_pid() };
    Ok(si_pid == pid as libc::pid_t)
}

/// Drain `child`'s piped stdout and stderr concurrently on background reader threads while
/// polling `child.try_wait()` against `deadline` (and optional signal `interrupt_flag`).
///
/// When `strict_cleanup_pgid` is true (used by `run_ssh_bounded_strict_capped` for `worker-compat`):
/// - On normal child exit, bounds pipe draining to `min(remaining, 200ms)`; if a leftover child
///   in `pgid` still holds stdout/stderr open, kills the entire process group promptly AND always
///   kills `-pgid` BEFORE reaping the leader PID so ZERO orphaned SSH child processes remain (Review #267 I3, #283 NIT 4).
/// - When `abort_on_overflow` is true and either stream reaches `max_bytes` (passed as `MAX + 1`),
///   immediately kills `-pgid`, reaps `child`, and returns `BoundedSshOutcome::OutputExceeded`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn wait_child_with_output_bounded_inner(
    mut child: Child,
    pgid: i32,
    deadline: Instant,
    kill_grace: Duration,
    poll_interval: Duration,
    max_bytes: Option<usize>,
    interrupt_flag: Option<&AtomicI32>,
    strict_cleanup_pgid: bool,
    abort_on_overflow: bool,
) -> BoundedSshOutcome {
    let stdout_pipe = child.stdout.take();
    let stderr_pipe = child.stderr.take();

    let (out_tx, out_rx) = mpsc::channel::<Vec<u8>>();
    let (err_tx, err_rx) = mpsc::channel::<Vec<u8>>();
    let out_overflow = abort_on_overflow.then(|| Arc::new(AtomicBool::new(false)));
    let err_overflow = abort_on_overflow.then(|| Arc::new(AtomicBool::new(false)));

    if let Some(out) = stdout_pipe {
        let ov = out_overflow.clone();
        let _ = thread::Builder::new()
            .name("ps-pipe-out".into())
            .spawn(move || {
                let buf = read_pipe_bounded(out, max_bytes, ov);
                let _ = out_tx.send(buf);
            });
    } else {
        let _ = out_tx.send(Vec::new());
    }

    if let Some(err) = stderr_pipe {
        let ov = err_overflow.clone();
        let _ = thread::Builder::new()
            .name("ps-pipe-err".into())
            .spawn(move || {
                let buf = read_pipe_bounded(err, max_bytes, ov);
                let _ = err_tx.send(buf);
            });
    } else {
        let _ = err_tx.send(Vec::new());
    }

    let check_overflow = || -> Option<&'static str> {
        if out_overflow
            .as_ref()
            .is_some_and(|f| f.load(Ordering::SeqCst))
        {
            Some("stdout")
        } else if err_overflow
            .as_ref()
            .is_some_and(|f| f.load(Ordering::SeqCst))
        {
            Some("stderr")
        } else {
            None
        }
    };

    loop {
        if let Some(flag) = interrupt_flag {
            let sig = flag.load(Ordering::SeqCst);
            if sig != 0 {
                signal_process_group(pgid, libc::SIGTERM);
                thread::sleep(kill_grace.min(Duration::from_millis(50)));
                signal_process_group(pgid, libc::SIGKILL);
                let _ = child.kill();
                let _ = child.wait();
                let _ = out_rx.recv_timeout(Duration::from_millis(50));
                let _ = err_rx.recv_timeout(Duration::from_millis(50));
                return BoundedSshOutcome::Interrupted(sig);
            }
        }
        if let Some(stream) = check_overflow() {
            signal_process_group(pgid, libc::SIGTERM);
            thread::sleep(kill_grace.min(Duration::from_millis(50)));
            signal_process_group(pgid, libc::SIGKILL);
            let _ = child.kill();
            let _ = child.wait();
            let _ = out_rx.recv_timeout(Duration::from_millis(50));
            let _ = err_rx.recv_timeout(Duration::from_millis(50));
            return BoundedSshOutcome::OutputExceeded { stream };
        }
        if strict_cleanup_pgid {
            #[cfg(target_os = "linux")]
            let exited_state = child_exited_without_reaping(child.id());
            #[cfg(not(target_os = "linux"))]
            let exited_state: std::io::Result<bool> = match child.try_wait() {
                Ok(Some(_)) => Ok(true),
                Ok(None) => Ok(false),
                Err(e) => Err(e),
            };
            match exited_state {
                Ok(true) => {
                    // Normal exit detected BEFORE reaping the leader PID (on Linux via WNOWAIT),
                    // so `pgid` cannot be recycled by the OS while we drain pipes & clean up `-pgid`!
                    let short_wait = deadline
                        .saturating_duration_since(Instant::now())
                        .min(Duration::from_millis(200));
                    let mut out_val = out_rx.recv_timeout(short_wait).ok();
                    let err_wait = if out_val.is_some() {
                        deadline
                            .saturating_duration_since(Instant::now())
                            .min(Duration::from_millis(200))
                    } else {
                        Duration::from_millis(0)
                    };
                    let mut err_val = err_rx.recv_timeout(err_wait).ok();
                    if out_val.is_none() || err_val.is_none() {
                        signal_process_group(pgid, libc::SIGTERM);
                        thread::sleep(kill_grace.min(Duration::from_millis(50)));
                        signal_process_group(pgid, libc::SIGKILL);
                        if out_val.is_none() {
                            out_val = out_rx.recv_timeout(Duration::from_millis(200)).ok();
                        }
                        if err_val.is_none() {
                            err_val = err_rx.recv_timeout(Duration::from_millis(200)).ok();
                        }
                    }
                    // Unconditionally clean up any remaining child in `ssh`'s own process group
                    // BEFORE reaping the leader zombie PID (zero PID-reuse window).
                    signal_process_group(pgid, libc::SIGKILL);
                    let status = match child.wait() {
                        Ok(s) => s,
                        Err(_) => return BoundedSshOutcome::TimedOut,
                    };
                    if let Some(stream) = check_overflow() {
                        return BoundedSshOutcome::OutputExceeded { stream };
                    }
                    return BoundedSshOutcome::Output(std::process::Output {
                        status,
                        stdout: out_val.unwrap_or_default(),
                        stderr: err_val.unwrap_or_default(),
                    });
                }
                Ok(false) => {}
                Err(_) => {
                    signal_process_group(pgid, libc::SIGKILL);
                    let _ = child.kill();
                    let _ = child.wait();
                    return BoundedSshOutcome::TimedOut;
                }
            }
        } else {
            match child.try_wait() {
                Ok(Some(status)) => {
                    // Non-strict callers (e.g. `maxq-build` pressure checks, remote_direct launch):
                    // keep full drain budget so delayed output readers never miss pressure readings (NIT 4).
                    let drain_deadline = Instant::now()
                        + deadline
                            .saturating_duration_since(Instant::now())
                            .max(Duration::from_millis(500));
                    let stdout = out_rx
                        .recv_timeout(drain_deadline.saturating_duration_since(Instant::now()))
                        .unwrap_or_default();
                    let stderr = err_rx
                        .recv_timeout(drain_deadline.saturating_duration_since(Instant::now()))
                        .unwrap_or_default();
                    return BoundedSshOutcome::Output(std::process::Output {
                        status,
                        stdout,
                        stderr,
                    });
                }
                Ok(None) => {}
                Err(_) => {
                    signal_process_group(pgid, libc::SIGKILL);
                    let _ = child.kill();
                    let _ = child.wait();
                    return BoundedSshOutcome::TimedOut;
                }
            }
        }
        if Instant::now() >= deadline {
            signal_process_group(pgid, libc::SIGTERM);
            thread::sleep(kill_grace);
            signal_process_group(pgid, libc::SIGKILL);
            let _ = child.kill();
            let _ = child.wait();
            // Bounded reap of reader channels so timeout ALWAYS returns promptly even if a
            // detached grandchild inherited stdout/stderr.
            let _ = out_rx.recv_timeout(Duration::from_millis(50));
            let _ = err_rx.recv_timeout(Duration::from_millis(50));
            return BoundedSshOutcome::TimedOut;
        }
        let sleep_dur = deadline
            .saturating_duration_since(Instant::now())
            .min(poll_interval);
        if !sleep_dur.is_zero() {
            thread::sleep(sleep_dur);
        }
    }
}

fn wait_child_with_output_bounded(
    child: Child,
    pgid: i32,
    deadline: Instant,
    kill_grace: Duration,
    poll_interval: Duration,
) -> Option<std::process::Output> {
    match wait_child_with_output_bounded_inner(
        child,
        pgid,
        deadline,
        kill_grace,
        poll_interval,
        None,
        None,
        false,
        false,
    ) {
        BoundedSshOutcome::Output(o) => Some(o),
        _ => None,
    }
}

fn build_ssh_bounded_capped_args(
    host: &str,
    remote_cmd: &str,
    connect_timeout_secs: u64,
    strict_no_multiplex: bool,
) -> Vec<String> {
    let connect_timeout = format!("ConnectTimeout={connect_timeout_secs}");
    let mut args = vec![
        "-n".to_string(),
        "-o".to_string(),
        "BatchMode=yes".to_string(),
    ];
    // Review #307 [IMPORTANT 1]: only disable SSH ControlMaster multiplexing for strict
    // `worker-compat` probes (`abort_on_overflow = true`), preserving multiplexing for non-strict
    // callers like `resource.rs` PSI pressure probes.
    if strict_no_multiplex {
        args.push("-o".to_string());
        args.push("ControlMaster=no".to_string());
        args.push("-o".to_string());
        args.push("ControlPath=none".to_string());
    }
    args.push("-o".to_string());
    args.push(connect_timeout);
    args.push(host.to_string());
    args.push(remote_cmd.to_string());
    args
}

fn compute_ssh_connect_timeout_secs(remaining_secs: u64, abort_on_overflow: bool) -> u64 {
    if abort_on_overflow {
        // Review #397 [NIT 5]: leave headroom for the remote `worker-compat` timeout so
        // remote exit 124 diagnostics remain reachable on slow SSH handshakes.
        remaining_secs
            .saturating_sub(crate::worker_compat::WORKER_COMPAT_REMOTE_TIMEOUT_SECS + 1)
            .max(1)
    } else {
        remaining_secs
    }
}

fn run_ssh_bounded_capped_impl(
    host: &str,
    remote_cmd: &str,
    deadline: Instant,
    max_bytes: usize,
    interrupt_flag: Option<&AtomicI32>,
    abort_on_overflow: bool,
) -> BoundedSshOutcome {
    if let Some(flag) = interrupt_flag {
        let sig = flag.load(Ordering::SeqCst);
        if sig != 0 {
            return BoundedSshOutcome::Interrupted(sig);
        }
    }
    if Instant::now() >= deadline {
        return BoundedSshOutcome::TimedOut;
    }
    let remaining_secs = deadline
        .saturating_duration_since(Instant::now())
        .as_secs()
        .clamp(1, 10);
    let connect_timeout_secs =
        compute_ssh_connect_timeout_secs(remaining_secs, abort_on_overflow);
    let ssh_args =
        build_ssh_bounded_capped_args(host, remote_cmd, connect_timeout_secs, abort_on_overflow);
    let mut cmd = Command::new("ssh");
    cmd.args(&ssh_args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let parent_pid = std::process::id() as libc::pid_t;
    unsafe {
        cmd.pre_exec(move || {
            libc::setpgid(0, 0);
            // Review #283 NIT 3: even if the coordinator process is hard-killed (`SIGKILL`)
            // mid-probe, deliver SIGTERM to the SSH child immediately on Linux.
            #[cfg(target_os = "linux")]
            if abort_on_overflow {
                libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGTERM);
                if libc::getppid() != parent_pid {
                    libc::_exit(143);
                }
            }
            Ok(())
        });
    }
    let child = match cmd.spawn() {
        Ok(c) => c,
        Err(err) => return BoundedSshOutcome::SpawnFailed(err.to_string()),
    };
    let pgid = child.id() as i32;
    let cap = if abort_on_overflow {
        max_bytes.saturating_add(1)
    } else {
        max_bytes
    };
    wait_child_with_output_bounded_inner(
        child,
        pgid,
        deadline,
        Duration::from_millis(100),
        Duration::from_millis(25),
        Some(cap),
        interrupt_flag,
        abort_on_overflow,
        abort_on_overflow,
    )
}

pub(crate) fn run_ssh_bounded_capped(
    host: &str,
    remote_cmd: &str,
    deadline: Instant,
    max_bytes: usize,
    interrupt_flag: Option<&AtomicI32>,
) -> BoundedSshOutcome {
    run_ssh_bounded_capped_impl(host, remote_cmd, deadline, max_bytes, interrupt_flag, false)
}

/// Strictly bounded SSH helper for `worker-compat` probes (Review #267 I3):
/// reads at most `max_bytes + 1` bytes per stream, immediately kills `-pgid` and returns
/// `OutputExceeded` on overflow, cleans up leftover processes in `-pgid` on timeout, signal, OR
/// normal exit, and disables SSH ControlMaster multiplexing (`ControlMaster=no`, `ControlPath=none`).
pub(crate) fn run_ssh_bounded_strict_capped(
    host: &str,
    remote_cmd: &str,
    deadline: Instant,
    max_bytes: usize,
    interrupt_flag: Option<&AtomicI32>,
) -> BoundedSshOutcome {
    run_ssh_bounded_capped_impl(host, remote_cmd, deadline, max_bytes, interrupt_flag, true)
}

pub(crate) fn run_ssh_bounded(
    host: &str,
    remote_cmd: &str,
    deadline: Instant,
) -> Option<std::process::Output> {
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
    let child = cmd.spawn().ok()?;
    let pgid = child.id() as i32;
    wait_child_with_output_bounded(
        child,
        pgid,
        deadline,
        Duration::from_millis(100),
        Duration::from_millis(50),
    )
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

/// New remote unit identities carry a receipt-format suffix; old units still
/// running during a rolling coordinator upgrade use the legacy integer file.
fn has_remote_receipt_generation(unit_base: &str) -> bool {
    unit_base.rsplit_once("-r1-").is_some_and(|(_, generation)| {
        generation.len() == 32 && generation.bytes().all(|b| b.is_ascii_hexdigit())
    })
}

fn parse_remote_exit_receipt(raw: &str, job_id: i64, unit_name: &str) -> Option<i32> {
    let unit_base = unit_name.strip_suffix(".service").unwrap_or(unit_name);
    let raw = raw.trim();
    let code = if has_remote_receipt_generation(unit_base) {
        let mut fields = raw.split_ascii_whitespace();
        if fields.next()? != "peerswarm-exit-v1"
            || fields.next()?.parse::<i64>().ok()? != job_id
            || fields.next()? != unit_name
        {
            return None;
        }
        let code = fields.next()?.parse::<i32>().ok()?;
        if fields.next().is_some() {
            return None;
        }
        code
    } else {
        // Existing jobs keep their exact persisted path and old shell receipt.
        raw.parse::<i32>().ok()?
    };
    (0..=255).contains(&code).then_some(code)
}

/// A missing/malformed/stale command receipt can retain a nonzero SSH diagnostic,
/// but must never promote a zero launcher return to job success. The remote unit
/// must already be verified ended; this does not authorize releasing a fence.
fn remote_completion_code(receipt: Option<i32>, observed_ssh_code: Option<i32>, active_state: &str) -> i32 {
    receipt.unwrap_or_else(|| {
        let code = observed_ssh_code.filter(|&c| c != 0)
            .unwrap_or(if active_state == "failed" { 1 } else { 137 });
        eprintln!("[peerswarm-remote] no matching command completion receipt; remote unit ended ({active_state}), launcher exit={observed_ssh_code:?}; failing closed (exit {code})");
        code
    })
}

/// Read remote exit file ONLY as exit-code evidence AFTER `ConfirmedEnded`.
fn read_remote_exit_code(host: &str, remote_exit: &str, job_id: i64, unit_name: &str, deadline: Instant) -> Option<i32> {
    if remote_exit.is_empty() {
        return None;
    }
    let cmd = format!("cat {}", shell_quote(remote_exit));
    let out = run_ssh_bounded(host, &cmd, deadline)?;
    if !out.status.success() {
        return None;
    }
    parse_remote_exit_receipt(std::str::from_utf8(&out.stdout).ok()?, job_id, unit_name)
}

/// Read remote exit file for a unit from its EXACT persisted `remote_units_dir`
/// (or `/tmp` for legacy rows where `remote_units_dir IS NULL`). Never re-guesses from filesystem!
fn read_remote_exit_code_for_unit(
    host: &str,
    remote_units_dir: &str,
    unit_base: &str,
    job_id: i64,
    deadline: Instant,
) -> Option<i32> {
    let remote_exit = format!("{remote_units_dir}/{unit_base}.exit");
    read_remote_exit_code(host, &remote_exit, job_id, &format!("{unit_base}.service"), deadline)
}

fn configured_remote_stop_grace_secs() -> u64 {
    std::env::var("PEERSWARM_REMOTE_STOP_GRACE_SECS")
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .filter(|&v| v > 0)
        .unwrap_or(70)
}

fn configured_sync_timeout_secs() -> u64 {
    std::env::var("PEERSWARM_SYNC_TIMEOUT_SECS")
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .filter(|&v| v > 0)
        .unwrap_or(300)
}

/// Atomically evaluate & fence the remote launch claim via non-blocking kernel `flock`
/// against the job's EXACT persisted `remote_units_dir` (never shifting namespaces mid-lifecycle):
/// - `FencedQuiescent`: no remote launcher holds the claim lock, and `<rdir>/<unit>.claim/fenced`
///   was durably created under the exclusive lock so no delayed launch can ever start `systemd-run`.
/// - `LauncherAlive`: a remote SSH launcher currently holds `<rdir>/<unit>.claim/launch.lock`.
/// - `Unknown`: SSH/flock failed or timed out; caller MUST keep the coordinator lease fenced.
fn claim_remote_fence(
    host: &str,
    remote_units_dir: &str,
    unit_base: &str,
    deadline: Instant,
) -> RemoteFenceCheck {
    let claim_dir = format!("{remote_units_dir}/{unit_base}.claim");
    let claim_lock = format!("{claim_dir}/launch.lock");
    let claim_fenced = format!("{claim_dir}/fenced");
    let cmd = format!(
        "mkdir -p {rdir} {cdir} && exec 9>{clock} && if flock -n 9; then : > {cfenced} && echo FENCED_QUIESCENT; else echo LAUNCHER_ALIVE; fi",
        rdir = shell_quote(remote_units_dir),
        cdir = shell_quote(&claim_dir),
        clock = shell_quote(&claim_lock),
        cfenced = shell_quote(&claim_fenced),
    );
    let Some(out) = run_ssh_bounded(host, &cmd, deadline) else {
        return RemoteFenceCheck::Unknown {
            reason: format!("remote fence claim timed out or failed to spawn on {host}"),
        };
    };
    if !out.status.success() {
        return RemoteFenceCheck::Unknown {
            reason: format!(
                "remote fence claim exited {:?}: {}",
                out.status.code(),
                String::from_utf8_lossy(&out.stderr).trim()
            ),
        };
    }
    let stdout = String::from_utf8_lossy(&out.stdout);
    let last = stdout.lines().rev().find(|l| !l.trim().is_empty()).map(str::trim);
    match last {
        Some("FENCED_QUIESCENT") => RemoteFenceCheck::FencedQuiescent,
        Some("LAUNCHER_ALIVE") => RemoteFenceCheck::LauncherAlive,
        other => RemoteFenceCheck::Unknown {
            reason: format!("unexpected remote fence claim output: {other:?}"),
        },
    }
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
        reason: stop_err_note.unwrap_or_else(|| "verification deadline expired".to_string()),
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

/// Deterministically fence the remote claim (`flock -n` + write `fenced`), stop the remote unit,
/// and require BOTH `FencedQuiescent` AND authoritative `ConfirmedEnded` before returning
/// `ConfirmedEnded`. Eliminates any mid-handshake launch-vs-stop race without sleep heuristics.
fn stop_and_verify_remote_unit_fenced(
    host: &str,
    remote_units_dir: &str,
    unit_base: &str,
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
        reason: stop_err_note.unwrap_or_else(|| "verification deadline expired".to_string()),
    };
    let mut consecutive_unknown = 0usize;

    while Instant::now() < deadline {
        match claim_remote_fence(host, remote_units_dir, unit_base, deadline) {
            RemoteFenceCheck::FencedQuiescent => {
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
            }
            RemoteFenceCheck::LauncherAlive => {
                // Remote SSH launcher still holds flock -> issue stop so `systemd-run --wait`
                // terminates and releases flock; NEVER trust `not-found` while launcher is alive!
                consecutive_unknown = 0;
                let _ = run_ssh_bounded(host, &stop_cmd, deadline);
                last_check = RemoteUnitCheck::StillActive {
                    active_state: "launcher-alive".to_string(),
                };
            }
            RemoteFenceCheck::Unknown { reason } => {
                consecutive_unknown += 1;
                last_check = RemoteUnitCheck::Unknown { reason };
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

/// Poll remote claim & unit state until BOTH `FencedQuiescent` AND `ConfirmedEnded`, honoring
/// local signals cleanly. If host remains unreachable after bounded probes, returns `Unknown`
/// (caller MUST keep ticket fenced!).
#[allow(clippy::too_many_arguments)]
fn wait_remote_unit_until_ended(
    conn: &Connection,
    job_id: i64,
    host: &str,
    remote_units_dir: &str,
    unit_base: &str,
    unit_name: &str,
    stop_grace: Duration,
) -> (RemoteUnitCheck, Option<i32>) {
    let mut consecutive_unknown = 0usize;

    loop {
        let sig = REMOTE_RECEIVED_SIGNAL.load(Ordering::SeqCst);
        if sig != 0 {
            persist_terminate_intent(conn, job_id);
            let check = stop_and_verify_remote_unit_fenced(
                host,
                remote_units_dir,
                unit_base,
                unit_name,
                stop_grace,
            );
            return (check, None);
        }

        let probe_deadline = Instant::now() + Duration::from_secs(10);
        match claim_remote_fence(host, remote_units_dir, unit_base, probe_deadline) {
            RemoteFenceCheck::FencedQuiescent => {
                match query_remote_unit_authoritative(host, unit_name, probe_deadline) {
                    RemoteUnitCheck::ConfirmedEnded { active_state } => {
                        let code = read_remote_exit_code_for_unit(
                            host,
                            remote_units_dir,
                            unit_base,
                            job_id,
                            Instant::now() + Duration::from_secs(8),
                        );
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
            }
            RemoteFenceCheck::LauncherAlive => {
                consecutive_unknown = 0;
            }
            RemoteFenceCheck::Unknown { reason } => {
                consecutive_unknown += 1;
                if consecutive_unknown >= 4 {
                    return (RemoteUnitCheck::Unknown { reason }, None);
                }
            }
        }

        for _ in 0..5 {
            let sig = REMOTE_RECEIVED_SIGNAL.load(Ordering::SeqCst);
            if sig != 0 {
                persist_terminate_intent(conn, job_id);
                let check = stop_and_verify_remote_unit_fenced(
                    host,
                    remote_units_dir,
                    unit_base,
                    unit_name,
                    stop_grace,
                );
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

fn ungranted_lease_history(conn: &Connection, rec: &JobRecord) -> bool {
    let locks = serde_json::from_str::<Vec<String>>(&rec.locks_json);
    if !locks.is_ok_and(|locks| locks.iter().any(|lock| !lock.trim().is_empty())) {
        return false;
    }
    conn.query_row(
        "SELECT EXISTS (
             SELECT 1 FROM resource_tickets
             WHERE job_id = ?1 AND state = 'released' AND granted_at IS NULL
         ) AND NOT EXISTS (
             SELECT 1 FROM resource_tickets
             WHERE job_id = ?1 AND granted_at IS NOT NULL
         )",
        [rec.id],
        |row| row.get(0),
    )
    .unwrap_or(false)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OomdKillMatchKind {
    JobUnit,
    NearbyContainer,
}

impl OomdKillMatchKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::JobUnit => "job_unit",
            Self::NearbyContainer => "nearby_container",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct OomdKillDiagnostic {
    summary: String,
    match_kind: Option<OomdKillMatchKind>,
    oomd_lines: Vec<String>,
}

fn is_sigkill_exit(exit_code: i64) -> bool {
    exit_code == EXIT_SIGKILL || exit_code == -9
}

fn truncate_single_line(raw: &str, max_chars: usize) -> String {
    let cleaned = raw.trim().replace(['\r', '\n'], " ");
    let mut out = String::new();
    for (idx, ch) in cleaned.chars().enumerate() {
        if idx >= max_chars {
            break;
        }
        out.push(ch);
    }
    out
}

fn extract_killed_cgroup_path(line: &str) -> Option<&str> {
    let after = line.split_once("Killed ")?.1;
    let path = after.split_whitespace().next()?;
    (!path.is_empty()).then_some(path)
}

fn is_container_killed_cgroup(path: &str) -> bool {
    path.contains("/docker-")
        || path.contains("/libpod-")
        || path.contains("/cuteafd-containers.slice/")
        || path.starts_with("docker-")
        || path.starts_with("libpod-")
}

fn parse_journal_line_epoch(line: &str) -> Option<i64> {
    let ts_token = line.split_whitespace().next()?;
    DateTime::parse_from_rfc3339(ts_token)
        .ok()
        .map(|dt| dt.timestamp())
}

fn parse_oomd_kill_lines(
    raw: &str,
    unit_name: &str,
    limit: usize,
    container_window: Option<(i64, i64)>,
) -> Option<(OomdKillMatchKind, Vec<String>)> {
    if limit == 0 {
        return None;
    }
    let kills: Vec<String> = raw
        .lines()
        .filter(|line| extract_killed_cgroup_path(line).is_some())
        .map(|line| truncate_single_line(line, OOMD_MAX_LINE_LEN))
        .filter(|line| !line.is_empty())
        .collect();
    if kills.is_empty() {
        return None;
    }
    if !unit_name.is_empty() {
        let exact: Vec<String> = kills
            .iter()
            .filter(|line| {
                extract_killed_cgroup_path(line).is_some_and(|path| path.contains(unit_name))
            })
            .cloned()
            .collect();
        if !exact.is_empty() {
            let start = exact.len().saturating_sub(limit);
            return Some((OomdKillMatchKind::JobUnit, exact[start..].to_vec()));
        }
    }
    let container_kills: Vec<String> = kills
        .iter()
        .filter(|line| {
            let Some(path) = extract_killed_cgroup_path(line) else {
                return false;
            };
            if !is_container_killed_cgroup(path) {
                return false;
            }
            if let Some((min_ts, max_ts)) = container_window {
                match parse_journal_line_epoch(line) {
                    Some(ts) => ts >= min_ts && ts <= max_ts,
                    None => false,
                }
            } else {
                true
            }
        })
        .cloned()
        .collect();
    if !container_kills.is_empty() {
        let start = container_kills.len().saturating_sub(limit);
        return Some((
            OomdKillMatchKind::NearbyContainer,
            container_kills[start..].to_vec(),
        ));
    }
    None
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct OomdQueryWindows {
    /// Bounds passed to `journalctl` (`--since`..`--until`), covering full job span for exact unit kills.
    query_since: i64,
    query_until: i64,
    /// Tighter trailing exit window (`[max(started-2, finished-90), finished+5]`) for non-unit container fallback matches.
    container_since: i64,
    container_until: i64,
}

fn oomd_query_windows(started_at: &str, finished_at: &str) -> Option<OomdQueryWindows> {
    let started_dt = DateTime::parse_from_rfc3339(started_at).ok()?;
    let finished_dt = DateTime::parse_from_rfc3339(finished_at).ok()?;
    let query_since = started_dt.timestamp().saturating_sub(2).max(0);
    let query_until = finished_dt
        .timestamp()
        .saturating_add(5)
        .max(query_since.saturating_add(1));
    let container_since = query_since.max(
        finished_dt
            .timestamp()
            .saturating_sub(OOMD_CONTAINER_LOOKBACK_SECS)
            .max(0),
    );
    let container_until = query_until.max(container_since.saturating_add(1));
    Some(OomdQueryWindows {
        query_since,
        query_until,
        container_since,
        container_until,
    })
}

fn compute_oomd_probe_deadline(now: Instant, caller_deadline: Option<Instant>) -> Option<Instant> {
    let cap = now + OOMD_JOURNAL_TIMEOUT;
    match caller_deadline {
        None => Some(cap),
        Some(dl) => {
            let rem = dl.saturating_duration_since(now);
            if rem < OOMD_MIN_REMAINING_BUDGET {
                None
            } else {
                Some(dl.min(cap))
            }
        }
    }
}

fn query_local_oomd_journal_with_bin(
    journalctl_bin: &str,
    since_epoch: i64,
    until_epoch: i64,
    deadline: Instant,
) -> Option<String> {
    if Instant::now() >= deadline {
        return None;
    }
    let since_arg = format!("@{}", since_epoch.max(0));
    let until_arg = format!("@{}", until_epoch.max(since_epoch.saturating_add(1)));
    let mut cmd = Command::new(journalctl_bin);
    cmd.args([
        "-u",
        "systemd-oomd",
        "--since",
        &since_arg,
        "--until",
        &until_arg,
        "-r",
        "-n",
        OOMD_JOURNAL_MAX_LINES,
        "--no-pager",
        "-o",
        "short-iso",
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
    let child = cmd.spawn().ok()?;
    let pgid = child.id() as i32;
    match wait_child_with_output_bounded_inner(
        child,
        pgid,
        deadline,
        Duration::from_millis(50),
        Duration::from_millis(25),
        Some(OOMD_JOURNAL_MAX_BYTES),
        None,
        true,
        false,
    ) {
        BoundedSshOutcome::Output(out) if out.status.success() => {
            // `-r` returns newest entries first so the byte/line cap never drops exit-time kills;
            // restore chronological order for callers and logs.
            let text = String::from_utf8_lossy(&out.stdout);
            let mut lines: Vec<&str> = text.lines().collect();
            lines.reverse();
            Some(lines.join("\n"))
        }
        _ => None,
    }
}

fn build_oomd_kill_diagnostic<F>(
    rec: &JobRecord,
    exit_code: i64,
    finished_at: &str,
    caller_deadline: Option<Instant>,
    probe: F,
) -> Option<OomdKillDiagnostic>
where
    F: FnOnce(i64, i64, Instant) -> Option<String>,
{
    if exit_code == 0 || rec.cancel_requested || effective_exec_mode(rec) != "local" {
        return None;
    }
    let sigkill = is_sigkill_exit(exit_code);
    let windows = oomd_query_windows(&rec.started_at, finished_at);
    let probe_deadline = compute_oomd_probe_deadline(Instant::now(), caller_deadline);
    let raw_opt = match (windows, probe_deadline) {
        (Some(w), Some(dl)) => probe(w.query_since, w.query_until, dl),
        _ => None,
    };
    let parsed = match (raw_opt.as_deref(), windows) {
        (Some(raw), Some(w)) => parse_oomd_kill_lines(
            raw,
            &rec.unit_name,
            OOMD_MAX_LINES,
            Some((w.container_since, w.container_until)),
        ),
        _ => None,
    };

    match parsed {
        Some((OomdKillMatchKind::JobUnit, oomd_lines)) => {
            let summary = if sigkill {
                format!(
                    "exited with {exit_code} (SIGKILL; systemd-oomd killed this job's systemd unit)"
                )
            } else {
                format!("exited with {exit_code} (systemd-oomd killed this job's systemd unit)")
            };
            Some(OomdKillDiagnostic {
                summary,
                match_kind: Some(OomdKillMatchKind::JobUnit),
                oomd_lines,
            })
        }
        Some((OomdKillMatchKind::NearbyContainer, oomd_lines)) => {
            let summary = if sigkill {
                format!(
                    "exited with {exit_code} (SIGKILL; nearby container kill in systemd-oomd near job exit; container ownership unverified)"
                )
            } else {
                format!(
                    "exited with {exit_code} while a nearby container was killed by systemd-oomd near job exit (a wrapper may have masked exit 137; container ownership unverified)"
                )
            };
            Some(OomdKillDiagnostic {
                summary,
                match_kind: Some(OomdKillMatchKind::NearbyContainer),
                oomd_lines,
            })
        }
        None if sigkill => {
            let summary = if raw_opt.is_some() {
                format!(
                    "exited with {exit_code} (SIGKILL; OOM or external kill; no matching systemd-oomd entry)"
                )
            } else {
                format!(
                    "exited with {exit_code} (SIGKILL; OOM or external kill; systemd-oomd journal not checked or unavailable)"
                )
            };
            Some(OomdKillDiagnostic {
                summary,
                match_kind: None,
                oomd_lines: Vec::new(),
            })
        }
        None => None,
    }
}

fn append_job_oom_diagnostic_log(ws: &Workspace, rec: &JobRecord, diag: &OomdKillDiagnostic) {
    let Some(path) = resolve_local_log_path(ws, rec) else {
        return;
    };
    if !path
        .symlink_metadata()
        .map(|m| m.file_type().is_file())
        .unwrap_or(false)
    {
        return;
    }
    let Ok(mut file) = std::fs::OpenOptions::new().append(true).open(&path) else {
        return;
    };
    let _ = writeln!(
        file,
        "[peerswarm-job #{} {}] diagnostic: {}",
        rec.id, rec.unit_name, diag.summary
    );
    for line in &diag.oomd_lines {
        let _ = writeln!(
            file,
            "[peerswarm-job #{} {}] systemd-oomd: {}",
            rec.id, rec.unit_name, line
        );
    }
}

fn emit_job_terminal_notifications(
    ws: &Workspace,
    conn: &Connection,
    rec: &JobRecord,
    status: &str,
    exit_code: i64,
) -> Result<()> {
    emit_job_terminal_notifications_with_diag(ws, conn, rec, status, exit_code, None)
}

fn emit_job_terminal_notifications_with_diag(
    ws: &Workspace,
    conn: &Connection,
    rec: &JobRecord,
    status: &str,
    exit_code: i64,
    oomd_diag: Option<&OomdKillDiagnostic>,
) -> Result<()> {
    let event_kind = match status {
        "succeeded" => "job.succeeded",
        "stopped" => "job.stopped",
        _ => "job.failed",
    };
    let actor = rec.peer_id.as_deref().unwrap_or("operator");
    let event_summary = format!(
        "Job #{} '{}' {} (exit={})",
        rec.id, rec.name, status, exit_code
    );
    let mut event_details = serde_json::json!({
        "job_id": rec.id,
        "name": rec.name,
        "host": rec.host,
        "exit_code": exit_code,
        "status": status,
        "log_path": rec.log_path,
    });
    if let Some(diag) = oomd_diag {
        if let Some(obj) = event_details.as_object_mut() {
            obj.insert(
                "oom_diagnostic".to_string(),
                serde_json::Value::String(diag.summary.clone()),
            );
            if let Some(kind) = diag.match_kind {
                obj.insert(
                    "oom_match_kind".to_string(),
                    serde_json::Value::String(kind.as_str().to_string()),
                );
            }
            if !diag.oomd_lines.is_empty() {
                obj.insert("oomd_kills".to_string(), serde_json::json!(diag.oomd_lines));
            }
        }
    }
    retry_terminal_notify_write(conn, || {
        log_event(conn, event_kind, actor, &event_summary, Some(&event_details))
    })?;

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
        // Exit 75 is also a valid payload exit code, including after a successful
        // grant. Require a locked job with positive ungranted ticket history and
        // no prior grant for this exact job ID. Missing/unreadable receipts must
        // not prevent the ordinary failure alert or attach a misleading hint.
        let body = if exit_code == i64::from(crate::resource::EXIT_WAIT_TIMEOUT)
            && ungranted_lease_history(conn, rec)
        {
            format!("{body}\nExit 75 can indicate lease wait expiry; check the log for the resource timeout diagnostic and effective wait. For a confirmed expiry of a job with --locks, choose a longer --wait if needed and explicitly resubmit (no automatic retry).")
        } else {
            body
        };
        let body = if let Some(diag) = oomd_diag {
            let mut out = format!("{body}\nDiagnostic: {}", diag.summary);
            for line in &diag.oomd_lines {
                out.push_str("\nsystemd-oomd: ");
                out.push_str(line);
            }
            out
        } else {
            body
        };
        let owner_client_id = format!("job-{}-{}-{}", rec.id, status, recipient);
        let _ = retry_terminal_notify_write(conn, || {
            mail::send_mail_ext(
                ws,
                conn,
                mail::SendMailInput {
                    from_peer: crate::mail::SYSTEM_SENDER,
                    to_target: recipient,
                    kind: "alert",
                    priority: "high",
                    subject: &subj,
                    body: &body,
                    item_id: rec.item_id,
                    tier_hint: None,
                    thread_id: None,
                    // Item #123: no raw log chip. The subject and body name `job #<id>`, which the dashboard opens as the
                    // redacted job log.
                    artifact_path: None,
                    allow_nudge: true,
                },
                None,
                Some(&owner_client_id),
            )
        });
        if rec.notify_master && recipient != ws.config.project.master {
            let master_client_id =
                format!("job-{}-{}-{}", rec.id, status, ws.config.project.master);
            // Sent from system like the owner's copy (#700); the body names the owner instead.
            let master_body = format!("{body}\nOwner: {recipient}");
            let _ = retry_terminal_notify_write(conn, || {
                mail::send_mail_ext(
                    ws,
                    conn,
                    mail::SendMailInput {
                        from_peer: crate::mail::SYSTEM_SENDER,
                        to_target: "master",
                        kind: "alert",
                        priority: "high",
                        subject: &subj,
                        body: &master_body,
                        item_id: rec.item_id,
                        tier_hint: None,
                        thread_id: None,
                        artifact_path: None,
                        allow_nudge: true,
                    },
                    None,
                    Some(&master_client_id),
                )
            });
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
    mark_job_finished_with_deadline(ws, conn, job_id, exit_code, None)
}

fn mark_job_finished_with_deadline(
    ws: &Workspace,
    conn: &Connection,
    job_id: i64,
    exit_code: i64,
    caller_deadline: Option<Instant>,
) -> Result<JobRecord> {
    mark_job_finished_with_oomd_probe(
        ws,
        conn,
        job_id,
        exit_code,
        caller_deadline,
        |since, until, probe_dl| {
            if cfg!(test) || crate::tmux::is_test_tmux_isolation_active() {
                return None;
            }
            query_local_oomd_journal_with_bin("journalctl", since, until, probe_dl)
        },
    )
}

fn mark_job_finished_with_oomd_probe<F>(
    ws: &Workspace,
    conn: &Connection,
    job_id: i64,
    mut exit_code: i64,
    caller_deadline: Option<Instant>,
    oomd_probe: F,
) -> Result<JobRecord>
where
    F: FnOnce(i64, i64, Instant) -> Option<String>,
{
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
                // Atomic remote finalization normally records both status and code. A
                // legacy/interrupted terminal row with no durable code must not accept
                // zero from the local supervisor callback as proof of remote success.
                if exit_code == 0 && rec.exit_code != Some(0) && !rec.cancel_requested {
                    exit_code = 1;
                }
            }
            Some("starting") | Some("queued") if rec.ticket_seq.is_none() => {
                // Never dispatched remotely (e.g., lock wait timeout or canceled before grant).
                // A local waiter exiting 0 is not command completion.
                if exit_code == 0 && !rec.cancel_requested {
                    exit_code = 1;
                }
                conn.execute(
                    "UPDATE jobs SET remote_phase = 'terminal' WHERE id = ?1",
                    params![job_id],
                )?;
            }
            _ => {
                // Remote dispatch occurred and termination is NOT confirmed ended!
                // Keep non-terminal and preserve `'dispatching'` until claim quiescence resolves.
                let now = now_iso();
                if let Some(seq) = rec.ticket_seq {
                    let _ = conn.execute(
                        "UPDATE resource_tickets SET release_by_epoch = NULL WHERE seq = ?1",
                        params![seq],
                    );
                }
                conn.execute(
                    "UPDATE jobs
                        SET remote_phase = CASE WHEN remote_phase = 'terminal' THEN 'terminal' ELSE 'reconciling' END,
                            last_checked_at = ?1
                      WHERE id = ?2",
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

    let oomd_diag = if status == "failed" {
        let diag =
            build_oomd_kill_diagnostic(&rec, exit_code, &now, caller_deadline, oomd_probe);
        if let Some(ref d) = diag {
            append_job_oom_diagnostic_log(ws, &rec, d);
        }
        diag
    } else {
        None
    };

    emit_job_terminal_notifications_with_diag(
        ws,
        conn,
        &rec,
        status,
        exit_code,
        oomd_diag.as_ref(),
    )?;
    get_job(conn, job_id)
}

/// Reconcile a fenced `remote_supervised` job against its remote host.
/// Preconditions enforced here:
/// 1. Local supervisor MUST be authoritatively confirmed `LocalSupervisorState::Ended`.
/// 2. Remote claim MUST be deterministically fenced (`FencedQuiescent` via `flock -n` + write
///    `/tmp/<unit>.claim/fenced`) BEFORE trusting `LoadState=not-found` or releasing the fence.
/// 3. Enforces crash-proof `--max-run` by issuing remote stop if `max_run_secs` has elapsed even
///    when the local supervisor died without running a signal handler (`terminate_requested == false`).
fn reconcile_fenced_remote_job(
    ws: &Workspace,
    conn: &Connection,
    job: &JobRecord,
    deadline: Instant,
) -> Result<ReconcileOutcome> {
    if Instant::now() >= deadline {
        return Ok(ReconcileOutcome::PendingHostUnreachable);
    }
    // Defensive quiescence precondition: NEVER probe/release a fence while local supervisor is
    // alive or its state is unknown!
    if check_local_supervisor_state(job, Some(deadline)) != LocalSupervisorState::Ended {
        return Ok(ReconcileOutcome::PendingHostHealthy);
    }

    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return Ok(ReconcileOutcome::PendingHostUnreachable);
    }

    let unit_base = job.unit_name.trim_end_matches(".service");
    let max_run_overran = job
        .ticket_seq
        .map(|seq| check_max_run_elapsed(conn, seq))
        .unwrap_or(false);
    let needs_stop = job.cancel_requested || job.terminate_requested || max_run_overran;

    let Ok(remote_units_dir) = reconcile_remote_units_dir(job) else {
        // Unknown or corrupted persisted claim identity -> retain allocation safely!
        mark_remote_reconciling(conn, job.id, job.ticket_seq);
        return Ok(ReconcileOutcome::PendingHostUnreachable);
    };

    let check = if needs_stop {
        stop_and_verify_remote_unit_fenced(
            &job.host,
            remote_units_dir,
            unit_base,
            &job.unit_name,
            remaining,
        )
    } else {
        // Deterministically fence the remote launch claim BEFORE trusting any `not-found` response!
        match claim_remote_fence(&job.host, remote_units_dir, unit_base, deadline) {
            RemoteFenceCheck::FencedQuiescent => {
                query_remote_unit_authoritative(&job.host, &job.unit_name, deadline)
            }
            RemoteFenceCheck::LauncherAlive => RemoteUnitCheck::StillActive {
                active_state: "launcher-alive".to_string(),
            },
            RemoteFenceCheck::Unknown { reason } => RemoteUnitCheck::Unknown { reason },
        }
    };

    match check {
        RemoteUnitCheck::ConfirmedEnded { active_state } => {
            // Confirm any labelled Docker containers on the remote host are stopped & gone
            // BEFORE unfencing/releasing the coordinator resource lease!
            match crate::docker_teardown::stop_and_verify_remote_job_containers(
                ws,
                &job.host,
                job.id,
                &job.unit_name,
                deadline,
            ) {
                crate::docker_teardown::DockerTeardownCheck::ConfirmedClear { .. } => {}
                crate::docker_teardown::DockerTeardownCheck::StillRunning { reason } => {
                    eprintln!(
                        "[peerswarm-remote] reconcile job #{} on {}: remote Docker container(s) still running ({reason}); keeping lease fenced",
                        job.id, job.host
                    );
                    mark_remote_reconciling(conn, job.id, job.ticket_seq);
                    return Ok(ReconcileOutcome::PendingHostHealthy);
                }
                crate::docker_teardown::DockerTeardownCheck::Unknown { reason } => {
                    eprintln!(
                        "[peerswarm-remote] reconcile job #{} on {}: remote Docker container teardown unconfirmed ({reason}); keeping lease fenced",
                        job.id, job.host
                    );
                    mark_remote_reconciling(conn, job.id, job.ticket_seq);
                    return Ok(ReconcileOutcome::PendingHostUnreachable);
                }
            }
            // Strict overall deadline: never extend past `deadline`!
            let exit_dl = deadline.min(Instant::now() + Duration::from_secs(5));
            let remote_code =
                read_remote_exit_code_for_unit(&job.host, remote_units_dir, unit_base, job.id, exit_dl);
            let (status, exit_code): (&str, i64) = if job.cancel_requested {
                ("stopped", remote_code.unwrap_or(143) as i64)
            } else if max_run_overran {
                ("failed", resource::EXIT_MAX_RUN_OVERRAN as i64)
            } else if job.terminate_requested {
                ("failed", remote_code.unwrap_or(143) as i64)
            } else if let Some(code) = remote_code {
                (if code == 0 { "succeeded" } else { "failed" }, code as i64)
            } else {
                // Confirmed ended without remote exit file -> never infer success 0!
                ("failed", if active_state == "failed" { 1 } else { 137 })
            };

            finalize_fenced_remote_job_atomic(
                ws,
                conn,
                job.id,
                job.ticket_seq,
                status,
                exit_code,
            )?;
            Ok(ReconcileOutcome::Finalized)
        }
        RemoteUnitCheck::StillActive { active_state } => {
            if active_state != "launcher-alive" {
                // Remote unit is confirmed running (dispatch succeeded); safe to move to `reconciling`.
                if let Ok(tx) = ImmediateTx::begin(conn) {
                    if let Some(seq) = job.ticket_seq {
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
                        params![now_iso(), job.id],
                    );
                    let _ = tx.commit();
                }
            } else {
                mark_remote_reconciling(conn, job.id, job.ticket_seq);
            }
            Ok(ReconcileOutcome::PendingHostHealthy)
        }
        RemoteUnitCheck::Unknown { .. } => {
            mark_remote_reconciling(conn, job.id, job.ticket_seq);
            Ok(ReconcileOutcome::PendingHostUnreachable)
        }
    }
}

/// Automatically reconcile orphaned/reconciling fenced `remote_supervised` jobs whose local
/// supervisor has authoritatively ended, strictly bounded by `budget` for periodic collectors.
/// Rotates scan order across ticks, tracks unreachable hosts per tick to avoid repeated timeouts,
/// and allocates a fair per-job sub-budget so one dead host never starves healthy orphans.
pub fn reconcile_fenced_remote_jobs(
    ws: &Workspace,
    conn: &Connection,
    budget: Duration,
) -> Result<usize> {
    let overall_deadline = Instant::now() + budget;
    let mut candidates: Vec<JobRecord> = list_jobs_raw(conn, false, None, None)?
        .into_iter()
        .filter(|job| {
            effective_exec_mode(job) == "remote_supervised"
                && matches!(
                    job.remote_phase.as_deref(),
                    Some("dispatching") | Some("running") | Some("stopping") | Some("reconciling")
                )
        })
        .collect();
    if candidates.is_empty() {
        return Ok(0);
    }

    // Deterministic order (`id ASC`) rotated each tick so no host/job sits permanently at the tail
    candidates.sort_by_key(|j| j.id);
    let len = candidates.len();
    let offset = COLLECTOR_ROTATE_IDX.fetch_add(1, Ordering::Relaxed) % len;
    candidates.rotate_left(offset);

    let mut failed_hosts: HashSet<String> = HashSet::new();
    let mut reconciled = 0usize;

    for (idx, job) in candidates.iter().enumerate() {
        let now = Instant::now();
        if now >= overall_deadline {
            break;
        }
        if failed_hosts.contains(&job.host) {
            continue;
        }
        let remaining_jobs = (len - idx).max(1) as u32;
        let rem_total = overall_deadline.saturating_duration_since(now);
        let slice = (rem_total / remaining_jobs)
            .min(Duration::from_secs(2))
            .max(Duration::from_millis(250))
            .min(rem_total);
        let job_deadline = now + slice;

        if check_local_supervisor_state(job, Some(job_deadline)) != LocalSupervisorState::Ended {
            continue;
        }
        mark_remote_reconciling(conn, job.id, job.ticket_seq);
        let refreshed = get_job(conn, job.id)?;
        if refreshed.status != "running" {
            continue;
        }
        match reconcile_fenced_remote_job(ws, conn, &refreshed, job_deadline)? {
            ReconcileOutcome::Finalized => {
                reconciled += 1;
            }
            ReconcileOutcome::PendingHostHealthy => {}
            ReconcileOutcome::PendingHostUnreachable => {
                failed_hosts.insert(job.host.clone());
            }
        }
    }
    Ok(reconciled)
}

// A recorded PID is only an identity when the persisted start time matches.
// In particular, zero/absent start ticks must not match a recycled PID.
fn verified_live_pid(pid: Option<i64>, ticks: Option<i64>) -> Option<(i64, i64)> {
    let (pid, ticks) = (pid?, ticks?);
    (pid > 1 && ticks > 0 && is_process_alive(pid, ticks)).then_some((pid, ticks))
}

fn local_launch_in_flight(job: &JobRecord) -> bool {
    job.pid.is_none()
        && verified_live_pid(job.launcher_pid, job.launcher_pid_start_ticks).is_some()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RemoteDirectProbeOutcome {
    Finalized,
    StillActive,
    Unknown,
}

fn probe_remote_direct_job(
    ws: &Workspace,
    conn: &Connection,
    job: &JobRecord,
    deadline: Instant,
) -> Result<RemoteDirectProbeOutcome> {
    if Instant::now() >= deadline {
        return Ok(RemoteDirectProbeOutcome::Unknown);
    }
    match query_remote_unit_authoritative(&job.host, &job.unit_name, deadline) {
        RemoteUnitCheck::ConfirmedEnded { active_state } => {
            let remote_exit = job.exit_file.split_once(':').map(|(_, p)| p).unwrap_or("");
            let exit_dl = deadline.min(Instant::now() + Duration::from_secs(5));
            // Never treat missing/unreadable remote exit evidence as exit=0 success!
            let code = read_remote_exit_code(&job.host, remote_exit, job.id, &job.unit_name, exit_dl)
                .map(|c| c as i64)
                .unwrap_or(if active_state == "failed" { 1 } else { 137 });
            let _ = mark_job_finished(ws, conn, job.id, code);
            Ok(RemoteDirectProbeOutcome::Finalized)
        }
        RemoteUnitCheck::StillActive { .. } => {
            let _ = conn.execute(
                "UPDATE jobs SET last_checked_at = ?1 WHERE id = ?2",
                params![now_iso(), job.id],
            );
            Ok(RemoteDirectProbeOutcome::StillActive)
        }
        RemoteUnitCheck::Unknown { .. } => Ok(RemoteDirectProbeOutcome::Unknown),
    }
}

/// Automatically reconcile unlocked/legacy `remote_direct` jobs whose remote systemd unit has
/// already ended, strictly bounded by `budget` for periodic collectors.
///
/// Only probes jobs whose `status == "running"` (never `"staging"` / `"dispatching"`) and whose
/// `last_checked_at` (or `started_at`) is at least `min_probe_interval` old, oldest-checked first,
/// tracking unreachable hosts per tick so one dead host never starves healthy remote hosts.
pub fn reconcile_remote_direct_jobs(
    ws: &Workspace,
    conn: &Connection,
    budget: Duration,
    min_probe_interval: Duration,
) -> Result<usize> {
    let overall_deadline = Instant::now() + budget;
    let now_utc = Utc::now();
    let min_age_secs = min_probe_interval.as_secs() as i64;
    let mut candidates: Vec<(String, JobRecord)> = list_jobs_raw(conn, false, None, None)?
        .into_iter()
        .filter(|job| effective_exec_mode(job) == "remote_direct" && job.status == "running")
        .filter_map(|job| {
            let check_ts = job
                .last_checked_at
                .as_deref()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or(job.started_at.as_str())
                .to_string();
            let due = if min_age_secs <= 0 {
                true
            } else {
                DateTime::parse_from_rfc3339(&check_ts)
                    .ok()
                    .map(|dt| (now_utc - dt.with_timezone(&Utc)).num_seconds() >= min_age_secs)
                    .unwrap_or(true)
            };
            due.then_some((check_ts, job))
        })
        .collect();
    if candidates.is_empty() {
        return Ok(0);
    }

    // Oldest-checked first (`(last_checked_at, id) ASC`), so healthy active jobs naturally rotate
    // to the back once their `last_checked_at` refreshes.
    candidates.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.id.cmp(&b.1.id)));

    let mut failed_hosts: HashSet<String> = HashSet::new();
    let mut reconciled = 0usize;

    for (_, job) in &candidates {
        let now = Instant::now();
        let rem_total = overall_deadline.saturating_duration_since(now);
        if rem_total < Duration::from_millis(250) {
            break;
        }
        if failed_hosts.contains(&job.host) {
            continue;
        }
        // Give each SSH check a realistic up-to-2s slice rather than dividing by backlog size.
        let job_deadline = now + Duration::from_secs(2).min(rem_total);
        match probe_remote_direct_job(ws, conn, job, job_deadline)? {
            RemoteDirectProbeOutcome::Finalized => {
                reconciled += 1;
            }
            RemoteDirectProbeOutcome::StillActive => {}
            RemoteDirectProbeOutcome::Unknown => {
                failed_hosts.insert(job.host.clone());
            }
        }
    }
    Ok(reconciled)
}

fn check_local_supervisor_state(
    job: &JobRecord,
    deadline: Option<Instant>,
) -> LocalSupervisorState {
    if systemd_user_available() {
        match query_local_systemd_state(&job.unit_name, deadline) {
            LocalUnitState::Active { .. } => LocalSupervisorState::Alive,
            LocalUnitState::Failed { .. }
            | LocalUnitState::Inactive { .. }
            | LocalUnitState::NotFound => {
                // With KillMode=mixed (or legacy KillMode=control-group), systemd reporting
                // NotFound/Inactive/Failed means the unit cgroup has exited. Only treat `job.pid`
                // as Alive if we have a matching positive `pid_start_ticks` (preventing PID-reuse
                // lockups after reboot/recycling).
                if verified_live_pid(job.pid, job.pid_start_ticks).is_some() {
                    return LocalSupervisorState::Alive;
                }
                LocalSupervisorState::Ended
            }
            LocalUnitState::Unknown => LocalSupervisorState::Unknown,
        }
    } else if let Some(pid) = job.pid {
        if verified_live_pid(job.pid, job.pid_start_ticks).is_some() {
            LocalSupervisorState::Alive
        } else if job.pid_start_ticks.is_none_or(|ticks| ticks <= 0)
            && is_process_alive(pid, 0)
        {
            // Without a unit observation OR an identity, we cannot prove that
            // the process is ours, nor safely infer the supervisor has ended.
            LocalSupervisorState::Unknown
        } else {
            LocalSupervisorState::Ended
        }
    } else {
        LocalSupervisorState::Unknown
    }
}

/// Authorization for PR1's best-effort ephemeral backstop; does not alter
/// existing resource or job finalization. Require terminal registry state AND
/// authoritative unit quiescence, never a label/name alone.
pub(crate) fn ephemeral_cleanup_job_ended(job: &JobRecord, deadline: Instant) -> bool {
    ephemeral_cleanup_job_ended_with(
        job, deadline,
        |j| local_launch_in_flight(j) || verified_live_pid(j.pid, j.pid_start_ticks).is_some(),
        query_local_systemd_state, query_remote_unit_authoritative,
    )
}

fn ephemeral_cleanup_job_ended_with(
    job: &JobRecord,
    deadline: Instant,
    live: impl FnOnce(&JobRecord) -> bool,
    local: impl FnOnce(&str, Option<Instant>) -> LocalUnitState,
    remote: impl FnOnce(&str, &str, Instant) -> RemoteUnitCheck,
) -> bool {
    if !matches!(job.status.as_str(), "succeeded" | "failed" | "stopped") || live(job) {
        return false;
    }
    match effective_exec_mode(job) {
        "local" => matches!(local(&job.unit_name, Some(deadline)),
            LocalUnitState::Failed { .. } | LocalUnitState::Inactive { .. } | LocalUnitState::NotFound),
        "remote_supervised" => job.remote_phase.as_deref() == Some("terminal")
            && matches!(remote(&job.host, &job.unit_name, deadline), RemoteUnitCheck::ConfirmedEnded { .. }),
        "remote_direct" => matches!(remote(&job.host, &job.unit_name, deadline), RemoteUnitCheck::ConfirmedEnded { .. }),
        _ => false,
    }
}

fn read_local_exit_code(ws: &Workspace, job: &JobRecord) -> Option<i64> {
    resolve_local_exit_path(ws, job)
        .and_then(|p| std::fs::read_to_string(p).ok())
        .and_then(|raw| raw.trim().parse::<i64>().ok())
}

/// A local runner may have been started via setsid while the systemd user manager was
/// unavailable. Recovery of the manager does not transfer that process into a unit:
/// LoadState=not-found is not evidence that the runner exited (#221).
fn reconcile_local_job_without_active_unit(
    ws: &Workspace,
    conn: &Connection,
    observed: &JobRecord,
    unit: Option<LocalUnitState>,
    deadline: Option<Instant>,
) -> Result<bool> {
    // The launcher may have recorded the supervisor PID while we were querying systemd.
    // Do not conclude anything while launch itself is in flight; once it ends, read the
    // latest PID identity before treating the potentially stale unit observation as final.
    if local_launch_in_flight(observed) {
        return Ok(false);
    }
    let job = get_job(conn, observed.id)?;
    if job.status != "running" {
        return Ok(false);
    }
    if verified_live_pid(job.pid, job.pid_start_ticks).is_some()
        || (unit.is_none() && job.pid_start_ticks.is_none_or(|ticks| ticks <= 0)
            && job.pid.is_some_and(|pid| is_process_alive(pid, 0)))
    {
        conn.execute(
            "UPDATE jobs SET last_checked_at = ?1 WHERE id = ?2 AND status = 'running'",
            params![now_iso(), job.id],
        )?;
        return Ok(false);
    }

    // Re-read the receipt after checking process liveness: the atomic rename may have
    // happened since the collector's first read, just before the supervisor exited.
    // A managed runner without this receipt must NEVER be inferred successful merely
    // because a PID or collected unit disappeared (or reports the default status 0).
    let code = read_local_exit_code(ws, &job).or_else(|| match unit {
        Some(LocalUnitState::Failed { code }) => Some(code.filter(|&c| c != 0).unwrap_or(1)),
        Some(LocalUnitState::Inactive { code }) if job.exit_file.is_empty() => {
            // Adopted systemd units have no managed-runner receipt.
            Some(code.unwrap_or(1))
        }
        Some(LocalUnitState::Inactive { code }) => Some(code.filter(|&c| c != 0).unwrap_or(1)),
        Some(LocalUnitState::NotFound) | None if job.pid.is_some() || job.launcher_pid.is_some() => {
            Some(1)
        }
        // Unknown unit with no recorded process is not authoritative completion.
        _ => None,
    });
    if let Some(code) = code {
        mark_job_finished_with_deadline(ws, conn, job.id, code, deadline)?;
        return Ok(true);
    }
    Ok(false)
}

/// Refresh a single durable job's live status, respecting an optional overall deadline for both
/// local systemd queries and remote SSH probes. Returns `Ok(true)` if the job transitioned to a
/// terminal state.
pub fn refresh_single_job(
    ws: &Workspace,
    conn: &Connection,
    job_id: i64,
    probe_remotes: bool,
    deadline: Option<Instant>,
) -> Result<bool> {
    if let Some(dl) = deadline {
        if Instant::now() >= dl {
            return Ok(false);
        }
    }
    let job = get_job(conn, job_id)?;
    if job.status == "staging" {
        // Staging jobs have NOT been dispatched yet: NEVER probe remote systemd or finalize
        // prematurely while `--sync` / layout probe is still running! Only recover if the
        // launching CLI process itself has died before finishing staging.
        if let Some(lpid) = job.launcher_pid {
            if !is_process_alive(lpid, job.launcher_pid_start_ticks.unwrap_or(0)) {
                let tx = ImmediateTx::begin(conn)?;
                let n = conn.execute(
                    "UPDATE jobs
                        SET status = 'failed',
                            exit_code = 1,
                            finished_at = COALESCE(finished_at, ?1),
                            last_checked_at = ?1
                      WHERE id = ?2 AND status = 'staging'",
                    params![now_iso(), job.id],
                )?;
                tx.commit()?;
                return Ok(n > 0);
            }
        }
        return Ok(false);
    }
    if job.status == "dispatching" {
        // Remote-direct SSH launch is actively in flight: NEVER probe remote systemd or finalize
        // before SSH acks! Only recover if the launching CLI process itself crashed mid-dispatch.
        let launcher_dead = job
            .launcher_pid
            .map(|lpid| !is_process_alive(lpid, job.launcher_pid_start_ticks.unwrap_or(0)))
            .unwrap_or(false);
        if !launcher_dead || !probe_remotes {
            return Ok(false);
        }
        let dl = deadline.unwrap_or_else(|| Instant::now() + Duration::from_secs(10));
        match query_remote_unit_authoritative(&job.host, &job.unit_name, dl) {
            RemoteUnitCheck::ConfirmedEnded { active_state } => {
                let remote_exit = job.exit_file.split_once(':').map(|(_, p)| p).unwrap_or("");
                let exit_dl = dl.min(Instant::now() + Duration::from_secs(5));
                let code = read_remote_exit_code(&job.host, remote_exit, job.id, &job.unit_name, exit_dl)
                    .map(|c| c as i64)
                    .unwrap_or(if active_state == "failed" { 1 } else { 137 });
                let status = if job.cancel_requested {
                    "stopped"
                } else if code == 0 {
                    "succeeded"
                } else {
                    "failed"
                };
                let tx = ImmediateTx::begin(conn)?;
                let now = now_iso();
                let n = conn.execute(
                    "UPDATE jobs
                        SET status = ?1,
                            exit_code = ?2,
                            finished_at = COALESCE(finished_at, ?3),
                            last_checked_at = ?3
                      WHERE id = ?4 AND status = 'dispatching'",
                    params![status, code, now, job.id],
                )?;
                tx.commit()?;
                return Ok(n > 0);
            }
            RemoteUnitCheck::StillActive { .. } => {
                let tx = ImmediateTx::begin(conn)?;
                conn.execute(
                    "UPDATE jobs SET status = 'running', last_checked_at = ?1 WHERE id = ?2 AND status = 'dispatching'",
                    params![now_iso(), job.id],
                )?;
                tx.commit()?;
                return Ok(false);
            }
            RemoteUnitCheck::Unknown { .. } => return Ok(false),
        }
    }
    if job.status != "running" {
        return Ok(false);
    }
    let now = now_iso();
    match effective_exec_mode(&job) {
        "local" | "colab" => {
            // 1. The atomic runner receipt is authoritative, even after --collect unloads the unit.
            if let Some(code) = read_local_exit_code(ws, &job) {
                mark_job_finished_with_deadline(ws, conn, job.id, code, deadline)?;
                return Ok(true);
            }
            // Guard launch BEFORE querying systemd: an early NotFound snapshot could
            // otherwise outlive the launcher's successful unit start with
            // no MainPID yet. The next refresh can query once launch has settled.
            if local_launch_in_flight(&job) {
                return Ok(false);
            }
            // 2. A live systemd unit is authoritative; absence of a unit is not sufficient
            // proof of completion because local launch can fall back to a detached process.
            if systemd_user_available() {
                match query_local_systemd_state(&job.unit_name, deadline) {
                    LocalUnitState::Active { pid } => {
                        let pid_ticks = pid.and_then(|p| read_proc_stat(p).map(|s| s.start_ticks));
                        let _ = conn.execute(
                            "UPDATE jobs SET pid = COALESCE(?1, pid), pid_start_ticks = COALESCE(?2, pid_start_ticks), last_checked_at = ?3 WHERE id = ?4",
                            params![pid, pid_ticks, now, job.id],
                        );
                    }
                    ended @ (LocalUnitState::Failed { .. }
                    | LocalUnitState::Inactive { .. }
                    | LocalUnitState::NotFound) => {
                        return reconcile_local_job_without_active_unit(
                            ws,
                            conn,
                            &job,
                            Some(ended),
                            deadline,
                        );
                    }
                    LocalUnitState::Unknown => {
                        // Query error -> do NOT infer completion!
                    }
                }
            } else {
                return reconcile_local_job_without_active_unit(ws, conn, &job, None, deadline);
            }
            Ok(false)
        }
        "remote_supervised" => {
            match job.remote_phase.as_deref() {
                Some("starting") => {
                    // Recover deterministically if the launching CLI process crashed before advancing
                    // `starting` -> `queued`. While launcher is alive, never reap prematurely.
                    if let Some(lpid) = job.launcher_pid {
                        if !is_process_alive(lpid, job.launcher_pid_start_ticks.unwrap_or(0)) {
                            match check_local_supervisor_state(&job, deadline) {
                                LocalSupervisorState::Alive => {
                                    let _ = conn.execute(
                                        "UPDATE jobs SET remote_phase = 'queued', last_checked_at = ?1 WHERE id = ?2 AND remote_phase = 'starting'",
                                        params![now, job.id],
                                    );
                                }
                                LocalSupervisorState::Ended => {
                                    let after = mark_job_finished(ws, conn, job.id, 1)?;
                                    return Ok(after.status != "running");
                                }
                                LocalSupervisorState::Unknown => {}
                            }
                        }
                    }
                    Ok(false)
                }
                Some("terminal") => {
                    // Remote end already confirmed & unfenced (atomic publication normally already
                    // set `status != 'running'`). Fallback cleanly if an older/interrupted row had
                    // `remote_phase='terminal'` with `status='running'` and no exit code.
                    let code = job
                        .exit_code
                        .or_else(|| read_local_exit_code(ws, &job).filter(|&c| c != 0))
                        .unwrap_or(if job.cancel_requested { 143 } else { 1 });
                    let _ = mark_job_finished(ws, conn, job.id, code);
                    Ok(true)
                }
                Some("queued") => {
                    // Remote dispatch has NOT occurred yet. Check local exit file first.
                    if let Some(code) = read_local_exit_code(ws, &job) {
                        let after = mark_job_finished(ws, conn, job.id, code)?;
                        return Ok(after.status != "running");
                    }
                    match check_local_supervisor_state(&job, deadline) {
                        LocalSupervisorState::Alive | LocalSupervisorState::Unknown => {
                            let _ = conn.execute(
                                "UPDATE jobs SET last_checked_at = ?1 WHERE id = ?2",
                                params![now, job.id],
                            );
                            Ok(false)
                        }
                        LocalSupervisorState::Ended => {
                            // Supervisor died while still queued; re-read inside tx to avoid racing dispatch.
                            let code = read_local_exit_code(ws, &job)
                                .unwrap_or(if job.cancel_requested { 143 } else { 137 });
                            let after = mark_job_finished(ws, conn, job.id, code)?;
                            Ok(after.status != "running")
                        }
                    }
                }
                _ => {
                    // Phase is `dispatching` | `running` | `stopping` | `reconciling`:
                    // Remote dispatch has occurred and ticket is durably fenced!
                    // NEVER reconcile while local supervisor is Alive or Unknown!
                    match check_local_supervisor_state(&job, deadline) {
                        LocalSupervisorState::Alive => {
                            let _ = conn.execute(
                                "UPDATE jobs SET last_checked_at = ?1 WHERE id = ?2",
                                params![now, job.id],
                            );
                            Ok(false)
                        }
                        LocalSupervisorState::Unknown => {
                            // Cannot verify local supervisor has ended -> keep fence held!
                            Ok(false)
                        }
                        LocalSupervisorState::Ended => {
                            // Authoritatively confirmed local supervisor ended: mark reconciling
                            // (never infer success from dead supervisor!), and probe remote only
                            // when `probe_remotes` is true.
                            mark_remote_reconciling(conn, job.id, job.ticket_seq);
                            if probe_remotes {
                                let dl = deadline
                                    .unwrap_or_else(|| Instant::now() + Duration::from_secs(12));
                                let refreshed = get_job(conn, job.id)?;
                                if refreshed.status != "running" {
                                    return Ok(false);
                                }
                                return Ok(reconcile_fenced_remote_job(ws, conn, &refreshed, dl)?
                                    == ReconcileOutcome::Finalized);
                            }
                            Ok(false)
                        }
                    }
                }
            }
        }
        _ => {
            // `remote_direct` (unlocked or legacy remote job)
            if !probe_remotes {
                return Ok(false);
            }
            let dl = deadline.unwrap_or_else(|| Instant::now() + Duration::from_secs(10));
            Ok(probe_remote_direct_job(ws, conn, &job, dl)? == RemoteDirectProbeOutcome::Finalized)
        }
    }
}

/// Sync live status for all currently running durable jobs (locally via systemd/.exit/PID;
/// optionally over SSH for remote hosts and fenced jobs needing reconciliation).
pub fn refresh_running_jobs(ws: &Workspace, conn: &Connection, probe_remotes: bool) -> Result<usize> {
    let active = list_jobs_raw(conn, false, None, None)?;
    let mut updated = 0usize;
    for job in active {
        if !matches!(job.status.as_str(), "running" | "staging" | "dispatching") {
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

/// The query behind [`list_jobs_raw`]: the newest 100 jobs, live ones (running, staging, dispatching) first, each
/// group newest first. It is two LIMITed arms joined with UNION ALL (#528, SQLite audit finding 4), so SQLite reads
/// at most 100 rows of each group by index or rowid instead of sorting the whole table; the rows and their order are
/// the same as `ORDER BY CASE WHEN status IN (live) THEN 0 ELSE 1 END, id DESC LIMIT 100`. Live jobs only
/// (`include_finished` false) is the first arm alone: the second could never match (#543, review #1495).
fn list_jobs_raw_sql(clauses: &[String], include_finished: bool) -> String {
    const LIVE: &str = "status IN ('running', 'staging', 'dispatching')";
    let arm = |group: &str, rank: u8| {
        let mut all = clauses.to_vec();
        all.push(group.to_string());
        format!(
            "SELECT * FROM (SELECT {JOB_SELECT_COLS}, {rank} AS live_rank FROM jobs WHERE {} ORDER BY id DESC LIMIT 100)",
            all.join(" AND ")
        )
    };
    if !include_finished {
        return format!("SELECT {JOB_SELECT_COLS} FROM ({}) ORDER BY id DESC", arm(LIVE, 0));
    }
    format!(
        "SELECT {JOB_SELECT_COLS} FROM ({} UNION ALL {}) ORDER BY live_rank, id DESC LIMIT 100",
        arm(LIVE, 0),
        // Exactly the rows the CASE above ranks 1, including any whose status were NULL.
        arm(&format!("(CASE WHEN {LIVE} THEN 0 ELSE 1 END) = 1"), 1),
    )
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
        clauses.push("status IN ('running', 'staging', 'dispatching')".to_string());
    }
    if let Some(p) = peer_filter {
        clauses.push(format!("peer_id = ?{}", vals.len() + 1));
        vals.push(rusqlite::types::Value::Text(p.to_string()));
    }
    if let Some(h) = host_filter {
        clauses.push(format!("host = ?{}", vals.len() + 1));
        vals.push(rusqlite::types::Value::Text(h.to_string()));
    }
    let sql = list_jobs_raw_sql(&clauses, include_finished);
    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt.query_map(rusqlite::params_from_iter(vals), map_job)?;
    let mut out = Vec::new();
    for r in rows {
        out.push(r?);
    }
    Ok(out)
}

pub fn list_jobs_for_item(conn: &Connection, item_id: i64, limit: i64) -> Result<Vec<JobRecord>> {
    let sql = format!(
        "SELECT {JOB_SELECT_COLS}
         FROM jobs WHERE item_id = ?1
         ORDER BY CASE WHEN status IN ('running', 'staging', 'dispatching') THEN 0 ELSE 1 END, id DESC
         LIMIT ?2"
    );
    let mut stmt = conn.prepare(&sql)?;
    let mut out = Vec::new();
    for r in stmt.query_map(params![item_id, limit], map_job)? {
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
    if let Some(local_path) = resolve_local_log_path(ws, &job) {
        if let Ok(content) = std::fs::read_to_string(&local_path) {
            let all: Vec<&str> = content.lines().collect();
            let start = all.len().saturating_sub(lines);
            return Ok(all[start..].join("\n"));
        }
    }
    if is_locally_supervised(&job) {
        // Fallback to journalctl --user
        let out = Command::new("journalctl")
            .args(["--user", "-u", &job.unit_name, "-n", &lines.to_string(), "--no-pager"])
            .output()?;
        Ok(String::from_utf8_lossy(&out.stdout).to_string())
    } else {
        let cmd = remote_log_shell_cmd(&job, lines);
        let out = Command::new("ssh")
            .args(["-n", "-o", "BatchMode=yes", "-o", "ConnectTimeout=8", &job.host, &cmd])
            .stdin(Stdio::null())
            .output()?;
        Ok(String::from_utf8_lossy(&out.stdout).to_string())
    }
}

/// The shell command that prints the last `lines` lines of a remote job's log: its file if the row names one on
/// that host, else the unit's journal.
fn remote_log_shell_cmd(job: &JobRecord, lines: usize) -> String {
    let remote_prefix = format!("{}:", job.host);
    let remote_path = if !job.host.is_empty() && job.log_path.starts_with(&remote_prefix) {
        &job.log_path[remote_prefix.len()..]
    } else if !job.log_path.is_empty() && !job.log_path.starts_with('/') && !job.log_path.starts_with("data/") {
        job.log_path
            .split_once(':')
            .map(|(_, p)| p)
            .unwrap_or("")
    } else {
        ""
    };
    if !remote_path.is_empty() {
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
    }
}

/// Item #123: raw job files hold unredacted commands and output: `job-*.sh`, `job-*.log`, `job-*.exit`,
/// `job-*.exit.tmp`, `job-*.exit.ephemeral` and its tmp receipts (any case), and anything in a `remote-units` folder. `/api/artifact` never serves them and
/// artifact summaries never read them; a job's log is opened through `/api/job-log`, which redacts it. Reports
/// that only have "job" in their name (`job-audit.md`, `job-summary.json`) don't match.
pub fn is_raw_job_file_rel(rel: &str) -> bool {
    let norm = rel.replace('\\', "/").to_ascii_lowercase();
    if norm.split('/').any(|c| c == "remote-units") {
        return true;
    }
    let name = norm.trim_end_matches('/').rsplit('/').next().unwrap_or("");
    name.starts_with("job-") && (
        [".sh", ".log", ".exit", ".exit.tmp", ".exit.ephemeral"].iter().any(|ext| name.ends_with(ext))
        || name.rsplit_once(".exit.ephemeral.tmp.").is_some_and(|(_, suffix)| !suffix.is_empty())
    )
}

/// `is_raw_job_file_rel` for a filesystem path: the path as given, where it leads after following links, and
/// anything inside `work/data/remote-units` even when that folder is itself reached through a link.
pub fn is_raw_job_file_path(ws: &Workspace, path: &Path) -> bool {
    let canon = path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
    is_raw_job_file_rel(&path.to_string_lossy())
        || is_raw_job_file_rel(&canon.to_string_lossy())
        || ws.data_dir.join("remote-units").canonicalize().is_ok_and(|units| canon.starts_with(units))
}

/// Lines `/api/job-log` reads above the ones asked for, so that a secret starting above the cut (a PEM block's
/// BEGIN line) is redacted whole before the cut is made.
pub const API_JOB_LOG_OVERLAP_LINES: usize = 128;
/// The most bytes `/api/job-log` reads from a local log, or keeps from journalctl or ssh output.
pub const API_JOB_LOG_MAX_READ_BYTES: usize = 2 * 1024 * 1024;
/// How long `/api/job-log` waits for journalctl or ssh.
const API_JOB_LOG_CMD_TIMEOUT: Duration = Duration::from_secs(20);

/// For `/api/job-log` only: the last `requested_lines + API_JOB_LOG_OVERLAP_LINES` lines of a job's log, NOT yet
/// redacted. The caller redacts all of it, then keeps the last `requested_lines`. The CLI's `read_job_logs` is
/// unchanged.
pub fn read_job_logs_for_api(ws: &Workspace, job: &JobRecord, requested_lines: usize) -> Result<String> {
    let fetch_lines = requested_lines.saturating_add(API_JOB_LOG_OVERLAP_LINES);
    if let Some(local_path) = resolve_local_log_path(ws, job) {
        if let Ok(mut f) = std::fs::File::open(&local_path) {
            let start = f.metadata()?.len().saturating_sub(API_JOB_LOG_MAX_READ_BYTES as u64);
            f.seek(SeekFrom::Start(start))?;
            let mut buf = Vec::new();
            f.take(API_JOB_LOG_MAX_READ_BYTES as u64).read_to_end(&mut buf)?;
            return Ok(last_lines_of_tail(&buf, start > 0, fetch_lines));
        }
    }
    let deadline = Some(Instant::now() + API_JOB_LOG_CMD_TIMEOUT);
    let out = if is_locally_supervised(job) {
        let n = fetch_lines.to_string();
        run_local_cmd_bounded("journalctl", &["--user", "-u", &job.unit_name, "-n", &n, "--no-pager"], deadline)
    } else {
        let cmd = remote_log_shell_cmd(job, fetch_lines);
        run_local_cmd_bounded("ssh", &["-n", "-o", "BatchMode=yes", "-o", "ConnectTimeout=8", &job.host, &cmd], deadline)
    }
    .ok_or_else(|| anyhow::anyhow!("reading the log timed out or could not start"))?;
    let skip = out.stdout.len().saturating_sub(API_JOB_LOG_MAX_READ_BYTES);
    Ok(last_lines_of_tail(&out.stdout[skip..], skip > 0, fetch_lines))
}

/// The last `lines` lines of `buf`. If `cut` (the read started inside the log), the first, partial line is left out.
fn last_lines_of_tail(buf: &[u8], cut: bool, lines: usize) -> String {
    let buf = if cut {
        buf.iter().position(|&b| b == b'\n').map_or(&buf[..0], |i| &buf[i + 1..])
    } else {
        buf
    };
    let text = String::from_utf8_lossy(buf);
    let all: Vec<&str> = text.lines().collect();
    all[all.len().saturating_sub(lines)..].join("\n")
}

pub(crate) fn run_local_cmd_bounded(
    program: &str,
    args: &[&str],
    deadline: Option<Instant>,
) -> Option<std::process::Output> {
    if let Some(dl) = deadline {
        if Instant::now() >= dl {
            return None;
        }
    }
    let mut cmd = Command::new(program);
    cmd.args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    unsafe {
        cmd.pre_exec(|| {
            libc::setpgid(0, 0);
            Ok(())
        });
    }
    let child = cmd.spawn().ok()?;
    let pgid = child.id() as i32;
    let Some(dl) = deadline else {
        return child.wait_with_output().ok();
    };
    wait_child_with_output_bounded(
        child,
        pgid,
        dl,
        Duration::from_millis(50),
        Duration::from_millis(25),
    )
}

fn stop_local_supervisor_unit(job: &JobRecord, deadline: Instant) -> Result<()> {
    let manager_available = systemd_user_available();
    if manager_available {
        let Some(out) = run_local_cmd_bounded(
            "systemctl",
            &["--user", "stop", &job.unit_name],
            Some(deadline),
        ) else {
            bail!(
                "systemctl --user stop {} timed out or failed to spawn",
                job.unit_name
            );
        };
        // Only fall through to direct process signaling if systemd has
        // authoritatively confirmed absence of an active unit. Never signal a
        // process on a query error or while systemd still owns an active unit.
        let verify_dl = deadline.max(Instant::now() + Duration::from_secs(2));
        match query_local_systemd_state(&job.unit_name, Some(verify_dl)) {
            LocalUnitState::NotFound
            | LocalUnitState::Inactive { .. }
            | LocalUnitState::Failed { .. } => {}
            _ => bail!(
                "systemctl --user stop {} did not confirm an ended unit: {}",
                job.unit_name,
                String::from_utf8_lossy(&out.stderr).trim()
            ),
        }
    }

    // A setsid fallback may still be alive even though systemd recovered and
    // reports NotFound. Signal only the exact persisted process identity;
    // legacy/missing start ticks must never authorize a signal.
    if let Some((pid, ticks)) = verified_live_pid(job.pid, job.pid_start_ticks) {
        if Instant::now() >= deadline {
            bail!("local supervisor stop deadline elapsed for {}", job.unit_name);
        }
        // The generated runner traps TERM, forwards it to its supervised child,
        // and waits for cleanup. resource exec / _remote-exec / colab _supervise
        // own their child process groups and teardown; broadcasting TERM to the
        // whole fallback group races that teardown (or the CPU lease release).
        // Raw local commands have no such supervisor, so terminate their
        // setsid group. Do not send two signals to the same group leader.
        let owns_cleanup = effective_exec_mode(job) != "local"
            || serde_json::from_str::<Vec<String>>(&job.locks_json)
                .map_or(true, |locks| !locks.is_empty());
        if is_process_alive(pid, ticks) {
            // SAFETY: getpgid only observes the verified process's group.
            // If it is not the group leader, avoid signaling any other group.
            let is_group_leader = unsafe { libc::getpgid(pid as i32) } == pid as i32;
            if !owns_cleanup && is_group_leader {
                if is_process_alive(pid, ticks) {
                    signal_process_group(pid as i32, libc::SIGTERM);
                }
            } else if is_process_alive(pid, ticks) {
                signal_pid(pid as i32, libc::SIGTERM);
            }
        }
        while Instant::now() < deadline && is_process_alive(pid, ticks) {
            thread::sleep(Duration::from_millis(100));
        }
        if is_process_alive(pid, ticks) {
            bail!(
                "local supervisor PID {pid} for {} did not exit before deadline",
                job.unit_name
            );
        }
    } else if !manager_available
        && job.pid_start_ticks.is_none_or(|ticks| ticks <= 0)
        && job.pid.is_some_and(|pid| is_process_alive(pid, 0))
    {
        bail!("cannot safely stop unverified local supervisor PID for {}", job.unit_name);
    }

    // For managed units, re-confirm quiescence after any direct signal; for
    // fallback-only jobs the observed supervisor lifetime is the stop proof.
    if manager_available {
        let verify_dl = deadline.max(Instant::now() + Duration::from_secs(2));
        if check_local_supervisor_state(job, Some(verify_dl)) != LocalSupervisorState::Ended {
            bail!("local supervisor {} did not reach confirmed Ended state", job.unit_name);
        }
    }
    Ok(())
}

enum StopPlan {
    StopStaging { job: JobRecord },
    StopDispatchingDirect { job: JobRecord },
    StopQueuedRemote { job: JobRecord },
    StopDispatchedRemote { job: JobRecord },
    StopLocal { job: JobRecord, newly_held: usize },
    StopDirectRemote { job: JobRecord },
}

/// Called in the same immediate transaction that records cancel_requested.
/// Docker servers may outlive the local unit, including on Spark/remote-GPU hosts.
/// Preserve only this job's already allocated fail-closed hardware leases
/// (config-driven via `resource::workspace_resource_requires_fail_closed_teardown`, falling back
/// to the legacy name rule `sparks`, `export-mem`, `gpu*`, `*-gpu`); do not infer cleanup from a
/// systemd exit or a container name. CPU-only tickets keep their normal path.
#[cfg(test)]
pub(crate) fn retain_local_hardware_on_stop(conn: &Connection, job_id: i64) -> Result<usize> {
    retain_local_hardware_on_stop_for_ws(None, conn, job_id)
}

pub(crate) fn exec_lock_tokens_preserving_legacy_aliases(
    ws: &Workspace,
    parsed: &crate::config::ParsedResourceRequest,
) -> Vec<String> {
    if parsed.legacy_bare_aliases.is_empty() {
        return parsed.canonical_tokens.clone();
    }
    let mut out = crate::resource::locks_held_export_tokens(
        ws,
        &parsed.concrete,
        &parsed.legacy_bare_aliases,
    );
    for tok in &parsed.canonical_tokens {
        if crate::config::parse_pool_count_token(tok).is_some() && !out.contains(tok) {
            out.push(tok.clone());
        }
    }
    out
}

pub(crate) fn retain_local_hardware_on_stop_for_ws(
    ws: Option<&Workspace>,
    conn: &Connection,
    job_id: i64,
) -> Result<usize> {
    let db_fail_closed = resource::load_db_fail_closed_policy(conn);
    let requires_fail_closed = |res: &str| match ws {
        Some(w) => {
            resource::resource_requires_fail_closed_teardown_with_policy(w, &db_fail_closed, res)
        }
        None => {
            resource::resource_requires_fail_closed_teardown(res) || db_fail_closed.matches(res)
        }
    };

    let held_seqs_to_fence: Vec<i64> = {
        let mut stmt = conn.prepare(
            "SELECT DISTINCT t.seq, a.resource
               FROM resource_tickets t
               JOIN resource_allocations a ON a.ticket_seq = t.seq
              WHERE t.job_id = ?1 AND t.state = 'held' AND t.fenced_job_id IS NULL
              ORDER BY t.seq ASC",
        )?;
        let rows = stmt.query_map(params![job_id], |r| {
            Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))
        })?;
        let mut seqs = Vec::new();
        for row in rows {
            let (seq, res) = row?;
            if requires_fail_closed(&res) && !seqs.contains(&seq) {
                seqs.push(seq);
            }
        }
        seqs
    };
    let mut held = 0usize;
    for seq in held_seqs_to_fence {
        held += conn.execute(
            "UPDATE resource_tickets
                SET fenced_job_id = ?1, release_by_epoch = NULL
              WHERE seq = ?2 AND job_id = ?1 AND state = 'held' AND fenced_job_id IS NULL",
            params![job_id, seq],
        )?;
    }

    let queued_seqs_to_release: Vec<i64> = {
        let mut stmt = conn.prepare(
            "SELECT seq, resources_json
               FROM resource_tickets
              WHERE job_id = ?1 AND state = 'queued'
              ORDER BY seq ASC",
        )?;
        let rows = stmt.query_map(params![job_id], |r| {
            Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))
        })?;
        let mut seqs = Vec::new();
        for row in rows {
            let (seq, rj) = row?;
            let locks: Vec<String> = serde_json::from_str(&rj).unwrap_or_default();
            if locks.iter().any(|r| requires_fail_closed(r)) {
                seqs.push(seq);
            }
        }
        seqs
    };
    let now = now_iso();
    for seq in queued_seqs_to_release {
        conn.execute(
            "UPDATE resource_tickets
                SET state = 'released', released_at = ?2, release_by_epoch = NULL
              WHERE seq = ?1 AND state = 'queued'",
            params![seq, now],
        )?;
    }
    if held > 0 {
        log_event(
            conn, "resource.cleanup_pending", "system",
            &format!("Job #{job_id}: retained {held} hardware ticket(s) until job-owned server cleanup is verified"),
            None,
        )?;
    }
    Ok(held)
}

/// A read-only snapshot for the alert and the idempotent stop warning. Being
/// listed here is not a cleanup proof or permission to release a fence.
fn local_hardware_cleanup_message(conn: &Connection, job_id: i64) -> Result<Option<String>> {
    let mut stmt = conn.prepare(
        "SELECT seq FROM resource_tickets WHERE fenced_job_id = ?1 AND state = 'held' ORDER BY seq",
    )?;
    let tickets = stmt
        .query_map([job_id], |r| r.get::<_, i64>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if tickets.is_empty() {
        return Ok(None);
    }
    let ticket_ids = tickets
        .iter()
        .map(|seq| format!("#{seq}"))
        .collect::<Vec<_>>()
        .join(", ");
    let commands = tickets
        .iter()
        .map(|seq| format!("  peerswarm resource release {seq} --force"))
        .collect::<Vec<_>>()
        .join("\n");
    Ok(Some(format!(
        "Hardware ticket(s) {ticket_ids} are still held and fenced to local job #{job_id} as of this check. No automatic local-job fence reconciler will release these tickets. Before any release, an authorized operator must manually verify the job and local supervisor have ended and no job-owned containers or GPU processes remain on any host. Re-check that each ticket is still held, owned by and fenced to this job. Only after verification and explicit release authorization may the operator manually run the applicable command(s):\n{commands}"
    )))
}

fn local_hardware_cleanup_alert(conn: &Connection, job_id: i64, newly_held: usize) -> String {
    // An alert-only read must not change the stop result if the read fails
    // or another operator has already released the listed tickets.
    match local_hardware_cleanup_message(conn, job_id) {
        Ok(Some(message)) => message,
        Ok(None) => format!(
            "Local stop fenced {newly_held} hardware ticket(s) for job #{job_id}, but none are held in the current fence snapshot. No automatic local-job fence reconciler releases these tickets. Verify current resource status and job-owned cleanup on every host manually; this alert is not release authorization."
        ),
        Err(err) => format!(
            "Local stop fenced {newly_held} hardware ticket(s) for job #{job_id}, but the current ticket sequences could not be read: {err}. No automatic local-job fence reconciler releases these tickets. An authorized operator must check resource status and verify job-owned cleanup on every host manually; do not release any ticket based on this alert alone."
        ),
    }
}

fn warn_local_hardware_cleanup(conn: &Connection, job: &JobRecord) -> Result<()> {
    if effective_exec_mode(job) == "local" {
        if let Some(message) = local_hardware_cleanup_message(conn, job.id)? {
            eprintln!("{message}");
        }
    }
    Ok(())
}

/// Gracefully stop a durable job via `systemctl --user stop` (honoring 90s teardown grace; never `kill -9`).
/// Idempotent: preserves historical terminal statuses (`succeeded`, `failed`, `stopped`).
/// For fenced remote jobs, verifies BOTH local supervisor termination (dispatch quiescence) AND
/// authoritative remote termination before allowing lease release; propagates an error and keeps
/// the lease fenced if either cannot be confirmed.
pub fn stop_job(ws: &Workspace, conn: &Connection, target: &str) -> Result<JobRecord> {
    let plan = {
        let tx = ImmediateTx::begin(conn)?;
        let job = resolve_job(conn, target)?;
        if !matches!(job.status.as_str(), "running" | "staging" | "dispatching") {
            tx.commit()?;
            if effective_exec_mode(&job) == "colab" {
                let verified = crate::colab::stop_and_verify_job_session(ws, conn, job.id)?;
                if !verified {
                    bail!(
                        "Colab job #{} '{}' is locally ended ({}) but remote Colab teardown could NOT be verified; concurrency slot remains held until resolved via `peerswarm colab reap`",
                        job.id,
                        job.name,
                        job.status
                    );
                }
            }
            warn_local_hardware_cleanup(conn, &job)?;
            return Ok(job);
        }
        let now = now_iso();
        let p = if job.status == "staging" {
            // Atomically cancel BEFORE remote dispatch -> atomic CAS in `run_job` aborts launch!
            conn.execute(
                "UPDATE jobs
                    SET cancel_requested = 1,
                        terminate_requested = 1,
                        status = 'stopped',
                        finished_at = COALESCE(finished_at, ?1),
                        last_checked_at = ?1
                  WHERE id = ?2 AND status = 'staging'",
                params![now, job.id],
            )?;
            StopPlan::StopStaging { job }
        } else if job.status == "dispatching" {
            // SSH launch is actively in-flight: record `cancel_requested = 1` without prematurely
            // marking `'stopped'` so `complete_remote_direct_dispatch` stops the remote unit on ack
            // (or we stop it after the launcher settles/exits).
            conn.execute(
                "UPDATE jobs
                    SET cancel_requested = 1,
                        terminate_requested = 1,
                        last_checked_at = ?1
                  WHERE id = ?2 AND status = 'dispatching'",
                params![now, job.id],
            )?;
            StopPlan::StopDispatchingDirect { job }
        } else {
            match effective_exec_mode(&job) {
                "remote_supervised" => {
                    if matches!(
                        job.remote_phase.as_deref(),
                        Some("starting") | Some("queued")
                    ) {
                        // Atomically cancel BEFORE remote dispatch -> guaranteed zero-SSH!
                        conn.execute(
                            "UPDATE jobs
                                SET cancel_requested = 1,
                                    terminate_requested = 1,
                                    remote_phase = 'terminal',
                                    status = 'stopped',
                                    finished_at = COALESCE(finished_at, ?1),
                                    last_checked_at = ?1
                              WHERE id = ?2",
                            params![now, job.id],
                        )?;
                        StopPlan::StopQueuedRemote { job }
                    } else {
                        // Remote dispatch already happened -> keep status='running' until BOTH local
                        // supervisor quiescence AND remote stop are authoritatively confirmed!
                        conn.execute(
                            "UPDATE jobs
                                SET cancel_requested = 1,
                                    terminate_requested = 1,
                                    remote_phase = 'stopping',
                                    last_checked_at = ?1
                              WHERE id = ?2",
                            params![now, job.id],
                        )?;
                        StopPlan::StopDispatchedRemote { job }
                    }
                }
                "local" | "colab" => {
                    conn.execute(
                        "UPDATE jobs SET cancel_requested = 1, terminate_requested = 1, last_checked_at = ?1 WHERE id = ?2",
                        params![now, job.id],
                    )?;
                    let newly_held = if effective_exec_mode(&job) == "local" {
                        retain_local_hardware_on_stop_for_ws(Some(ws), conn, job.id)?
                    } else {
                        0
                    };
                    StopPlan::StopLocal { job, newly_held }
                }
                _ => {
                    conn.execute(
                        "UPDATE jobs SET cancel_requested = 1, terminate_requested = 1, last_checked_at = ?1 WHERE id = ?2",
                        params![now, job.id],
                    )?;
                    StopPlan::StopDirectRemote { job }
                }
            }
        };
        tx.commit()?;
        p
    };

    let remote_stop_grace = Duration::from_secs(configured_remote_stop_grace_secs());
    // Local managed unit may execute a bounded <=25s StopPost hook after
    // the existing 90s stop grace. Do not mistake hook-in-progress for exit.
    let local_stop_deadline = Instant::now() + Duration::from_secs(120);
    match plan {
        StopPlan::StopStaging { job } => {
            log_event(
                conn,
                "job.stop",
                "operator",
                &format!(
                    "Stopped staging remote job #{} '{}' ({}) before dispatch",
                    job.id, job.name, job.unit_name
                ),
                None,
            )?;
            get_job(conn, job.id)
        }
        StopPlan::StopDispatchingDirect { job } => {
            // Wait briefly for in-flight SSH launcher to finish/ack (so `complete_remote_direct_dispatch`
            // sees `cancel_requested = 1` and stops the remote unit cleanly) or exit.
            let settle_dl = Instant::now() + Duration::from_secs(15);
            loop {
                let cur = get_job(conn, job.id)?;
                if cur.status != "dispatching" {
                    if cur.status != "running" {
                        return Ok(cur);
                    }
                    break;
                }
                let launcher_dead = cur
                    .launcher_pid
                    .map(|p| !is_process_alive(p, cur.launcher_pid_start_ticks.unwrap_or(0)))
                    .unwrap_or(true);
                if launcher_dead || Instant::now() >= settle_dl {
                    break;
                }
                thread::sleep(Duration::from_millis(100));
            }
            let cur = get_job(conn, job.id)?;
            if cur.status != "dispatching" && cur.status != "running" {
                return Ok(cur);
            }
            let stop_deadline = Instant::now() + remote_stop_grace;
            match stop_and_verify_remote_unit(&cur.host, &cur.unit_name, remote_stop_grace) {
                RemoteUnitCheck::ConfirmedEnded { .. } => {
                    let ctr_deadline = stop_deadline
                        .max(Instant::now() + Duration::from_secs(5).min(remote_stop_grace));
                    match crate::docker_teardown::stop_and_verify_remote_job_containers(
                        ws,
                        &cur.host,
                        cur.id,
                        &cur.unit_name,
                        ctr_deadline,
                    ) {
                        crate::docker_teardown::DockerTeardownCheck::ConfirmedClear { .. } => {}
                        other => {
                            bail!(
                                "stopped dispatching remote unit {} on {} for job #{}, but remote Docker container teardown could not be confirmed ({other:?})",
                                cur.unit_name,
                                cur.host,
                                cur.id
                            );
                        }
                    }
                    let tx = ImmediateTx::begin(conn)?;
                    let now = now_iso();
                    conn.execute(
                        "UPDATE jobs
                            SET status = CASE WHEN status IN ('running', 'dispatching') THEN 'stopped' ELSE status END,
                                finished_at = COALESCE(finished_at, ?1),
                                last_checked_at = ?1
                          WHERE id = ?2",
                        params![now, cur.id],
                    )?;
                    tx.commit()?;
                    log_event(
                        conn,
                        "job.stop",
                        "operator",
                        &format!(
                            "Stopped dispatching remote job #{} '{}' ({})",
                            cur.id, cur.name, cur.unit_name
                        ),
                        None,
                    )?;
                    get_job(conn, cur.id)
                }
                other => {
                    bail!(
                        "failed to confirm termination of dispatching remote unit {} on {} for job #{} ({other:?})",
                        cur.unit_name,
                        cur.host,
                        cur.id
                    );
                }
            }
        }
        StopPlan::StopQueuedRemote { job } => {
            // Stop local supervisor (releases queued resource ticket cleanly; zero SSH calls).
            let _ = stop_local_supervisor_unit(&job, local_stop_deadline);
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
            // 1. Stop and confirm local supervisor has authoritatively Ended BEFORE any remote
            //    reconciliation (establishes dispatch quiescence; never discard stop errors!).
            if let Err(err) = stop_local_supervisor_unit(&job, local_stop_deadline) {
                mark_remote_reconciling(conn, job.id, job.ticket_seq);
                bail!(
                    "failed to confirm local supervisor stop for remote job #{} ({}): {err}; coordinator resource lease remains fenced for reconciliation",
                    job.id,
                    job.unit_name
                );
            }

            // 2. Check whether supervisor already confirmed remote termination & unfenced the ticket.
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

            // 3. Supervisor ended without confirming remote termination (or died earlier via SIGKILL):
            //    explicitly fence remote claim & stop on remote host before allowing ticket release.
            let outcome = reconcile_fenced_remote_job(
                ws,
                conn,
                &cur,
                Instant::now() + remote_stop_grace,
            )?;
            if outcome != ReconcileOutcome::Finalized {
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
        StopPlan::StopLocal { job, newly_held } => {
            let stop_result = stop_local_supervisor_unit(&job, local_stop_deadline);
            if newly_held > 0 {
                let subject = format!("Job #{}: hardware lease retained pending cleanup", job.id);
                let body = local_hardware_cleanup_alert(conn, job.id, newly_held);
                if let Err(err) = mail::send_mail(ws, conn, mail::SendMailInput {
                    from_peer: crate::mail::SYSTEM_SENDER,
                    to_target: job.peer_id.as_deref().unwrap_or(&ws.config.project.master),
                    kind: "alert", priority: "high", subject: &subject, body: &body,
                    item_id: job.item_id, tier_hint: None, thread_id: None,
                    artifact_path: None, allow_nudge: true,
                }) {
                    let summary = format!("Job #{} cleanup-pending alert delivery failed: {err}", job.id);
                    eprintln!("{summary}");
                    if let Err(log_err) = log_event(conn, "resource.cleanup_alert_failed", "system", &summary, None) {
                        eprintln!("Failed recording cleanup alert error: {log_err}");
                    }
                }
            }
            stop_result?;
            if effective_exec_mode(&job) == "local" {
                let ctr_deadline = local_stop_deadline.max(Instant::now() + Duration::from_secs(15));
                match crate::docker_teardown::stop_and_verify_local_job_containers(
                    ws,
                    job.id,
                    &job.unit_name,
                    ctr_deadline,
                ) {
                    crate::docker_teardown::DockerTeardownCheck::ConfirmedClear { .. } => {}
                    crate::docker_teardown::DockerTeardownCheck::StillRunning { reason } => {
                        bail!(
                            "stopped local supervisor for job #{} '{}' ({}), but job-owned Docker container(s) are still running: {reason}",
                            job.id,
                            job.name,
                            job.unit_name
                        );
                    }
                    crate::docker_teardown::DockerTeardownCheck::Unknown { reason } => {
                        let db_fail_closed = resource::load_db_fail_closed_policy(conn);
                        let has_hw_locks = serde_json::from_str::<Vec<String>>(&job.locks_json)
                            .map(|locks| {
                                locks.iter().any(|r| {
                                    resource::resource_requires_fail_closed_teardown_with_policy(
                                        ws,
                                        &db_fail_closed,
                                        r,
                                    )
                                })
                            })
                            .unwrap_or(false);
                        if has_hw_locks {
                            bail!(
                                "stopped local supervisor for job #{} '{}' ({}), but local Docker container teardown could not be confirmed: {reason}",
                                job.id,
                                job.name,
                                job.unit_name
                            );
                        }
                        eprintln!(
                            "peerswarm job stop: warning: local Docker container check for CPU-only/lockless job #{} could not be confirmed ({reason})",
                            job.id
                        );
                    }
                }
            }
            let now = now_iso();
            conn.execute(
                "UPDATE jobs
                    SET status = CASE WHEN status = 'running' THEN 'stopped' ELSE status END,
                        finished_at = COALESCE(finished_at, ?1),
                        last_checked_at = ?1
                  WHERE id = ?2",
                params![now, job.id],
            )?;
            if effective_exec_mode(&job) == "colab" {
                let verified = crate::colab::stop_and_verify_job_session(ws, conn, job.id)?;
                if !verified {
                    log_event(
                        conn,
                        "job.stop_unverified",
                        "operator",
                        &format!(
                            "Stopped local supervisor for Colab job #{} '{}' ({}) but remote teardown is NOT verified",
                            job.id, job.name, job.unit_name
                        ),
                        None,
                    )?;
                    bail!(
                        "stopped local supervisor for Colab job #{} '{}' ({}), but remote Colab session teardown could NOT be verified absent; concurrency slot remains held until resolved via `peerswarm colab reap`",
                        job.id,
                        job.name,
                        job.unit_name
                    );
                }
            }
            log_event(
                conn,
                "job.stop",
                "operator",
                &format!("Stopped durable job #{} '{}' ({})", job.id, job.name, job.unit_name),
                None,
            )?;
            warn_local_hardware_cleanup(conn, &job)?;
            get_job(conn, job.id)
        }
        StopPlan::StopDirectRemote { job } => {
            let stop_deadline = Instant::now() + remote_stop_grace;
            match stop_and_verify_remote_unit(&job.host, &job.unit_name, remote_stop_grace) {
                RemoteUnitCheck::ConfirmedEnded { .. } => {
                    let ctr_deadline = stop_deadline
                        .max(Instant::now() + Duration::from_secs(5).min(remote_stop_grace));
                    match crate::docker_teardown::stop_and_verify_remote_job_containers(
                        ws,
                        &job.host,
                        job.id,
                        &job.unit_name,
                        ctr_deadline,
                    ) {
                        crate::docker_teardown::DockerTeardownCheck::ConfirmedClear { .. } => {}
                        other => {
                            bail!(
                                "stopped remote unit {} on {} for job #{}, but remote Docker container teardown could not be confirmed ({other:?})",
                                job.unit_name,
                                job.host,
                                job.id
                            );
                        }
                    }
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
    let mut busy_attempt: u32 = 0;
    loop {
        let _ = refresh_single_job(ws, conn, job.id, true, deadline);
        let cur = match get_job(conn, job.id) {
            Ok(c) => {
                busy_attempt = 0;
                c
            }
            Err(err) if crate::db::is_sqlite_busy_or_locked(&err) => {
                crate::db::sleep_poll_loop_sqlite_busy(deadline, &mut busy_attempt, err, || {
                    format!(
                        "timed out waiting for job #{} while database remained locked",
                        job.id
                    )
                })?;
                continue;
            }
            Err(err) => return Err(err),
        };
        if !matches!(cur.status.as_str(), "running" | "staging" | "dispatching") {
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
    let out = run_local_cmd_bounded(
        "systemctl",
        &["--user", "show", "-p", "MainPID", "--value", "--", unit_name],
        Some(Instant::now() + Duration::from_secs(5)),
    )?;
    if !out.status.success() {
        return None;
    }
    let pid = String::from_utf8_lossy(&out.stdout).trim().parse::<i64>().ok()?;
    (pid > 0).then_some(pid)
}

fn parse_systemd_exec_exit_code(props: &HashMap<String, String>) -> Option<i64> {
    let raw_status = props
        .get("ExecMainStatus")
        .and_then(|s| s.parse::<i64>().ok());
    let exec_code = props.get("ExecMainCode").map(String::as_str);
    if matches!(exec_code, Some("2" | "killed" | "3" | "dumped")) {
        if let Some(sig) = raw_status.filter(|&s| (1..=64).contains(&s)) {
            return Some(128 + sig);
        }
    }
    if props.get("Result").map(String::as_str) == Some("oom-kill")
        && raw_status.is_none_or(|c| c == 0)
    {
        return Some(EXIT_SIGKILL);
    }
    raw_status
}

fn query_local_systemd_state(unit_name: &str, deadline: Option<Instant>) -> LocalUnitState {
    let effective_dl = deadline.unwrap_or_else(|| Instant::now() + Duration::from_secs(5));
    let Some(out) = run_local_cmd_bounded(
        "systemctl",
        &[
            "--user",
            "show",
            "-p",
            "LoadState",
            "-p",
            "ActiveState",
            "-p",
            "MainPID",
            "-p",
            "ExecMainCode",
            "-p",
            "ExecMainStatus",
            "-p",
            "Result",
            "--",
            unit_name,
        ],
        Some(effective_dl),
    ) else {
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
    let code = parse_systemd_exec_exit_code(&props);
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
    let status: String = r.get(12)?;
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
        effective_state: status.clone(),
        status,
        exit_code: r.get(13)?,
        pid: r.get(14)?,
        pid_start_ticks: r.get(15)?,
        notify_master: r.get::<_, i64>(16)? != 0,
        started_at: r.get(17)?,
        finished_at: r.get(18)?,
        last_checked_at: r.get(19)?,
        exec_mode: r.get::<_, Option<String>>(20)?.unwrap_or_default(),
        ticket_seq: r.get(21)?,
        remote_phase: r.get(22)?,
        cancel_requested: r.get::<_, Option<i64>>(23)?.unwrap_or(0) != 0,
        terminate_requested: r.get::<_, Option<i64>>(24)?.unwrap_or(0) != 0,
        launcher_pid: r.get(25)?,
        launcher_pid_start_ticks: r.get(26)?,
        remote_units_dir: r.get(27)?,
        retried_from_job_id: r.get(28)?,
        superseded_by_job_id: None,
        latest_job_id: None,
        latest_job_status: None,
        retry_link_source: None,
    })
}

pub fn resolve_local_log_path(ws: &Workspace, job: &JobRecord) -> Option<PathBuf> {
    if job.log_path.is_empty() {
        return None;
    }
    if !is_locally_supervised(job) && !job.host.is_empty() {
        let remote_prefix = format!("{}:", job.host);
        if job.log_path.starts_with(&remote_prefix) {
            return None;
        }
    }
    let p = if Path::new(&job.log_path).is_absolute() {
        PathBuf::from(&job.log_path)
    } else {
        ws.work_dir.join(&job.log_path)
    };
    p.is_file().then_some(p)
}

#[derive(Debug, Clone)]
struct LocalSubmoduleSpec {
    rel_path: String,
    sha: String,
    gitmodules_name: Option<String>,
    gitmodules_url: Option<String>,
}

#[derive(Debug, Clone)]
struct LocalGitSnapshot {
    top_dir: PathBuf,
    super_sha: String,
    submodules: Vec<LocalSubmoduleSpec>,
}

#[derive(Debug, Clone)]
struct RemoteSyncProbe {
    resolved_repo: String,
    resolved_state_dir: String,
    resolved_worktree: String,
    remote_units_dir: String,
    have_super: bool,
    super_bases: Vec<String>,
    have_subs: Vec<bool>,
    sub_bases: Vec<Vec<String>>,
}

#[derive(Debug, Clone)]
struct RemoteSyncResult {
    worktree_path: String,
    remote_repo_root: String,
    remote_state_dir: String,
    remote_units_dir: String,
}

struct TempFileGuard(PathBuf);

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn is_valid_git_sha(s: &str) -> bool {
    s.len() == 40 && s.chars().all(|c| c.is_ascii_hexdigit())
}

fn run_git_capture_bounded(dir: &Path, args: &[&str], deadline: Instant) -> Result<String> {
    let out = run_git_bounded(dir, args, deadline)?;
    if !out.status.success() {
        bail!(
            "git {:?} failed in {}: {}",
            args,
            dir.display(),
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    Ok(String::from_utf8_lossy(&out.stdout).to_string())
}

/// Bounded SSH helper that streams `stdin_file` over `ssh -T` while enforcing an overall
/// wall-clock `deadline` via process-group SIGTERM -> SIGKILL.
fn run_ssh_stdin_bounded(
    host: &str,
    remote_cmd: &str,
    stdin_file: std::fs::File,
    deadline: Instant,
) -> Option<std::process::Output> {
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
        "-T",
        "-o",
        "BatchMode=yes",
        "-o",
        &connect_timeout,
        host,
        remote_cmd,
    ])
    .stdin(Stdio::from(stdin_file))
    .stdout(Stdio::piped())
    .stderr(Stdio::piped());
    unsafe {
        cmd.pre_exec(|| {
            libc::setpgid(0, 0);
            Ok(())
        });
    }
    let child = cmd.spawn().ok()?;
    let pgid = child.id() as i32;
    wait_child_with_output_bounded(
        child,
        pgid,
        deadline,
        Duration::from_millis(100),
        Duration::from_millis(50),
    )
}

/// Parse `git config --null --get-regexp '^submodule\..*\.(path|url)$'` output into a map from
/// normalized relative submodule path -> `(submodule_name, declared_url)`. Matches by `.path`
/// rather than assuming `name == path` (submodule section names in `.gitmodules` may differ).
fn parse_gitmodules_nul_entries(raw: &[u8]) -> HashMap<String, (String, String)> {
    let mut name_to_path: HashMap<String, String> = HashMap::new();
    let mut name_to_url: HashMap<String, String> = HashMap::new();
    for chunk in raw.split(|&b| b == 0) {
        if chunk.is_empty() {
            continue;
        }
        let entry = String::from_utf8_lossy(chunk);
        let Some((key, val)) = entry.split_once('\n') else {
            continue;
        };
        let Some(rest) = key.strip_prefix("submodule.") else {
            continue;
        };
        if let Some(name) = rest.strip_suffix(".path") {
            let norm_path = val.trim().trim_end_matches('/').to_string();
            if !name.is_empty() && !norm_path.is_empty() {
                name_to_path.insert(name.to_string(), norm_path);
            }
        } else if let Some(name) = rest.strip_suffix(".url") {
            let url = val.trim().to_string();
            if !name.is_empty() && !url.is_empty() {
                name_to_url.insert(name.to_string(), url);
            }
        }
    }
    let mut by_path = HashMap::new();
    for (name, path) in name_to_path {
        if let Some(url) = name_to_url.get(&name) {
            by_path.insert(path, (name, url.clone()));
        }
    }
    by_path
}

fn read_gitmodules_urls_for_tree(
    repo_dir: &Path,
    tree_sha: &str,
    deadline: Instant,
) -> Result<HashMap<String, (String, String)>> {
    let blob_spec = format!("{tree_sha}:.gitmodules");
    let out = run_git_bounded(
        repo_dir,
        &[
            "config",
            "--blob",
            &blob_spec,
            "--null",
            "--get-regexp",
            r"^submodule\..*\.(path|url)$",
        ],
        deadline,
    )?;
    if out.status.success() {
        return Ok(parse_gitmodules_nul_entries(&out.stdout));
    }
    // Exit code 1 means no matching keys; exit 128 can mean no `.gitmodules` in this tree.
    Ok(HashMap::new())
}

/// Recursively derive the COMPLETE gitlink manifest from committed git trees (`git ls-tree -r`
/// mode `160000` entries), descending into each submodule's exact committed tree SHA.
/// Fails closed if ANY required recursive submodule is uninitialized locally, dirty, missing its
/// exact commit object, or checked out at a different HEAD. Every local git invocation obeys the
/// shared overall `--sync` deadline.
fn collect_recursive_gitlinks(
    repo_dir: &Path,
    tree_sha: &str,
    prefix: &str,
    out: &mut Vec<LocalSubmoduleSpec>,
    deadline: Instant,
) -> Result<()> {
    let listing =
        run_git_capture_bounded(repo_dir, &["ls-tree", "-r", "--full-tree", tree_sha], deadline)?;
    let mut gitmodules_cache: Option<HashMap<String, (String, String)>> = None;
    for raw_line in listing.lines() {
        if raw_line.trim().is_empty() {
            continue;
        }
        let Some((meta, rel_in_repo)) = raw_line.split_once('\t') else {
            continue;
        };
        let mut parts = meta.split_whitespace();
        let mode = parts.next().unwrap_or("");
        let obj_type = parts.next().unwrap_or("");
        let gitlink_sha = parts.next().unwrap_or("");
        if mode != "160000" || obj_type != "commit" {
            continue;
        }
        if !is_valid_git_sha(gitlink_sha) {
            bail!(
                "refusing --sync: invalid gitlink SHA '{gitlink_sha}' for '{rel_in_repo}' in {}",
                repo_dir.display()
            );
        }
        let full_rel_path = if prefix.is_empty() {
            rel_in_repo.to_string()
        } else {
            format!("{prefix}/{rel_in_repo}")
        };
        let sub_abs = repo_dir.join(rel_in_repo);
        if !sub_abs.join(".git").exists() {
            bail!(
                "refusing --sync: required submodule '{}' (commit {}) is not initialized locally; run `git submodule update --init --recursive` first",
                full_rel_path,
                gitlink_sha
            );
        }
        let git_dir_out = run_git_bounded(&sub_abs, &["rev-parse", "--git-dir"], deadline)?;
        if !git_dir_out.status.success() {
            bail!(
                "refusing --sync: required submodule '{}' (commit {}) does not have a valid local git directory",
                full_rel_path,
                gitlink_sha
            );
        }
        let sub_dirty = run_git_capture_bounded(
            &sub_abs,
            &[
                "status",
                "--porcelain",
                "--untracked-files=no",
                "--ignore-submodules=none",
            ],
            deadline,
        )?;
        if !sub_dirty.trim().is_empty() {
            bail!(
                "refusing --sync: submodule '{}' has uncommitted tracked changes (commit or stash first):\n{}",
                full_rel_path,
                sub_dirty.trim()
            );
        }
        let obj_spec = format!("{gitlink_sha}^{{commit}}");
        let has_obj_out = run_git_bounded(&sub_abs, &["cat-file", "-e", &obj_spec], deadline)?;
        if !has_obj_out.status.success() {
            bail!(
                "refusing --sync: submodule '{}' is missing required commit object {}",
                full_rel_path,
                gitlink_sha
            );
        }
        let actual_sub_sha =
            run_git_capture_bounded(&sub_abs, &["rev-parse", "--verify", "HEAD"], deadline)?
                .trim()
                .to_string();
        if actual_sub_sha != gitlink_sha {
            bail!(
                "refusing --sync: submodule '{}' HEAD {} differs from committed gitlink {}",
                full_rel_path,
                actual_sub_sha,
                gitlink_sha
            );
        }

        if gitmodules_cache.is_none() {
            gitmodules_cache = Some(read_gitmodules_urls_for_tree(repo_dir, tree_sha, deadline)?);
        }
        let norm_rel = rel_in_repo.trim_end_matches('/');
        let (gitmodules_name, gitmodules_url) = gitmodules_cache
            .as_ref()
            .and_then(|m| m.get(norm_rel))
            .map(|(n, u)| (Some(n.clone()), Some(u.clone())))
            .unwrap_or((None, None));

        out.push(LocalSubmoduleSpec {
            rel_path: full_rel_path.clone(),
            sha: gitlink_sha.to_string(),
            gitmodules_name,
            gitmodules_url,
        });
        // Descend recursively into this submodule's exact committed tree SHA
        collect_recursive_gitlinks(&sub_abs, gitlink_sha, &full_rel_path, out, deadline)?;
    }
    Ok(())
}

fn inspect_local_git_tree(source_dir: &Path, deadline: Instant) -> Result<LocalGitSnapshot> {
    if !source_dir.is_dir() {
        bail!(
            "refusing --sync: local source directory '{}' does not exist",
            source_dir.display()
        );
    }
    let top_str = run_git_capture_bounded(source_dir, &["rev-parse", "--show-toplevel"], deadline)
        .with_context(|| {
            format!(
                "--sync requires '{}' to be inside a git repository",
                source_dir.display()
            )
        })?;
    let top_dir = PathBuf::from(top_str.trim());

    let dirty = run_git_capture_bounded(
        &top_dir,
        &[
            "status",
            "--porcelain",
            "--untracked-files=no",
            "--ignore-submodules=none",
        ],
        deadline,
    )?;
    if !dirty.trim().is_empty() {
        bail!(
            "refusing --sync: source repo '{}' has uncommitted tracked changes (commit or stash first):\n{}",
            top_dir.display(),
            dirty.trim()
        );
    }

    let super_sha = run_git_capture_bounded(&top_dir, &["rev-parse", "--verify", "HEAD"], deadline)?
        .trim()
        .to_string();
    if !is_valid_git_sha(&super_sha) {
        bail!(
            "refusing --sync: unexpected HEAD SHA '{}' in {}",
            super_sha,
            top_dir.display()
        );
    }

    let mut submodules = Vec::new();
    collect_recursive_gitlinks(&top_dir, &super_sha, "", &mut submodules, deadline)?;

    Ok(LocalGitSnapshot {
        top_dir,
        super_sha,
        submodules,
    })
}

fn remote_repo_shell_expr(ws: &Workspace, host: &str) -> String {
    if let Ok(env_repo) = std::env::var("PEERSWARM_REMOTE_REPO") {
        let trimmed = env_repo.trim();
        if !trimmed.is_empty() {
            return shell_quote(trimmed);
        }
    }
    if let Some(cfg_repo) = ws
        .config
        .remote_hosts
        .iter()
        .find(|rh| rh.host == host)
        .and_then(|rh| rh.remote_repo.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if let Some(rest) = cfg_repo.strip_prefix("~/") {
            return format!("\"$HOME/{}\"", rest.replace('"', "\\\""));
        }
        if cfg_repo.contains("$HOME") || cfg_repo.contains("${HOME}") {
            return format!("\"{}\"", cfg_repo.replace('"', "\\\""));
        }
        return shell_quote(cfg_repo);
    }
    format!("\"$HOME/Developer/{}\"", ws.config.project.name.trim())
}

fn probe_remote_repo(
    ws: &Workspace,
    host: &str,
    snapshot: &LocalGitSnapshot,
    peer_slug: &str,
    sync_slug: &str,
    job_id: i64,
    deadline: Instant,
) -> Result<RemoteSyncProbe> {
    let repo_expr = remote_repo_shell_expr(ws, host);
    let state_name = state_dir_basename(ws);
    let mut script = format!(
        "set -euo pipefail\n\
         REMOTE_REPO={repo_expr}\n\
         if ! git -C \"$REMOTE_REPO\" rev-parse --git-dir >/dev/null 2>&1; then\n\
           echo \"remote repo '$REMOTE_REPO' is not a git checkout\" >&2\n\
           exit 1\n\
         fi\n\
         RESOLVED_REPO=\"$(cd \"$REMOTE_REPO\" && pwd -P)\"\n\
         RESOLVED_STATE=\"$RESOLVED_REPO/{state}\"\n\
         printf 'RESOLVED_REPO=%s\\n' \"$RESOLVED_REPO\"\n\
         printf 'RESOLVED_STATE=%s\\n' \"$RESOLVED_STATE\"\n\
         printf 'RESOLVED_WORKTREE=%s\\n' \"$RESOLVED_STATE/peers/{peer}/tasks/{slug}/j{job_id}\"\n\
         printf 'REMOTE_UNITS_DIR=%s\\n' \"$RESOLVED_STATE/work/data/remote-units\"\n\
         if git -C \"$RESOLVED_REPO\" cat-file -e {super_sha}'^{{commit}}' 2>/dev/null; then\n\
           echo 'HAVE_SUPER=1'\n\
         else\n\
           echo 'HAVE_SUPER=0'\n\
           git -C \"$RESOLVED_REPO\" for-each-ref --format='SUPER_BASE=%(objectname)' refs/heads refs/remotes refs/peerswarm/sync | head -n 32 || true\n\
         fi\n",
        repo_expr = repo_expr,
        state = state_name,
        peer = peer_slug,
        slug = sync_slug,
        job_id = job_id,
        super_sha = shell_quote(&snapshot.super_sha),
    );

    for (idx, sub) in snapshot.submodules.iter().enumerate() {
        let rel_q = shell_quote(&sub.rel_path);
        let sha_q = shell_quote(&sub.sha);
        script.push_str(&format!(
            "SUB_CACHE=\"$RESOLVED_REPO/.git/peerswarm-submodules/\"{rel_q}\".git\"\n\
             SUB_FOUND=0\n\
             if [ -f \"$SUB_CACHE/HEAD\" ] && git --git-dir=\"$SUB_CACHE\" cat-file -e {sha_q}'^{{commit}}' 2>/dev/null; then\n\
               SUB_FOUND=1\n\
             elif [ -e \"$RESOLVED_REPO/\"{rel_q}\"/.git\" ]; then\n\
               SUB_LIVE=\"$(git -C \"$RESOLVED_REPO/\"{rel_q} rev-parse --absolute-git-dir)\"\n\
               if [ -f \"$SUB_LIVE/HEAD\" ] && git --git-dir=\"$SUB_LIVE\" cat-file -e {sha_q}'^{{commit}}' 2>/dev/null; then\n\
                 SUB_FOUND=1\n\
               fi\n\
             fi\n\
             if [ \"$SUB_FOUND\" = \"1\" ]; then\n\
               echo 'HAVE_SUB_{idx}=1'\n\
             else\n\
               echo 'HAVE_SUB_{idx}=0'\n\
               # Derive SUB_BASE strictly from the exact bare cache repo ($SUB_CACHE) that will\n\
               # receive `git fetch` in `stream_bundle_to_remote`. Never emit bases from the live\n\
               # submodule when $SUB_CACHE is missing/empty (otherwise the incremental bundle omits\n\
               # live-only history that the new empty cache lacks, causing first-sync fetch failure!).\n\
               if [ -f \"$SUB_CACHE/HEAD\" ]; then\n\
                 git --git-dir=\"$SUB_CACHE\" for-each-ref --format='SUB_BASE_{idx}=%(objectname)' refs/heads refs/remotes refs/peerswarm/sync | head -n 32 || true\n\
               fi\n\
             fi\n",
            rel_q = rel_q,
            sha_q = sha_q,
            idx = idx,
        ));
    }

    let Some(out) = run_ssh_bounded(host, &script, deadline) else {
        bail!("remote --sync probe timed out or failed to spawn on {host}");
    };
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
        let stdout = String::from_utf8_lossy(&out.stdout).trim().to_string();
        let detail = match (stderr.is_empty(), stdout.is_empty()) {
            (false, false) => format!("stderr={stderr} | stdout={stdout}"),
            (false, true) => stderr,
            (true, false) => stdout,
            (true, true) => "<no output>".to_string(),
        };
        bail!(
            "remote --sync probe failed on {host} (exit={:?}): {detail}",
            out.status.code()
        );
    }

    let stdout = String::from_utf8_lossy(&out.stdout);
    let mut resolved_repo = String::new();
    let mut resolved_state_dir = String::new();
    let mut resolved_worktree = String::new();
    let mut remote_units_dir = String::new();
    let mut have_super = false;
    let mut super_bases = Vec::new();
    let mut have_subs = vec![false; snapshot.submodules.len()];
    let mut sub_bases: Vec<Vec<String>> = vec![Vec::new(); snapshot.submodules.len()];

    for line in stdout.lines() {
        if let Some(v) = line.strip_prefix("RESOLVED_REPO=") {
            resolved_repo = v.trim().to_string();
        } else if let Some(v) = line.strip_prefix("RESOLVED_STATE=") {
            resolved_state_dir = v.trim().to_string();
        } else if let Some(v) = line.strip_prefix("RESOLVED_WORKTREE=") {
            resolved_worktree = v.trim().to_string();
        } else if let Some(v) = line.strip_prefix("REMOTE_UNITS_DIR=") {
            remote_units_dir = v.trim().to_string();
        } else if let Some(v) = line.strip_prefix("HAVE_SUPER=") {
            have_super = v.trim() == "1";
        } else if let Some(v) = line.strip_prefix("SUPER_BASE=") {
            let oid = v.trim();
            if is_valid_git_sha(oid) && !super_bases.iter().any(|x| x == oid) {
                super_bases.push(oid.to_string());
            }
        } else if let Some(rest) = line.strip_prefix("HAVE_SUB_") {
            if let Some((idx_s, val)) = rest.split_once('=') {
                if let Ok(idx) = idx_s.parse::<usize>() {
                    if idx < have_subs.len() {
                        have_subs[idx] = val.trim() == "1";
                    }
                }
            }
        } else if let Some(rest) = line.strip_prefix("SUB_BASE_") {
            if let Some((idx_s, val)) = rest.split_once('=') {
                if let Ok(idx) = idx_s.parse::<usize>() {
                    let oid = val.trim();
                    if idx < sub_bases.len()
                        && is_valid_git_sha(oid)
                        && !sub_bases[idx].iter().any(|x| x == oid)
                    {
                        sub_bases[idx].push(oid.to_string());
                    }
                }
            }
        }
    }

    if resolved_repo.is_empty()
        || resolved_state_dir.is_empty()
        || resolved_worktree.is_empty()
        || remote_units_dir.is_empty()
    {
        bail!(
            "remote --sync probe on {host} did not return complete resolved paths (stdout={stdout:?})"
        );
    }

    Ok(RemoteSyncProbe {
        resolved_repo,
        resolved_state_dir,
        resolved_worktree,
        remote_units_dir,
        have_super,
        super_bases,
        have_subs,
        sub_bases,
    })
}

fn run_git_bounded(dir: &Path, args: &[&str], deadline: Instant) -> Result<std::process::Output> {
    let dir_str = dir.to_string_lossy().to_string();
    let mut full_args: Vec<&str> = Vec::with_capacity(args.len() + 2);
    full_args.push("-C");
    full_args.push(&dir_str);
    full_args.extend_from_slice(args);
    run_local_cmd_bounded("git", &full_args, Some(deadline)).ok_or_else(|| {
        anyhow::anyhow!(
            "local git {:?} in {} timed out (sync deadline exceeded) or failed to spawn",
            args,
            dir.display()
        )
    })
}

fn create_git_bundle(
    local_repo: &Path,
    expected_sha: &str,
    remote_bases: &[String],
    bundle_path: &Path,
    deadline: Instant,
) -> Result<()> {
    let head_out = run_git_bounded(local_repo, &["rev-parse", "--verify", "HEAD"], deadline)?;
    if !head_out.status.success() {
        bail!(
            "git rev-parse HEAD failed in {}: {}",
            local_repo.display(),
            String::from_utf8_lossy(&head_out.stderr).trim()
        );
    }
    let head = String::from_utf8_lossy(&head_out.stdout).trim().to_string();
    if head != expected_sha {
        bail!(
            "local repo {} HEAD changed during --sync ({head} != {expected_sha})",
            local_repo.display()
        );
    }

    let mut common_bases: Vec<String> = Vec::new();
    for base in remote_bases {
        if base == expected_sha {
            continue;
        }
        let spec = format!("{base}^{{commit}}");
        let out = run_git_bounded(local_repo, &["cat-file", "-e", &spec], deadline)?;
        if out.status.success() {
            common_bases.push(format!("^{base}"));
        }
    }

    let bundle_str = bundle_path.to_string_lossy().to_string();
    if !common_bases.is_empty() {
        let mut args: Vec<&str> = vec!["bundle", "create", &bundle_str, "HEAD"];
        for neg in &common_bases {
            args.push(neg.as_str());
        }
        let out = run_git_bounded(local_repo, &args, deadline)?;
        if out.status.success()
            && std::fs::metadata(bundle_path)
                .map(|m| m.len() > 0)
                .unwrap_or(false)
        {
            return Ok(());
        }
        let _ = std::fs::remove_file(bundle_path);
    }

    let out = run_git_bounded(local_repo, &["bundle", "create", &bundle_str, "HEAD"], deadline)?;
    if !out.status.success() {
        bail!(
            "git bundle create failed in {}: {}",
            local_repo.display(),
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn stream_bundle_to_remote(
    host: &str,
    remote_repo_abs: &str,
    state_name: &str,
    target_sub_rel: Option<&str>,
    sync_ref: &str,
    expected_sha: &str,
    bundle_path: &Path,
    deadline: Instant,
) -> Result<()> {
    let repo_q = shell_quote(remote_repo_abs);
    let ref_q = shell_quote(sync_ref);
    let sha_q = shell_quote(expected_sha);
    let lock_q = shell_quote(&format!("{remote_repo_abs}/.git/peerswarm-sync.lock"));
    let data_dir_q = shell_quote(&format!("{remote_repo_abs}/{state_name}/work/data"));

    let fetch_part = match target_sub_rel {
        None => format!(
            "git -C {repo_q} fetch --no-tags --no-recurse-submodules \"$TMP_B\" \"+HEAD:\"{ref_q}\n\
             git -C {repo_q} cat-file -e {sha_q}'^{{commit}}'\n",
            repo_q = repo_q,
            ref_q = ref_q,
            sha_q = sha_q,
        ),
        Some(sub_rel) => {
            let rel_q = shell_quote(sub_rel);
            format!(
                "SUB_CACHE={repo_q}\"/.git/peerswarm-submodules/\"{rel_q}\".git\"\n\
                 if [ ! -f \"$SUB_CACHE/HEAD\" ]; then\n\
                   mkdir -p \"$SUB_CACHE\"\n\
                   git init --bare -q \"$SUB_CACHE\"\n\
                 fi\n\
                 git --git-dir=\"$SUB_CACHE\" fetch --no-tags --no-recurse-submodules \"$TMP_B\" \"+HEAD:\"{ref_q}\n\
                 git --git-dir=\"$SUB_CACHE\" cat-file -e {sha_q}'^{{commit}}'\n",
                repo_q = repo_q,
                rel_q = rel_q,
                ref_q = ref_q,
                sha_q = sha_q,
            )
        }
    };

    let remote_script = format!(
        "set -euo pipefail\n\
         if [ -d {data_dir_q} ]; then\n\
           TMP_B=\"$(mktemp {data_dir_q}\"/ps-sync-XXXXXX.bundle\")\"\n\
         else\n\
           TMP_B=\"$(mktemp /tmp/ps-sync-XXXXXX.bundle)\"\n\
         fi\n\
         trap 'rm -f \"$TMP_B\"' EXIT\n\
         cat > \"$TMP_B\"\n\
         exec 9>{lock_q}\n\
         flock -x 9\n\
         {fetch_part}",
        data_dir_q = data_dir_q,
        lock_q = lock_q,
        fetch_part = fetch_part,
    );

    let file = std::fs::File::open(bundle_path)
        .with_context(|| format!("failed opening git bundle {}", bundle_path.display()))?;
    let Some(out) = run_ssh_stdin_bounded(host, &remote_script, file, deadline) else {
        bail!(
            "streaming git bundle to {host} (target={}) timed out or failed to spawn",
            target_sub_rel.unwrap_or("<superproject>")
        );
    };
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
        let stdout = String::from_utf8_lossy(&out.stdout).trim().to_string();
        let detail = match (stderr.is_empty(), stdout.is_empty()) {
            (false, false) => format!("stderr={stderr} | stdout={stdout}"),
            (false, true) => stderr,
            (true, false) => stdout,
            (true, true) => "<no output>".to_string(),
        };
        bail!(
            "remote bundle fetch failed on {host} (target={}, exit={:?}): {detail}",
            target_sub_rel.unwrap_or("<superproject>"),
            out.status.code()
        );
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn materialize_remote_worktree(
    host: &str,
    remote_repo_abs: &str,
    worktree_abs: &str,
    snapshot: &LocalGitSnapshot,
    sync_ref: &str,
    job_id: i64,
    peer_slug: &str,
    sync_slug: &str,
    deadline: Instant,
) -> Result<()> {
    let repo_q = shell_quote(remote_repo_abs);
    let wt_q = shell_quote(worktree_abs);
    let ref_q = shell_quote(sync_ref);
    let super_q = shell_quote(&snapshot.super_sha);
    let lock_q = shell_quote(&format!("{remote_repo_abs}/.git/peerswarm-sync.lock"));
    let owner_path = format!("{worktree_abs}.owner.json");
    let owner_tmp_path = format!("{worktree_abs}.owner.json.tmp");
    let created_at = now_iso();
    let subs_json: Vec<serde_json::Value> = snapshot
        .submodules
        .iter()
        .map(|s| serde_json::json!({"path": s.rel_path, "sha": s.sha}))
        .collect();
    let owner_staging_json = serde_json::to_string_pretty(&serde_json::json!({
        "job_id": job_id,
        "peer": peer_slug,
        "slug": sync_slug,
        "status": "staging",
        "super_sha": snapshot.super_sha,
        "submodules": subs_json,
        "created_at": created_at,
    }))?;
    let owner_ready_json = serde_json::to_string_pretty(&serde_json::json!({
        "job_id": job_id,
        "peer": peer_slug,
        "slug": sync_slug,
        "status": "ready",
        "super_sha": snapshot.super_sha,
        "submodules": subs_json,
        "created_at": created_at,
    }))?;
    let owner_q = shell_quote(&owner_path);
    let owner_tmp_q = shell_quote(&owner_tmp_path);
    let owner_staging_q = shell_quote(&owner_staging_json);
    let owner_ready_q = shell_quote(&owner_ready_json);

    let mut script = format!(
        "set -euo pipefail\n\
         exec 9>{lock_q}\n\
         flock -x 9\n\
         WT={wt_q}\n\
         SLUG_DIR=\"$(dirname \"$WT\")\"\n\
         if [ -f \"$SLUG_DIR\" ] || [ -e \"$SLUG_DIR/.git\" ]; then\n\
           echo \"refusing --sync: existing unowned file or worktree at $SLUG_DIR\" >&2\n\
           exit 1\n\
         fi\n\
         if [ -e \"$WT\" ]; then\n\
           echo \"refusing --sync: generation path $WT already exists (never overwrite an existing generation)\" >&2\n\
           exit 1\n\
         fi\n\
         _CLEANUP_ARMED=0\n\
         _READY=0\n\
         cleanup_on_exit() {{\n\
           if [ \"$_CLEANUP_ARMED\" -eq 1 ] && [ \"$_READY\" -ne 1 ]; then\n\
             rm -rf \"$WT\" {owner_tmp_q} {owner_q}\n\
             git -C {repo_q} worktree prune >/dev/null 2>&1 || true\n\
           fi\n\
         }}\n\
         trap cleanup_on_exit EXIT\n\
         mkdir -p \"$SLUG_DIR\"\n\
         _CLEANUP_ARMED=1\n\
         printf '%s\\n' {owner_staging_q} > {owner_tmp_q} && mv -f {owner_tmp_q} {owner_q}\n\
         git -C {repo_q} update-ref {ref_q} {super_q}\n\
         git -C {repo_q} worktree prune\n\
         git -C {repo_q} worktree add --detach \"$WT\" {super_q}\n",
        lock_q = lock_q,
        repo_q = repo_q,
        ref_q = ref_q,
        super_q = super_q,
        wt_q = wt_q,
        owner_tmp_q = owner_tmp_q,
        owner_q = owner_q,
        owner_staging_q = owner_staging_q,
    );

    for sub in &snapshot.submodules {
        let rel_q = shell_quote(&sub.rel_path);
        let sha_q = shell_quote(&sub.sha);
        script.push_str(&format!(
            "SUB_CACHE={repo_q}\"/.git/peerswarm-submodules/\"{rel_q}\".git\"\n\
             if [ -f \"$SUB_CACHE/HEAD\" ] && git --git-dir=\"$SUB_CACHE\" cat-file -e {sha_q}'^{{commit}}' 2>/dev/null; then\n\
               SUB_STORE=\"$SUB_CACHE\"\n\
             elif [ -e {repo_q}\"/\"{rel_q}\"/.git\" ]; then\n\
               SUB_STORE=\"$(git -C {repo_q}\"/\"{rel_q} rev-parse --absolute-git-dir)\"\n\
             else\n\
               echo \"missing remote submodule object store for \"{rel_q} >&2\n\
               exit 1\n\
             fi\n\
             git --git-dir=\"$SUB_STORE\" cat-file -e {sha_q}'^{{commit}}'\n\
             git --git-dir=\"$SUB_STORE\" update-ref {ref_q} {sha_q}\n\
             WT_SUB=\"$WT/\"{rel_q}\n\
             PARENT_REPO=\"$(git -C \"$(dirname \"$WT_SUB\")\" rev-parse --show-toplevel)\"\n\
             REL_IN_PARENT=\"${{WT_SUB#\"$PARENT_REPO/\"}}\"\n\
             PARENT_GITDIR=\"$(git -C \"$PARENT_REPO\" rev-parse --absolute-git-dir)\"\n\
             WT_SUB_GITDIR=\"$PARENT_GITDIR/modules/$REL_IN_PARENT\"\n\
             rm -rf \"$WT_SUB\" \"$WT_SUB_GITDIR\"\n\
             mkdir -p \"$(dirname \"$WT_SUB_GITDIR\")\"\n\
             git -c protocol.file.allow=always clone --no-checkout --separate-git-dir \"$WT_SUB_GITDIR\" \"$SUB_STORE\" \"$WT_SUB\"\n\
             git -C \"$WT_SUB\" checkout --detach --force {sha_q}\n\
             git -C \"$PARENT_REPO\" submodule init -- \"$REL_IN_PARENT\"\n",
            repo_q = repo_q,
            rel_q = rel_q,
            ref_q = ref_q,
            sha_q = sha_q,
        ));
        if let (Some(gm_name), Some(gm_url)) = (&sub.gitmodules_name, &sub.gitmodules_url) {
            let gm_key_q = shell_quote(&format!("submodule.{gm_name}.url"));
            let gm_url_q = shell_quote(gm_url);
            if gm_url.starts_with("./") || gm_url.starts_with("../") {
                script.push_str(&format!(
                    "if ! git -C \"$PARENT_REPO\" submodule sync -- \"$REL_IN_PARENT\" >/dev/null 2>&1; then\n\
                       git -C \"$PARENT_REPO\" config {gm_key_q} {gm_url_q}\n\
                       git -C \"$WT_SUB\" remote set-url origin {gm_url_q}\n\
                     fi\n",
                    gm_key_q = gm_key_q,
                    gm_url_q = gm_url_q,
                ));
            } else {
                script.push_str(&format!(
                    "git -C \"$PARENT_REPO\" config {gm_key_q} {gm_url_q}\n\
                     git -C \"$WT_SUB\" remote set-url origin {gm_url_q}\n",
                    gm_key_q = gm_key_q,
                    gm_url_q = gm_url_q,
                ));
            }
        }
    }

    // Strict post-sync verification across superproject + every recursive submodule
    script.push_str(&format!(
        "GOT_SUPER=\"$(git -C \"$WT\" rev-parse --verify HEAD)\"\n\
         if [ \"$GOT_SUPER\" != {super_q} ]; then\n\
           echo \"remote worktree HEAD mismatch: got $GOT_SUPER expected \"{super_q} >&2\n\
           exit 1\n\
         fi\n",
        super_q = super_q,
    ));
    for sub in &snapshot.submodules {
        let rel_q = shell_quote(&sub.rel_path);
        let sha_q = shell_quote(&sub.sha);
        script.push_str(&format!(
            "GOT_SUB=\"$(git -C \"$WT/\"{rel_q} rev-parse --verify HEAD)\"\n\
             if [ \"$GOT_SUB\" != {sha_q} ]; then\n\
               echo \"remote submodule \"{rel_q}\" HEAD mismatch: got $GOT_SUB expected \"{sha_q} >&2\n\
               exit 1\n\
             fi\n\
             SUB_DIRTY=\"$(git -C \"$WT/\"{rel_q} status --porcelain --untracked-files=no --ignore-submodules=none)\"\n\
             if [ -n \"$SUB_DIRTY\" ]; then\n\
               echo \"remote synced submodule \"{rel_q}\" is dirty:\" >&2\n\
               printf '%s\\n' \"$SUB_DIRTY\" >&2\n\
               exit 1\n\
             fi\n",
            rel_q = rel_q,
            sha_q = sha_q,
        ));
        if let Some(gm_url) = &sub.gitmodules_url {
            if !gm_url.starts_with("./") && !gm_url.starts_with("../") {
                let gm_url_q = shell_quote(gm_url);
                script.push_str(&format!(
                    "GOT_SUB_URL=\"$(git -C \"$WT/\"{rel_q} remote get-url origin)\"\n\
                     if [ \"$GOT_SUB_URL\" != {gm_url_q} ]; then\n\
                       echo \"remote submodule \"{rel_q}\" origin URL mismatch: got $GOT_SUB_URL expected \"{gm_url_q} >&2\n\
                       exit 1\n\
                     fi\n",
                    rel_q = rel_q,
                    gm_url_q = gm_url_q,
                ));
            }
        }
    }
    script.push_str(&format!(
        "DIRTY=\"$(git -C \"$WT\" status --porcelain --untracked-files=no --ignore-submodules=none)\"\n\
         if [ -n \"$DIRTY\" ]; then\n\
           echo \"remote synced worktree is dirty:\" >&2\n\
           printf '%s\\n' \"$DIRTY\" >&2\n\
           exit 1\n\
         fi\n\
         BAD_SUBS=\"$(git -C \"$WT\" submodule status --recursive | grep -E '^[-+U]' || true)\"\n\
         if [ -n \"$BAD_SUBS\" ]; then\n\
           echo \"remote synced worktree has incomplete/mismatched submodules:\" >&2\n\
           printf '%s\\n' \"$BAD_SUBS\" >&2\n\
           exit 1\n\
         fi\n\
         printf '%s\\n' {owner_ready_q} > {owner_tmp_q} && mv -f {owner_tmp_q} {owner_q}\n\
         _READY=1\n",
        owner_ready_q = owner_ready_q,
        owner_tmp_q = owner_tmp_q,
        owner_q = owner_q,
    ));

    let Some(out) = run_ssh_bounded(host, &script, deadline) else {
        bail!("materializing synced remote worktree on {host} timed out or failed to spawn");
    };
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
        let stdout = String::from_utf8_lossy(&out.stdout).trim().to_string();
        let detail = match (stderr.is_empty(), stdout.is_empty()) {
            (false, false) => format!("stderr={stderr} | stdout={stdout}"),
            (false, true) => stderr,
            (true, false) => stdout,
            (true, true) => "<no output>".to_string(),
        };
        bail!(
            "remote --sync worktree setup failed on {host} (exit={:?}): {detail}",
            out.status.code()
        );
    }
    Ok(())
}

/// Git-native exact code delivery (Council #36 Vote #2 + Review #34/#39 B2/I6/I8):
/// Transfers exact local HEAD + COMPLETE recursive gitlink manifest (including unpublished local
/// commits at arbitrary nesting depth) via bounded git bundle over SSH into the remote canonical
/// checkout, materializes an immutable per-job detached git worktree under
/// `<remote_repo>/<state_dir>/peers/<peer>/tasks/<slug>/j<job_id>`, verifies every superproject
/// and recursive submodule SHA + clean tracked status, records staging->ready ownership atomically,
/// and returns the resolved worktree + canonical remote state paths.
fn sync_git_to_remote(
    ws: &Workspace,
    host: &str,
    snapshot: &LocalGitSnapshot,
    peer_slug: &str,
    sync_slug: &str,
    job_id: i64,
    deadline: Instant,
) -> Result<RemoteSyncResult> {
    let probe = probe_remote_repo(ws, host, snapshot, peer_slug, sync_slug, job_id, deadline)?;
    let state_name = state_dir_basename(ws);
    let sync_ref = format!("refs/peerswarm/sync/{peer_slug}/{sync_slug}/j{job_id}");

    if !probe.have_super {
        let tmp_path = std::env::temp_dir().join(format!(
            "peerswarm-sync-super-{}-{}.bundle",
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        let _guard = TempFileGuard(tmp_path.clone());
        create_git_bundle(
            &snapshot.top_dir,
            &snapshot.super_sha,
            &probe.super_bases,
            &tmp_path,
            deadline,
        )?;
        stream_bundle_to_remote(
            host,
            &probe.resolved_repo,
            state_name,
            None,
            &sync_ref,
            &snapshot.super_sha,
            &tmp_path,
            deadline,
        )?;
    }

    for (idx, sub) in snapshot.submodules.iter().enumerate() {
        if probe.have_subs.get(idx).copied().unwrap_or(false) {
            continue;
        }
        let tmp_path = std::env::temp_dir().join(format!(
            "peerswarm-sync-sub{idx}-{}-{}.bundle",
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        let _guard = TempFileGuard(tmp_path.clone());
        let sub_local = snapshot.top_dir.join(&sub.rel_path);
        let bases = probe.sub_bases.get(idx).map(Vec::as_slice).unwrap_or(&[]);
        create_git_bundle(&sub_local, &sub.sha, bases, &tmp_path, deadline)?;
        stream_bundle_to_remote(
            host,
            &probe.resolved_repo,
            state_name,
            Some(&sub.rel_path),
            &sync_ref,
            &sub.sha,
            &tmp_path,
            deadline,
        )?;
    }

    materialize_remote_worktree(
        host,
        &probe.resolved_repo,
        &probe.resolved_worktree,
        snapshot,
        &sync_ref,
        job_id,
        peer_slug,
        sync_slug,
        deadline,
    )?;

    Ok(RemoteSyncResult {
        worktree_path: probe.resolved_worktree,
        remote_repo_root: probe.resolved_repo,
        remote_state_dir: probe.resolved_state_dir,
        remote_units_dir: probe.remote_units_dir,
    })
}

// ============================================================================
// §9.6 Job Retry Chains (`job.retry_chain`)
// ============================================================================

/// Explicitly link an earlier failed/stopped job (`failed_id`) to its newer retry job (`retry_id`)
/// by setting `jobs.retried_from_job_id = failed_id WHERE id = retry_id` (§9.6).
/// Rejects missing jobs, non-positive IDs, self-links, backwards links (`retry_id <= failed_id`),
/// and cycles.
pub fn link_retry_job(conn: &Connection, failed_id: i64, retry_id: i64) -> Result<()> {
    if failed_id <= 0 || retry_id <= 0 {
        bail!("job IDs must be positive integers");
    }
    if failed_id == retry_id {
        bail!("cannot link job #{failed_id} to itself");
    }
    if retry_id <= failed_id {
        bail!("retry job #{retry_id} must have a strictly higher ID than failed job #{failed_id}");
    }
    let tx = ImmediateTx::begin(conn)?;
    let failed_exists: bool = conn
        .query_row("SELECT 1 FROM jobs WHERE id = ?1", params![failed_id], |_| {
            Ok(true)
        })
        .optional()?
        .unwrap_or(false);
    if !failed_exists {
        bail!("failed job #{failed_id} not found");
    }
    let retry_existing_pred: Option<Option<i64>> = conn
        .query_row(
            "SELECT retried_from_job_id FROM jobs WHERE id = ?1",
            params![retry_id],
            |r| r.get::<_, Option<i64>>(0),
        )
        .optional()?;
    let Some(retry_pred) = retry_existing_pred else {
        bail!("retry job #{retry_id} not found");
    };
    // Enforce strict 1-to-1 linear explicit chains (Review #77 I1):
    // neither predecessor nor successor may already participate in a different explicit edge.
    if let Some(other_pred) = retry_pred {
        if other_pred != failed_id {
            bail!("retry job #{retry_id} already explicitly retries job #{other_pred}");
        }
    }
    if let Some(other_succ) = conn
        .query_row(
            "SELECT id FROM jobs WHERE retried_from_job_id = ?1 AND id != ?2 LIMIT 1",
            params![failed_id, retry_id],
            |r| r.get::<_, i64>(0),
        )
        .optional()?
    {
        bail!("job #{failed_id} is already explicitly retried by job #{other_succ}");
    }

    // Defensive cycle check: walk explicit ancestors from `failed_id` to guarantee zero cycles.
    let mut visited = HashSet::new();
    visited.insert(retry_id);
    let mut cur = Some(failed_id);
    let mut hops = 0usize;
    while let Some(cid) = cur {
        if !visited.insert(cid) {
            bail!("retry link #{failed_id} -> #{retry_id} would introduce a cycle");
        }
        hops += 1;
        if hops > 128 {
            bail!("retry ancestor chain exceeded maximum depth while checking for cycles");
        }
        cur = conn
            .query_row(
                "SELECT retried_from_job_id FROM jobs WHERE id = ?1",
                params![cid],
                |r| r.get::<_, Option<i64>>(0),
            )
            .optional()?
            .flatten();
    }

    conn.execute(
        "UPDATE jobs SET retried_from_job_id = ?1 WHERE id = ?2",
        params![failed_id, retry_id],
    )?;
    let _ = log_event(
        conn,
        "job.retry_linked",
        "operator",
        &format!("Linked job #{failed_id} -> retry job #{retry_id}"),
        Some(&serde_json::json!({
            "failed_job_id": failed_id,
            "retry_job_id": retry_id,
        })),
    );
    tx.commit()?;
    Ok(())
}

fn is_explicit_retry_suffix(seg: &str) -> bool {
    // ONLY explicit retry markers: r\d+, retry\d*, try\d*, attempt\d*.
    // NEVER strip step\d+, full\d+, v\d+, bare \d+, or host/arch/role tokens (mail #612).
    if let Some(rest) = seg.strip_prefix('r') {
        if !rest.is_empty() && rest.bytes().all(|b| b.is_ascii_digit()) {
            return true;
        }
    }
    for pfx in ["retry", "try", "attempt"] {
        if let Some(rest) = seg.strip_prefix(pfx) {
            if rest.is_empty() || rest.bytes().all(|b| b.is_ascii_digit()) {
                return true;
            }
        }
    }
    false
}

/// Normalize a job name for strict retry-chain inference (§9.6):
/// lowercases and strips ONLY trailing explicit retry markers (`-r\d+`, `-retry\d*`,
/// `-try\d*`, `-attempt\d*`). Never strips `-step\d+`, `-full\d+`, bare `-\d+`, or
/// host/arch/role suffixes (`-sm120`, `-sm121`, `-maxq`, `-kakapo`, `-gpu0`, `-base`, `-final`).
pub fn normalize_job_retry_key(name: &str) -> String {
    let mut cur = name.trim().to_ascii_lowercase();
    loop {
        let Some(pos) = cur.rfind(|c| c == '-' || c == '_') else {
            break;
        };
        let prefix = &cur[..pos];
        let suffix = &cur[pos + 1..];
        if prefix.is_empty() || !is_explicit_retry_suffix(suffix) {
            break;
        }
        cur = prefix.to_string();
    }
    cur
}

fn parse_rfc3339_utc(raw: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(raw.trim())
        .ok()
        .map(|dt| dt.with_timezone(&Utc))
}

/// Populate `retried_from_job_id`, `superseded_by_job_id`, `latest_job_id`, `latest_job_status`,
/// `retry_link_source`, and `effective_state` across a job slice (§9.6, Review #77 I1 + N1).
///
/// Enforces strict 1-to-1 linear chain ownership: for any pair `(A, B)` present in `jobs`,
/// `A.superseded_by_job_id == Some(B.id)` iff `B.retried_from_job_id == Some(A.id)`.
/// Ambiguous inference (more than one un-superseded failed/stopped predecessor matching the
/// same earliest candidate successor `B`) is declined so unrelated failures stay surfaced.
pub fn enrich_job_retry_chains(jobs: &mut [JobRecord]) {
    const MAX_INFER_WINDOW_HOURS: i64 = 24;
    const MAX_CHAIN_HOPS: usize = 64;

    let mut id_to_idx: HashMap<i64, usize> = HashMap::with_capacity(jobs.len());
    let mut id_to_status: HashMap<i64, String> = HashMap::with_capacity(jobs.len());
    let mut raw_explicit_pred: HashMap<i64, i64> = HashMap::new();
    for (idx, j) in jobs.iter_mut().enumerate() {
        j.superseded_by_job_id = None;
        j.latest_job_id = None;
        j.latest_job_status = None;
        j.retry_link_source = None;
        j.effective_state = j.status.clone();
        id_to_idx.insert(j.id, idx);
        id_to_status.insert(j.id, j.status.clone());
        if let Some(prev_id) = j.retried_from_job_id {
            if prev_id > 0 && prev_id < j.id {
                raw_explicit_pred.insert(j.id, prev_id);
            }
        }
    }

    let mut sorted_indices: Vec<usize> = (0..jobs.len()).collect();
    sorted_indices.sort_by_key(|&i| jobs[i].id);

    // 1. Canonicalize explicit `retried_from_job_id` links into a strict 1-to-1 linear graph
    //    (if legacy DB rows ever had multiple explicit successors for one predecessor, the
    //    earliest explicit successor owns the edge and the conflicting link is dropped).
    let mut succ: HashMap<i64, (i64, &'static str)> = HashMap::new();
    let mut pred: HashMap<i64, i64> = HashMap::new();
    for &b_idx in &sorted_indices {
        let b_id = jobs[b_idx].id;
        if let Some(&a_id) = raw_explicit_pred.get(&b_id) {
            if id_to_idx.contains_key(&a_id) {
                if !succ.contains_key(&a_id) && !pred.contains_key(&b_id) {
                    succ.insert(a_id, (b_id, "explicit"));
                    pred.insert(b_id, a_id);
                }
            } else {
                // External predecessor outside a standalone unit-test slice: reserve B's pred slot
                // so inference never steals B.
                pred.insert(b_id, a_id);
            }
        }
    }

    // Precompute normalized keys and strict RFC3339 timestamps (Review #77 N1: never fall back
    // to lexical comparison; malformed non-empty finished_at or started_at declines inference).
    let norm_keys: Vec<String> = jobs
        .iter()
        .map(|j| normalize_job_retry_key(&j.name))
        .collect();
    let started_ts: Vec<Option<DateTime<Utc>>> = jobs
        .iter()
        .map(|j| parse_rfc3339_utc(&j.started_at))
        .collect();
    let finished_or_started_ts: Vec<Option<DateTime<Utc>>> = jobs
        .iter()
        .enumerate()
        .map(|(i, j)| {
            match j
                .finished_at
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                Some(fin) => parse_rfc3339_utc(fin),
                None => started_ts[i],
            }
        })
        .collect();

    // 2. Strict 1-to-1 deterministic inference with ambiguous-inference refusal (Review #77 I1):
    //    Collect each eligible un-superseded failed/stopped job A's earliest matching candidate B,
    //    then bind A -> B ONLY when B is unambiguously claimed by a single A.
    let mut candidates_for_b: HashMap<i64, Vec<i64>> = HashMap::new();
    for (pos_a, &a_idx) in sorted_indices.iter().enumerate() {
        let a = &jobs[a_idx];
        if !matches!(a.status.as_str(), "failed" | "stopped") {
            continue;
        }
        if succ.contains_key(&a.id) {
            continue;
        }
        let key_a = &norm_keys[a_idx];
        if key_a.is_empty() {
            continue;
        }
        let Some(a_ref_ts) = finished_or_started_ts[a_idx] else {
            continue;
        };
        let a_wd = a.workdir.trim();

        for &b_idx in &sorted_indices[pos_a + 1..] {
            let b = &jobs[b_idx];
            if b.id <= a.id {
                continue;
            }
            if pred.contains_key(&b.id) {
                continue;
            }
            if a.peer_id != b.peer_id {
                continue;
            }
            if a_wd != b.workdir.trim() {
                continue;
            }
            if norm_keys[b_idx] != *key_a {
                continue;
            }
            let Some(b_start_ts) = started_ts[b_idx] else {
                continue;
            };
            if b_start_ts < a_ref_ts
                || (b_start_ts - a_ref_ts) > chrono::Duration::hours(MAX_INFER_WINDOW_HOURS)
            {
                continue;
            }
            candidates_for_b.entry(b.id).or_default().push(a.id);
            break;
        }
    }

    for (b_id, a_ids) in candidates_for_b {
        if a_ids.len() == 1 {
            let a_id = a_ids[0];
            if !succ.contains_key(&a_id) && !pred.contains_key(&b_id) {
                succ.insert(a_id, (b_id, "inferred"));
                pred.insert(b_id, a_id);
            }
        }
        // If a_ids.len() > 1: ambiguous — multiple un-superseded failures compete for the same
        // earliest successor B; decline inference for all of them so none are falsely quieted.
    }

    // 3. Populate strict 1-to-1 fields, chain heads (with cycle protection), and effective_state.
    for j in jobs.iter_mut() {
        j.retried_from_job_id = pred.get(&j.id).copied();
        if let Some(&(next_id, src)) = succ.get(&j.id) {
            let mut visited = HashSet::new();
            visited.insert(j.id);
            let mut cur = next_id;
            let mut hops = 0usize;
            while hops < MAX_CHAIN_HOPS {
                if !visited.insert(cur) {
                    break;
                }
                if let Some(&(nxt, _)) = succ.get(&cur) {
                    if !visited.contains(&nxt) {
                        cur = nxt;
                        hops += 1;
                        continue;
                    }
                }
                break;
            }
            j.superseded_by_job_id = Some(next_id);
            j.retry_link_source = Some(src.to_string());
            j.latest_job_id = Some(cur);
            j.latest_job_status = id_to_status.get(&cur).cloned();
        }
        j.effective_state = if matches!(j.status.as_str(), "failed" | "stopped")
            && j.superseded_by_job_id.is_some()
        {
            "retried".to_string()
        } else {
            j.status.clone()
        };
    }
}

fn expand_explicit_chains_from_db(
    conn: &Connection,
    universe: &mut HashMap<i64, JobRecord>,
    seen: &mut HashSet<i64>,
    explicit_added: &mut usize,
) {
    const MAX_EXPLICIT_EXPANSION: usize = 256;
    let mut frontier: VecDeque<i64> = universe
        .keys()
        .copied()
        .filter(|id| !seen.contains(id))
        .collect();

    let get_sql = format!("SELECT {JOB_SELECT_COLS} FROM jobs WHERE id = ?1");
    let fwd_sql = format!(
        "SELECT {JOB_SELECT_COLS} FROM jobs WHERE retried_from_job_id = ?1 ORDER BY id ASC LIMIT 8"
    );

    while let Some(cid) = frontier.pop_front() {
        if !seen.insert(cid) || *explicit_added >= MAX_EXPLICIT_EXPANSION {
            continue;
        }
        // Backward explicit edge
        let prev_opt = universe.get(&cid).and_then(|j| j.retried_from_job_id);
        if let Some(pid) = prev_opt {
            if pid > 0 && !universe.contains_key(&pid) && *explicit_added < MAX_EXPLICIT_EXPANSION {
                if let Ok(Some(prev_job)) =
                    conn.query_row(&get_sql, params![pid], map_job).optional()
                {
                    universe.insert(prev_job.id, prev_job);
                    frontier.push_back(pid);
                    *explicit_added += 1;
                }
            }
        }
        // Forward explicit edges (indexed via idx_jobs_retried_from)
        if let Ok(mut stmt) = conn.prepare(&fwd_sql) {
            if let Ok(rows) = stmt.query_map(params![cid], map_job) {
                for child in rows.flatten() {
                    if !universe.contains_key(&child.id)
                        && *explicit_added < MAX_EXPLICIT_EXPANSION
                    {
                        let ch_id = child.id;
                        universe.insert(ch_id, child);
                        frontier.push_back(ch_id);
                        *explicit_added += 1;
                    }
                }
            }
        }
    }
}

/// Shared DB-backed retry-chain enricher used by `/api/snapshot`, `/api/peer`, AND `/api/job`
/// (Review #77 I2 + Review #79 I1):
/// Runs a bounded fixed-point loop (up to 8 rounds, 256 explicit relatives, 200 recent jobs per
/// `(peer_id, workdir)` scope, 2048 total pooled jobs) alternating:
/// 1. Expanding explicit relatives backward & forward from SQLite (`idx_jobs_retried_from`),
///    independent of display caps or peer filters.
/// 2. Loading sibling jobs for every newly discovered `(peer_id, workdir)` scope not yet loaded.
/// Stops as soon as a round discovers no new job IDs so mixed `inferred -> explicit -> inferred`
/// cross-scope chains resolve identically across `/api/snapshot`, `/api/peer`, and `/api/job`.
pub fn enrich_jobs_from_db(conn: &Connection, displayed: &mut [JobRecord]) {
    const MAX_FIXED_POINT_ROUNDS: usize = 8;
    const MAX_UNIVERSE_JOBS: usize = 2048;

    if displayed.is_empty() {
        return;
    }
    let mut universe: HashMap<i64, JobRecord> = HashMap::with_capacity(displayed.len() * 2);
    for j in displayed.iter() {
        universe.insert(j.id, j.clone());
    }

    let sql_some = format!(
        "SELECT {JOB_SELECT_COLS} FROM jobs
         WHERE peer_id = ?1 AND workdir = ?2
         ORDER BY id DESC LIMIT 200"
    );
    let sql_none = format!(
        "SELECT {JOB_SELECT_COLS} FROM jobs
         WHERE peer_id IS NULL AND workdir = ?1
         ORDER BY id DESC LIMIT 200"
    );

    let mut loaded_scopes: HashSet<(Option<String>, String)> = HashSet::new();
    let mut expanded_explicit_ids: HashSet<i64> = HashSet::new();
    let mut explicit_added = 0usize;

    for _round in 0..MAX_FIXED_POINT_ROUNDS {
        let before_len = universe.len();

        // Step 1: expand explicit relatives (backward & forward) for any newly discovered job IDs.
        expand_explicit_chains_from_db(
            conn,
            &mut universe,
            &mut expanded_explicit_ids,
            &mut explicit_added,
        );

        // Step 2: load sibling jobs for any `(peer_id, workdir)` scope not yet in `loaded_scopes`.
        let pending_scopes: Vec<(Option<String>, String)> = universe
            .values()
            .map(|j| (j.peer_id.clone(), j.workdir.clone()))
            .filter(|sc| !loaded_scopes.contains(sc))
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();

        for (peer_opt, workdir) in pending_scopes {
            if universe.len() >= MAX_UNIVERSE_JOBS {
                break;
            }
            loaded_scopes.insert((peer_opt.clone(), workdir.clone()));
            match peer_opt {
                Some(peer) => {
                    if let Ok(mut stmt) = conn.prepare(&sql_some) {
                        if let Ok(rows) = stmt.query_map(params![peer, workdir], map_job) {
                            for row in rows.flatten() {
                                if universe.len() >= MAX_UNIVERSE_JOBS {
                                    break;
                                }
                                universe.entry(row.id).or_insert(row);
                            }
                        }
                    }
                }
                None => {
                    if let Ok(mut stmt) = conn.prepare(&sql_none) {
                        if let Ok(rows) = stmt.query_map(params![workdir], map_job) {
                            for row in rows.flatten() {
                                if universe.len() >= MAX_UNIVERSE_JOBS {
                                    break;
                                }
                                universe.entry(row.id).or_insert(row);
                            }
                        }
                    }
                }
            }
        }

        if universe.len() == before_len || universe.len() >= MAX_UNIVERSE_JOBS {
            break;
        }
    }

    let mut all_vec: Vec<JobRecord> = universe.into_values().collect();
    enrich_job_retry_chains(&mut all_vec);
    let enriched_map: HashMap<i64, JobRecord> = all_vec.into_iter().map(|j| (j.id, j)).collect();
    for j in displayed.iter_mut() {
        if let Some(en) = enriched_map.get(&j.id) {
            j.retried_from_job_id = en.retried_from_job_id;
            j.superseded_by_job_id = en.superseded_by_job_id;
            j.latest_job_id = en.latest_job_id;
            j.latest_job_status = en.latest_job_status.clone();
            j.retry_link_source = en.retry_link_source.clone();
            j.effective_state = en.effective_state.clone();
        }
    }
}

/// Enrich a single `JobRecord` (e.g., `GET /api/job?id=<id>`) using the shared DB-backed enricher.
pub fn enrich_single_job(conn: &Connection, job: &mut JobRecord) {
    enrich_jobs_from_db(conn, std::slice::from_mut(job));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durable_lease_wait_default_override_and_bounds() {
        let locks = vec!["build".to_string()];
        assert_eq!(durable_lease_wait(&locks, None).unwrap(), Some(86400));
        assert_eq!(durable_lease_wait(&locks, Some(0)).unwrap(), Some(0));
        assert_eq!(durable_lease_wait(&locks, Some(7200)).unwrap(), Some(7200));
        assert_eq!(durable_lease_wait(&locks, Some(172800)).unwrap(), Some(172800));
        assert_eq!(
            durable_lease_wait(&locks, Some(MAX_DURABLE_LEASE_WAIT_SECS)).unwrap(),
            Some(MAX_DURABLE_LEASE_WAIT_SECS)
        );
        assert!(durable_lease_wait(&locks, Some(MAX_DURABLE_LEASE_WAIT_SECS + 1)).is_err());
        assert!(durable_lease_wait(&locks, Some(u64::MAX)).is_err());
        assert_eq!(durable_lease_wait(&[], None).unwrap(), None);
        assert!(durable_lease_wait(&[], Some(0)).is_err());
    }

    #[test]
    fn remote_exit_receipt_requires_exact_job_and_generation() {
        let unit = "peerswarm-p-job-r1-0123456789abcdef0123456789abcdef.service";
        let old = "peerswarm-p-job-20261209-060926.service";
        let good = format!("peerswarm-exit-v1 541 {unit} 0\n");
        assert_eq!(parse_remote_exit_receipt(&good, 541, unit), Some(0));
        assert_eq!(parse_remote_exit_receipt(&good, 542, unit), None);
        assert_eq!(parse_remote_exit_receipt(&good, 541, "peerswarm-p-job-r1-11111111111111111111111111111111.service"), None);
        for raw in ["0", "", "peerswarm-exit-v1 541", "137", "junk"] {
            assert_eq!(parse_remote_exit_receipt(raw, 541, unit), None);
        }
        for code in [-1, 256] {
            assert_eq!(parse_remote_exit_receipt(&format!("peerswarm-exit-v1 541 {unit} {code}"), 541, unit), None);
        }
        assert_eq!(parse_remote_exit_receipt(&format!("peerswarm-exit-v1 541 {unit} 17"), 541, unit), Some(17));
        assert_eq!(parse_remote_exit_receipt("0\n", 541, old), Some(0));
        assert_eq!(parse_remote_exit_receipt("143\n", 541, old), Some(143));
        assert_eq!(parse_remote_exit_receipt(&good, 541, old), None);
    }

    #[test]
    fn remote_completion_code_never_infers_success_from_launcher() {
        for state in ["not-found", "inactive", "failed"] {
            for observed in [None, Some(0), Some(17), Some(255)] {
                assert_ne!(remote_completion_code(None, observed, state), 0);
                assert_eq!(remote_completion_code(Some(0), observed, state), 0);
                assert_eq!(remote_completion_code(Some(17), observed, state), 17);
            }
        }
        assert_eq!(remote_completion_code(None, Some(1), "not-found"), 1);
        assert_eq!(remote_completion_code(None, Some(0), "not-found"), 137);
    }

    /// #528 (SQLite audit finding 4): the UNION ALL query returns exactly the rows, in exactly the order, of the
    /// single-scan query it replaced, for every filter combination.
    #[test]
    fn list_jobs_raw_union_matches_the_old_single_scan_query() {
        let tmp = tempfile::tempdir().unwrap();
        let conn = crate::db::open_db(&tmp.path().join("jobs.db")).unwrap();
        let statuses = ["running", "staging", "dispatching", "succeeded", "failed", "queued", "stopped", "lost"];
        for id in 1..=420i64 {
            // Live jobs are rare and spread out, like on a real swarm; a few are very old.
            let status = if id % 37 == 0 || id < 4 { statuses[(id % 3) as usize] } else { statuses[3 + (id % 5) as usize] };
            let peer = ["agy", "claude", "codex"][(id % 3) as usize];
            let host = ["local", "maxq", "kakapo", "dodo"][(id % 4) as usize];
            conn.execute(
                "INSERT INTO jobs (id, name, unit_name, host, peer_id, workdir, locks_json, command, log_path, exit_file, status, started_at)
                 VALUES (?1, 'j', ?2, ?3, ?4, '.', '[]', 'true', 'l', 'e', ?5, '2026-12-01T00:00:00Z')",
                params![id, format!("u-{id}"), host, peer, status],
            )
            .unwrap();
        }
        let old = |include_finished: bool, peer: Option<&str>, host: Option<&str>| -> Vec<(i64, String)> {
            let mut clauses = Vec::new();
            let mut vals: Vec<rusqlite::types::Value> = Vec::new();
            if !include_finished {
                clauses.push("status IN ('running', 'staging', 'dispatching')".to_string());
            }
            if let Some(p) = peer {
                clauses.push(format!("peer_id = ?{}", vals.len() + 1));
                vals.push(rusqlite::types::Value::Text(p.to_string()));
            }
            if let Some(h) = host {
                clauses.push(format!("host = ?{}", vals.len() + 1));
                vals.push(rusqlite::types::Value::Text(h.to_string()));
            }
            let where_sql = if clauses.is_empty() { String::new() } else { format!("WHERE {}", clauses.join(" AND ")) };
            let sql = format!(
                "SELECT id, status FROM jobs {where_sql}
                 ORDER BY CASE WHEN status IN ('running', 'staging', 'dispatching') THEN 0 ELSE 1 END, id DESC
                 LIMIT 100"
            );
            let mut stmt = conn.prepare(&sql).unwrap();
            let rows = stmt.query_map(rusqlite::params_from_iter(vals), |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
            rows.map(|r| r.unwrap()).collect()
        };
        let mut checked = 0;
        for include_finished in [true, false] {
            for peer in [None, Some("agy"), Some("nobody")] {
                for host in [None, Some("maxq")] {
                    let want = old(include_finished, peer, host);
                    let got: Vec<(i64, String)> = list_jobs_raw(&conn, include_finished, peer, host)
                        .unwrap()
                        .into_iter()
                        .map(|j| (j.id, j.status))
                        .collect();
                    assert_eq!(got, want, "include_finished={include_finished} peer={peer:?} host={host:?}");
                    checked += want.len();
                }
            }
        }
        assert!(checked > 300, "the fixture must exercise the 100-row limit");
    }

    /// #543 (review #1495 finding 5): a live-only list never runs the finished-jobs arm, whose filter would combine
    /// the live filter with its negation; the rows are still those of the old query (see the test above).
    #[test]
    fn live_only_job_list_skips_the_finished_arm() {
        let live = vec!["status IN ('running', 'staging', 'dispatching')".to_string()];
        let sql = list_jobs_raw_sql(&live, false);
        assert!(!sql.contains("UNION ALL") && !sql.contains("CASE WHEN"), "{sql}");
        assert_eq!(sql.matches("LIMIT 100").count(), 1, "{sql}");
        let all = list_jobs_raw_sql(&[], true);
        assert!(all.contains("UNION ALL") && all.contains("CASE WHEN"), "{all}");
    }

    #[test]
    fn deleted_current_executable_resolves_to_stable_runner_path() {
        use std::os::unix::fs::PermissionsExt;
        let tmp = tempfile::tempdir().unwrap();
        let plain = tmp.path().join("peer's warm");
        std::fs::write(&plain, "#!/bin/sh\nexit 0\n").unwrap();
        std::fs::set_permissions(&plain, std::fs::Permissions::from_mode(0o755)).unwrap();
        let deleted = PathBuf::from(format!("{} (deleted)", plain.display()));
        let resolve = |path| resolve_peerswarm_exe_from(None, Ok(path), tmp.path().as_os_str(), tmp.path());
        let stable = resolve(deleted.clone()).unwrap();
        assert_eq!(stable, plain.to_str().unwrap());
        assert_eq!(resolve(plain.clone()).unwrap(), stable);
        // The exact string used in generated resource/finish invocations is
        // shell-quoted once and has no kernel marker.
        let invocation = format!("{} job _finish 1 --exit-code 0", shell_quote(&stable));
        assert!(!invocation.contains(" (deleted)"));
        assert_eq!(invocation, format!("{} job _finish 1 --exit-code 0", shell_quote(plain.to_str().unwrap())));
        std::fs::set_permissions(&plain, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(resolve(deleted.clone()).unwrap_err().to_string().contains("not an executable"));
        let missing = tmp.path().join("missing (deleted)");
        assert!(resolve(missing).unwrap_err().to_string().contains("unavailable"));
    }

    #[test]
    fn peerswarm_executable_override_and_path_fallback_are_validated() {
        use std::os::unix::fs::PermissionsExt;
        let tmp = tempfile::tempdir().unwrap();
        let binary = tmp.path().join("peerswarm");
        std::fs::write(&binary, "#!/bin/sh\nexit 0\n").unwrap();
        std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o755)).unwrap();
        let resolve = |explicit| resolve_peerswarm_exe_from(explicit,
            Err(std::io::Error::new(std::io::ErrorKind::NotFound, "fake current_exe error")),
            tmp.path().as_os_str(), tmp.path());
        assert_eq!(resolve(None).unwrap(), binary.to_str().unwrap());
        assert_eq!(resolve(Some("peerswarm")).unwrap(), binary.to_str().unwrap());
        assert_eq!(Path::new(&resolve(Some("./peerswarm")).unwrap()), binary);
        assert!(resolve(Some("./missing")).is_err()); // never fall back on explicit failure
        assert!(resolve(Some("missing")).is_err());
        assert!(resolve(Some(tmp.path().to_str().unwrap())).is_err()); // directory isn't executable file
    }

    #[test]
    fn local_hardware_cleanup_alert_names_only_held_fences_and_requires_manual_proof() {
        let tmp = tempfile::tempdir().unwrap();
        let conn = crate::db::open_db(&tmp.path().join("cleanup-alert.db")).unwrap();
        for id in [1, 2] {
            conn.execute(
                "INSERT INTO jobs (id, name, unit_name, workdir, command, log_path,
                    exit_file, started_at, exec_mode)
                 VALUES (?1, 'fixture', 'unit-' || ?1, '.', 'true', 'log', 'exit',
                         CURRENT_TIMESTAMP, 'local')",
                [id],
            ).unwrap();
        }
        for (seq, job, state, fenced_job_id) in [
            (42, 1, "held", Some(1)),
            (17, 1, "held", Some(1)),
            (43, 1, "held", None),
            (44, 1, "released", Some(1)),
            (45, 1, "queued", Some(1)),
            (46, 2, "held", Some(2)),
        ] {
            conn.execute(
                "INSERT INTO resource_tickets (seq, job_id, resources_json, state,
                    pid, pid_start_ticks, fenced_job_id, created_at)
                 VALUES (?1, ?2, '[\"gpu0\"]', ?3, 1, 1, ?4, CURRENT_TIMESTAMP)",
                params![seq, job, state, fenced_job_id],
            ).unwrap();
        }
        // Message construction is strictly read-only, even if the DB permits writes elsewhere.
        conn.execute_batch("PRAGMA query_only=ON").unwrap();
        let warning = local_hardware_cleanup_message(&conn, 1).unwrap().unwrap();
        let alert = local_hardware_cleanup_alert(&conn, 1, 1);
        assert_eq!(alert, warning);
        assert!(alert.contains("Hardware ticket(s) #17, #42 are still held and fenced to local job #1"));
        assert!(alert.contains("No automatic local-job fence reconciler will release these tickets"));
        assert!(alert.contains("manually verify the job and local supervisor have ended and no job-owned containers or GPU processes remain on any host"));
        assert!(alert.contains("Re-check that each ticket is still held, owned by and fenced to this job"));
        assert!(alert.contains("Only after verification and explicit release authorization"));
        assert_eq!(
            alert.lines().skip(1).collect::<Vec<_>>(),
            ["  peerswarm resource release 17 --force", "  peerswarm resource release 42 --force"],
        );
        // Parse only, never execute: the sequence is a positional CLI argument.
        use clap::Parser;
        for (line, expected_seq) in alert.lines().skip(1).zip([17, 42]) {
            let parsed = crate::cli::Cli::try_parse_from(line.split_ascii_whitespace()).unwrap();
            assert!(matches!(parsed.command,
                crate::cli::Commands::Resource {
                    cmd: crate::cli::ResourceCmd::Release { seq, force: true }
                } if seq == expected_seq));
        }
    }

    #[test]
    fn local_hardware_cleanup_alert_never_guesses_missing_ticket_sequences() {
        let tmp = tempfile::tempdir().unwrap();
        let conn = crate::db::open_db(&tmp.path().join("cleanup-alert.db")).unwrap();
        assert!(local_hardware_cleanup_message(&conn, 1).unwrap().is_none());
        let absent = local_hardware_cleanup_alert(&conn, 1, 1);
        assert!(absent.contains("none are held in the current fence snapshot"));
        assert!(absent.contains("this alert is not release authorization"));
        assert!(!absent.contains("--force"));

        let missing_table = Connection::open_in_memory().unwrap();
        let failed_read = local_hardware_cleanup_alert(&missing_table, 1, 1);
        assert!(failed_read.contains("the current ticket sequences could not be read"));
        assert!(failed_read.contains("do not release any ticket based on this alert alone"));
        assert!(!failed_read.contains("--force"));
    }

    #[test]
    fn local_stop_retains_only_own_hardware_allocations() {
        let tmp = tempfile::tempdir().unwrap();
        let mut conn = crate::db::open_db(&tmp.path().join("stop.db")).unwrap();
        for id in [1, 2] {
            conn.execute(
                "INSERT INTO jobs (id, name, unit_name, workdir, command, log_path,
                    exit_file, started_at, exec_mode)
                 VALUES (?1, 'fixture', 'unit-' || ?1, '.', 'true', 'log', 'exit',
                         CURRENT_TIMESTAMP, 'local')",
                [id],
            ).unwrap();
        }
        for (seq, job, lock, state) in [
            (1, 1, "gpu0", "held"),
            (2, 1, "build", "held"),
            (3, 1, "sparks", "queued"),
            (4, 2, "gpu1", "held"),
            (5, 1, "kakapo-gpu", "held"),
            (6, 1, "export-mem", "held"),
            (7, 1, "cassowary-gpu", "queued"),
            (8, 1, "export-mem", "queued"),
            (9, 1, "cpu-gate", "queued"),
        ] {
            conn.execute(
                "INSERT INTO resource_tickets (seq, job_id, resources_json, state,
                    pid, pid_start_ticks, release_by_epoch, created_at)
                 VALUES (?1, ?2, ?3, ?4, 1, 1, 100.0, CURRENT_TIMESTAMP)",
                params![seq, job, serde_json::json!([lock]).to_string(), state],
            ).unwrap();
            if state == "held" {
                conn.execute(
                    "INSERT INTO resource_allocations (ticket_seq, resource, slot_index)
                     VALUES (?1, ?2, 0)", params![seq, lock],
                ).unwrap();
            }
        }
        {
            let tx = ImmediateTx::begin(&conn).unwrap();
            conn.execute("UPDATE jobs SET cancel_requested = 1 WHERE id = 1", []).unwrap();
            assert_eq!(retain_local_hardware_on_stop(&conn, 1).unwrap(), 3);
            tx.commit().unwrap();
        }
        let ticket = |seq| conn.query_row(
            "SELECT state, fenced_job_id, release_by_epoch FROM resource_tickets WHERE seq = ?1",
            [seq],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<i64>>(1)?,
                    r.get::<_, Option<f64>>(2)?)),
        ).unwrap();
        assert_eq!(ticket(1), ("held".into(), Some(1), None));
        assert_eq!(ticket(2), ("held".into(), None, Some(100.0)));
        assert_eq!(ticket(3), ("released".into(), None, None));
        assert_eq!(ticket(4), ("held".into(), None, Some(100.0)));
        assert_eq!(ticket(5), ("held".into(), Some(1), None));
        assert_eq!(ticket(6), ("held".into(), Some(1), None));
        assert_eq!(ticket(7), ("released".into(), None, None));
        assert_eq!(ticket(8), ("released".into(), None, None));
        assert_eq!(ticket(9), ("queued".into(), None, Some(100.0)));
        warn_local_hardware_cleanup(&conn, &get_job(&conn, 1).unwrap()).unwrap();
        let alerts: i64 = conn.query_row(
            "SELECT COUNT(*) FROM events WHERE kind = 'resource.cleanup_pending'", [],
            |r| r.get(0),
        ).unwrap();
        assert_eq!(alerts, 1);
        resource::release_ticket(&mut conn, 1).unwrap();
        let allocated: i64 = conn.query_row(
            "SELECT COUNT(*) FROM resource_allocations WHERE ticket_seq = 1", [],
            |r| r.get(0),
        ).unwrap();
        assert_eq!(allocated, 1);

        // A terminal stop is a successful idempotent read, not a false cleanup claim.
        // This branch never invokes a process or systemd.
        std::fs::write(tmp.path().join("peerswarm.toml"),
            "[project]\nname=\"fixture\"\nmaster=\"agy\"\n[peers.agy]\ncli=\"agy\"\nvendor=\"google\"\nmodel=\"m\"\n").unwrap();
        let ws = Workspace::load_from_root(tmp.path().to_path_buf()).unwrap();
        conn.execute("UPDATE jobs SET status = 'stopped' WHERE id = 1", []).unwrap();
        assert_eq!(stop_job(&ws, &conn, "1").unwrap().status, "stopped");
        assert_eq!(stop_job(&ws, &conn, "1").unwrap().status, "stopped");
        let still_held: i64 = conn.query_row(
            "SELECT COUNT(*) FROM resource_tickets WHERE seq=1 AND state='held' AND fenced_job_id=1",
            [], |r| r.get(0),
        ).unwrap();
        assert_eq!(still_held, 1);
    }

    fn mk_job(
        id: i64,
        name: &str,
        peer: Option<&str>,
        workdir: &str,
        status: &str,
        started_at: &str,
        finished_at: Option<&str>,
        retried_from: Option<i64>,
    ) -> JobRecord {
        JobRecord {
            id,
            name: name.to_string(),
            unit_name: format!("unit-{id}.service"),
            host: "local".to_string(),
            peer_id: peer.map(str::to_string),
            item_id: None,
            workdir: workdir.to_string(),
            locks_json: "[]".to_string(),
            command: "echo ok".to_string(),
            brief_path: None,
            log_path: format!("/tmp/j{id}.log"),
            exit_file: format!("/tmp/j{id}.exit"),
            effective_state: status.to_string(),
            status: status.to_string(),
            exit_code: None,
            pid: None,
            pid_start_ticks: None,
            notify_master: false,
            started_at: started_at.to_string(),
            finished_at: finished_at.map(str::to_string),
            last_checked_at: None,
            exec_mode: "local".to_string(),
            ticket_seq: None,
            remote_phase: None,
            cancel_requested: false,
            terminate_requested: false,
            launcher_pid: None,
            launcher_pid_start_ticks: None,
            remote_units_dir: None,
            retried_from_job_id: retried_from,
            superseded_by_job_id: None,
            latest_job_id: None,
            latest_job_status: None,
            retry_link_source: None,
        }
    }

    #[test]
    fn managed_remote_stop_budgets_reserve_cleanup_within_existing_grace() {
        assert_eq!(managed_remote_stop_budget(70), 60);
        assert_eq!(managed_remote_hook_budget(60), 25);
        assert_eq!(managed_remote_stop_budget(70) - managed_remote_hook_budget(60), 35);
        for grace in 2..=180 {
            let total = managed_remote_stop_budget(grace);
            let hook = managed_remote_hook_budget(total);
            assert!(total < grace, "grace={grace}");
            assert!(hook == 0 || (3..=25).contains(&hook));
            assert!(total > hook);
            if hook > 0 {
                assert!(total - hook >= 5);
            }
        }
        assert_eq!(managed_remote_hook_budget(managed_remote_stop_budget(2)), 0);
        assert_eq!(managed_remote_stop_budget(1), 1);
        assert_eq!(managed_remote_hook_budget(1), 0);
    }

    #[test]
    fn ephemeral_cleanup_job_ended_requires_terminal_and_authoritative_quiescence() {
        let mut job = mk_job(99, "fixture", None, ".", "running", "", None, None);
        let deadline = Instant::now() + Duration::from_secs(4);
        // Actual public entrypoint exits before any live probe for a nonterminal
        // job, or a confirmed live PID/launcher even if registry is terminal.
        assert!(!ephemeral_cleanup_job_ended(&job, deadline));
        job.status = "failed".into();
        let (pid, ticks) = current_pid_and_ticks();
        job.pid = Some(pid);
        job.pid_start_ticks = Some(ticks);
        assert!(!ephemeral_cleanup_job_ended(&job, deadline));
        job.pid = None;
        job.pid_start_ticks = None;
        job.launcher_pid = Some(pid);
        job.launcher_pid_start_ticks = Some(ticks);
        assert!(!ephemeral_cleanup_job_ended(&job, deadline));
        job.launcher_pid = None;
        job.launcher_pid_start_ticks = None;
        for (state, expected) in [
            (LocalUnitState::Active { pid: None }, false),
            (LocalUnitState::Unknown, false),
            (LocalUnitState::NotFound, true),
            (LocalUnitState::Failed { code: None }, true),
            (LocalUnitState::Inactive { code: Some(0) }, true),
        ] {
            assert_eq!(ephemeral_cleanup_job_ended_with(
                &job, deadline, |_| false,
                |unit, d| { assert_eq!(unit, job.unit_name); assert_eq!(d, Some(deadline)); state },
                |_, _, _| panic!("local job must never probe remote"),
            ), expected);
        }
        job.host = "fixture-host".into();
        job.exec_mode = "remote_supervised".into();
        job.remote_phase = Some("reconciling".into());
        assert!(!ephemeral_cleanup_job_ended_with(
            &job, deadline, |_| false, |_, _| panic!("remote"),
            |_, _, _| panic!("not terminal phase"),
        ));
        job.remote_phase = Some("terminal".into());
        for mode in ["remote_supervised", "remote_direct"] {
            job.exec_mode = mode.into();
            for (verdict, expected) in [
                (RemoteUnitCheck::ConfirmedEnded { active_state: "inactive".into() }, true),
                (RemoteUnitCheck::StillActive { active_state: "deactivating".into() }, false),
                (RemoteUnitCheck::Unknown { reason: "fixture unreachable".into() }, false),
            ] {
                assert_eq!(ephemeral_cleanup_job_ended_with(
                    &job, deadline, |_| false, |_, _| panic!("remote"),
                    |host, unit, d| { assert_eq!(host, job.host); assert_eq!(unit, job.unit_name); assert_eq!(d, deadline); verdict },
                ), expected);
            }
        }
        job.exec_mode = "colab".into();
        assert!(!ephemeral_cleanup_job_ended_with(
            &job, deadline, |_| false,
            |_, _| panic!("colab must not probe"), |_, _, _| panic!("colab must not probe"),
        ));
    }

    #[test]
    fn test_normalize_job_retry_key_strict_explicit_markers_only() {
        // Positive cases: explicit trailing retry markers strip cleanly
        assert_eq!(
            normalize_job_retry_key("k3-sm120-row-curves-r2"),
            "k3-sm120-row-curves"
        );
        assert_eq!(normalize_job_retry_key("kv-k1b-gate-r2"), "kv-k1b-gate");
        assert_eq!(normalize_job_retry_key("foo-retry"), "foo");
        assert_eq!(normalize_job_retry_key("foo-retry3"), "foo");
        assert_eq!(normalize_job_retry_key("foo-try2"), "foo");
        assert_eq!(normalize_job_retry_key("foo-attempt4"), "foo");
        assert_eq!(normalize_job_retry_key("foo-R2-RETRY"), "foo");

        // Negative cases: distinct steps, full variants, bare digits, and hardware/role tokens MUST NOT collapse!
        assert_ne!(
            normalize_job_retry_key("suite-p2-step1"),
            normalize_job_retry_key("suite-p2-step2")
        );
        assert_ne!(
            normalize_job_retry_key("duel1-a-r2-step1"),
            normalize_job_retry_key("duel1-a-r2-step2")
        );
        assert_ne!(
            normalize_job_retry_key("kv-gate-full2"),
            normalize_job_retry_key("kv-gate-full3")
        );
        assert_ne!(
            normalize_job_retry_key("foo-1"),
            normalize_job_retry_key("foo-2")
        );
        assert_ne!(
            normalize_job_retry_key("foo-sm120"),
            normalize_job_retry_key("foo-sm121")
        );
        assert_ne!(
            normalize_job_retry_key("foo-maxq"),
            normalize_job_retry_key("foo-kakapo")
        );
        assert_ne!(
            normalize_job_retry_key("foo-maxq"),
            normalize_job_retry_key("foo-cassowary")
        );
        assert_ne!(
            normalize_job_retry_key("foo-gpu0"),
            normalize_job_retry_key("foo-gpu1")
        );
        assert_ne!(
            normalize_job_retry_key("foo-base"),
            normalize_job_retry_key("foo-final")
        );
        assert_eq!(normalize_job_retry_key("r2"), "r2");
    }

    #[test]
    fn test_enrich_job_retry_chains_multihop_and_negative_cases() {
        let mut jobs = vec![
            // 3-hop chain: #389 (failed) -> #395 (failed) -> #406 (succeeded)
            mk_job(
                389,
                "k3-sm120-row-curves",
                Some("claude"),
                "/wt/k3",
                "failed",
                "2026-11-30T01:00:00Z",
                Some("2026-11-30T01:05:00Z"),
                None,
            ),
            mk_job(
                395,
                "k3-sm120-row-curves-r2",
                Some("claude"),
                "/wt/k3",
                "failed",
                "2026-11-30T01:10:00Z",
                Some("2026-11-30T01:15:00Z"),
                None,
            ),
            mk_job(
                406,
                "k3-sm120-row-curves-r2",
                Some("claude"),
                "/wt/k3",
                "succeeded",
                "2026-11-30T01:20:00Z",
                Some("2026-11-30T01:30:00Z"),
                None,
            ),
            // Failed retry terminal head stays failed (never hidden!)
            mk_job(
                410,
                "kv-k1b-gate-r2",
                Some("codex"),
                "/wt/kv",
                "stopped",
                "2026-11-30T02:00:00Z",
                Some("2026-11-30T02:05:00Z"),
                None,
            ),
            mk_job(
                411,
                "kv-k1b-gate-r2",
                Some("codex"),
                "/wt/kv",
                "failed",
                "2026-11-30T02:06:00Z",
                Some("2026-11-30T02:10:00Z"),
                None,
            ),
            // NEGATIVE 1: distinct step names MUST NOT link
            mk_job(
                501,
                "suite-p2-step1",
                Some("claude"),
                "/wt/suite",
                "failed",
                "2026-11-30T03:00:00Z",
                Some("2026-11-30T03:05:00Z"),
                None,
            ),
            mk_job(
                502,
                "suite-p2-step2",
                Some("claude"),
                "/wt/suite",
                "running",
                "2026-11-30T03:06:00Z",
                None,
                None,
            ),
            // NEGATIVE 2: different host suffixes MUST NOT link
            mk_job(
                510,
                "bench-maxq",
                Some("claude"),
                "/wt/bench",
                "failed",
                "2026-11-30T03:00:00Z",
                Some("2026-11-30T03:05:00Z"),
                None,
            ),
            mk_job(
                511,
                "bench-kakapo",
                Some("claude"),
                "/wt/bench",
                "succeeded",
                "2026-11-30T03:06:00Z",
                Some("2026-11-30T03:10:00Z"),
                None,
            ),
            // NEGATIVE 3: different workdir MUST NOT link
            mk_job(
                520,
                "gate-check",
                Some("claude"),
                "/wt/branch-a",
                "failed",
                "2026-11-30T03:00:00Z",
                Some("2026-11-30T03:05:00Z"),
                None,
            ),
            mk_job(
                521,
                "gate-check",
                Some("claude"),
                "/wt/branch-b",
                "succeeded",
                "2026-11-30T03:06:00Z",
                Some("2026-11-30T03:10:00Z"),
                None,
            ),
            // NEGATIVE 4: B started BEFORE A finished (concurrent overlap) MUST NOT link
            mk_job(
                530,
                "overlap-job",
                Some("claude"),
                "/wt/ov",
                "failed",
                "2026-11-30T03:00:00Z",
                Some("2026-11-30T03:10:00Z"),
                None,
            ),
            mk_job(
                531,
                "overlap-job",
                Some("claude"),
                "/wt/ov",
                "succeeded",
                "2026-11-30T03:05:00Z",
                Some("2026-11-30T03:12:00Z"),
                None,
            ),
            // NEGATIVE 5: different peer MUST NOT link
            mk_job(
                540,
                "shared-name",
                Some("claude"),
                "/wt/shared",
                "failed",
                "2026-11-30T03:00:00Z",
                Some("2026-11-30T03:05:00Z"),
                None,
            ),
            mk_job(
                541,
                "shared-name",
                Some("codex"),
                "/wt/shared",
                "succeeded",
                "2026-11-30T03:06:00Z",
                Some("2026-11-30T03:10:00Z"),
                None,
            ),
            // NEGATIVE 6: succeeded job followed by newer run is NOT retried
            mk_job(
                550,
                "green-job",
                Some("claude"),
                "/wt/green",
                "succeeded",
                "2026-11-30T03:00:00Z",
                Some("2026-11-30T03:05:00Z"),
                None,
            ),
            mk_job(
                551,
                "green-job",
                Some("claude"),
                "/wt/green",
                "failed",
                "2026-11-30T03:06:00Z",
                Some("2026-11-30T03:10:00Z"),
                None,
            ),
            // NEGATIVE 7: > 24h gap MUST NOT link
            mk_job(
                560,
                "old-job",
                Some("claude"),
                "/wt/old",
                "failed",
                "2026-11-28T01:00:00Z",
                Some("2026-11-28T01:05:00Z"),
                None,
            ),
            mk_job(
                561,
                "old-job",
                Some("claude"),
                "/wt/old",
                "succeeded",
                "2026-11-29T02:00:00Z",
                Some("2026-11-29T02:05:00Z"),
                None,
            ),
        ];

        enrich_job_retry_chains(&mut jobs);
        let by_id = |id: i64| jobs.iter().find(|j| j.id == id).unwrap();

        // 3-hop chain #389 -> #395 -> #406
        let j389 = by_id(389);
        assert_eq!(j389.status, "failed");
        assert_eq!(j389.effective_state, "retried");
        assert_eq!(j389.retried_from_job_id, None);
        assert_eq!(j389.superseded_by_job_id, Some(395));
        assert_eq!(j389.latest_job_id, Some(406));
        assert_eq!(j389.latest_job_status.as_deref(), Some("succeeded"));
        assert_eq!(j389.retry_link_source.as_deref(), Some("inferred"));

        let j395 = by_id(395);
        assert_eq!(j395.effective_state, "retried");
        assert_eq!(j395.retried_from_job_id, Some(389));
        assert_eq!(j395.superseded_by_job_id, Some(406));
        assert_eq!(j395.latest_job_id, Some(406));
        assert_eq!(j395.latest_job_status.as_deref(), Some("succeeded"));
        assert_eq!(j395.retry_link_source.as_deref(), Some("inferred"));

        let j406 = by_id(406);
        assert_eq!(j406.effective_state, "succeeded");
        assert_eq!(j406.retried_from_job_id, Some(395));
        assert_eq!(j406.superseded_by_job_id, None);
        assert_eq!(j406.latest_job_id, None);
        assert_eq!(j406.retry_link_source, None);

        // Terminal failure #411 stays surfaced as failed while #410 is retried
        let j410 = by_id(410);
        assert_eq!(j410.effective_state, "retried");
        assert_eq!(j410.superseded_by_job_id, Some(411));
        assert_eq!(j410.latest_job_id, Some(411));
        assert_eq!(j410.latest_job_status.as_deref(), Some("failed"));
        let j411 = by_id(411);
        assert_eq!(j411.effective_state, "failed");
        assert_eq!(j411.superseded_by_job_id, None);
        assert_eq!(j411.retried_from_job_id, Some(410));

        // All 7 negative cases MUST NOT link
        for neg_id in [501, 510, 520, 530, 540, 550, 560] {
            let j = by_id(neg_id);
            assert_eq!(
                j.superseded_by_job_id, None,
                "job #{neg_id} ({}) must NOT infer a retry link",
                j.name
            );
            assert_eq!(j.effective_state, j.status);
            assert_eq!(j.retry_link_source, None);
        }

        // Strict 1-to-1 invariant across EVERY job in the slice (Review #77 I1)
        assert_strict_1to1_invariant(&jobs);
    }

    fn assert_strict_1to1_invariant(jobs: &[JobRecord]) {
        let by_id: HashMap<i64, &JobRecord> = jobs.iter().map(|j| (j.id, j)).collect();
        for a in jobs {
            if let Some(b_id) = a.superseded_by_job_id {
                let b = by_id
                    .get(&b_id)
                    .unwrap_or_else(|| panic!("successor #{b_id} missing from slice"));
                assert_eq!(
                    b.retried_from_job_id,
                    Some(a.id),
                    "1-to-1 violated: #{} -> #{} but #{} has retried_from={:?}",
                    a.id,
                    b_id,
                    b_id,
                    b.retried_from_job_id
                );
            }
            if let Some(a_id) = a.retried_from_job_id {
                if let Some(pred_job) = by_id.get(&a_id) {
                    assert_eq!(
                        pred_job.superseded_by_job_id,
                        Some(a.id),
                        "1-to-1 violated: #{} has retried_from=#{} but #{} has superseded_by={:?}",
                        a.id,
                        a_id,
                        a_id,
                        pred_job.superseded_by_job_id
                    );
                }
            }
        }
    }

    #[test]
    fn test_ambiguous_overlapping_failures_decline_inference_and_enforce_1to1() {
        let mut jobs = vec![
            // Two overlapping failed attempts before one later run -> AMBIGUOUS -> BOTH stay failed!
            mk_job(
                101,
                "k3-bench",
                Some("claude"),
                "/wt/k3",
                "failed",
                "2026-11-30T01:00:00Z",
                Some("2026-11-30T01:10:00Z"),
                None,
            ),
            mk_job(
                102,
                "k3-bench",
                Some("claude"),
                "/wt/k3",
                "failed",
                "2026-11-30T01:02:00Z",
                Some("2026-11-30T01:10:00Z"),
                None,
            ),
            mk_job(
                103,
                "k3-bench-r2",
                Some("claude"),
                "/wt/k3",
                "succeeded",
                "2026-11-30T01:15:00Z",
                Some("2026-11-30T01:20:00Z"),
                None,
            ),
            // Legacy/corrupt duplicate explicit successors pointing to #200 -> earliest #201 owns
            // the 1-to-1 edge and #202 drops its conflicting reverse pointer!
            mk_job(
                200,
                "legacy-orig",
                Some("codex"),
                "/wt/leg",
                "failed",
                "2026-11-30T02:00:00Z",
                Some("2026-11-30T02:05:00Z"),
                None,
            ),
            mk_job(
                201,
                "legacy-r1",
                Some("codex"),
                "/wt/leg",
                "failed",
                "2026-11-30T02:06:00Z",
                Some("2026-11-30T02:08:00Z"),
                Some(200),
            ),
            mk_job(
                202,
                "legacy-r2",
                Some("codex"),
                "/wt/leg",
                "succeeded",
                "2026-11-30T02:09:00Z",
                Some("2026-11-30T02:12:00Z"),
                Some(200),
            ),
        ];

        enrich_job_retry_chains(&mut jobs);
        assert_strict_1to1_invariant(&jobs);
        let by_id = |id: i64| jobs.iter().find(|j| j.id == id).unwrap();

        // Ambiguous overlapping failures #101 & #102 MUST both remain active "failed"
        for id in [101, 102] {
            let j = by_id(id);
            assert_eq!(j.effective_state, "failed");
            assert_eq!(j.superseded_by_job_id, None);
            assert_eq!(j.retry_link_source, None);
        }
        assert_eq!(by_id(103).retried_from_job_id, None);

        // Duplicate explicit successors: #200 -> #201 (explicit), #202 does NOT retain #200
        let j200 = by_id(200);
        assert_eq!(j200.superseded_by_job_id, Some(201));
        assert_eq!(j200.retry_link_source.as_deref(), Some("explicit"));
        assert_eq!(by_id(201).retried_from_job_id, Some(200));
        assert_ne!(by_id(202).retried_from_job_id, Some(200));
    }

    #[test]
    fn test_malformed_timestamps_decline_inference() {
        let mut jobs = vec![
            // Lexically ordered ("2026-bad-1" < "2026-bad-2") but NOT valid RFC3339 -> decline!
            mk_job(
                301,
                "ts-check",
                Some("claude"),
                "/wt/ts",
                "failed",
                "2026-bad-1",
                Some("2026-bad-1"),
                None,
            ),
            mk_job(
                302,
                "ts-check",
                Some("claude"),
                "/wt/ts",
                "succeeded",
                "2026-bad-2",
                Some("2026-bad-3"),
                None,
            ),
            // Valid started_at but malformed non-empty finished_at -> decline (no silent fallback)!
            mk_job(
                303,
                "ts-fin-bad",
                Some("claude"),
                "/wt/ts",
                "failed",
                "2026-11-30T01:00:00Z",
                Some("not-a-timestamp"),
                None,
            ),
            mk_job(
                304,
                "ts-fin-bad",
                Some("claude"),
                "/wt/ts",
                "succeeded",
                "2026-11-30T01:05:00Z",
                Some("2026-11-30T01:10:00Z"),
                None,
            ),
        ];

        enrich_job_retry_chains(&mut jobs);
        assert_strict_1to1_invariant(&jobs);
        for id in [301, 303] {
            let j = jobs.iter().find(|j| j.id == id).unwrap();
            assert_eq!(j.superseded_by_job_id, None);
            assert_eq!(j.effective_state, "failed");
        }
    }

    #[test]
    fn test_run_local_cmd_bounded_drains_large_stdout_and_stderr_without_deadlock() {
        // Emit 300 KiB on stdout AND 300 KiB on stderr (>4x the 64 KiB Linux pipe buffer).
        // Previously deadlocked in write(2) until deadline expiry.
        let started = Instant::now();
        let deadline = started + Duration::from_secs(5);
        let out = run_local_cmd_bounded(
            "bash",
            &[
                "-c",
                "head -c 307200 /dev/zero | tr '\\0' 'A' & \
                 head -c 307200 /dev/zero | tr '\\0' 'B' >&2 & \
                 wait",
            ],
            Some(deadline),
        )
        .expect("bounded command emitting >256 KiB on stdout & stderr must not deadlock");
        assert!(out.status.success(), "unexpected status: {:?}", out.status);
        assert_eq!(out.stdout.len(), 307_200);
        assert_eq!(out.stderr.len(), 307_200);
        assert!(out.stdout.iter().all(|&b| b == b'A'));
        assert!(out.stderr.iter().all(|&b| b == b'B'));
        assert!(
            started.elapsed() < Duration::from_secs(4),
            "should complete well under 5s deadline, took {:?}",
            started.elapsed()
        );
    }

    #[test]
    fn test_run_local_cmd_bounded_times_out_promptly_after_output() {
        let started = Instant::now();
        let deadline = started + Duration::from_millis(250);
        let res = run_local_cmd_bounded(
            "bash",
            &["-c", "echo partial-before-sleep; echo err-before-sleep >&2; sleep 30"],
            Some(deadline),
        );
        assert!(res.is_none(), "sleeping child must time out and return None");
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "timeout must return promptly, took {:?}",
            started.elapsed()
        );
    }

    #[test]
    fn test_collect_recursive_gitlinks_exceeds_pipe_buffer_without_deadlock() {
        // Create a git tree with 1,500 committed entries whose `git ls-tree -r --full-tree`
        // output exceeds 120 KiB (>64 KiB pipe buffer) — mirrors cuteafd's ~956 KiB listing.
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path();
        assert!(Command::new("git")
            .args(["init", "-q"])
            .current_dir(repo)
            .status()
            .unwrap()
            .success());
        let blob_out = Command::new("git")
            .args(["hash-object", "-w", "--stdin"])
            .current_dir(repo)
            .stdin(Stdio::null())
            .output()
            .unwrap();
        assert!(blob_out.status.success());
        let blob_sha = String::from_utf8_lossy(&blob_out.stdout).trim().to_string();

        let mut index_input = String::with_capacity(1500 * 90);
        for i in 0..1500 {
            index_input.push_str(&format!(
                "100644 {blob_sha}\tsubdir_{:02}/component_file_with_long_path_{:04}.rs\n",
                i % 20,
                i
            ));
        }
        let mut child = Command::new("git")
            .args(["update-index", "--index-info"])
            .current_dir(repo)
            .stdin(Stdio::piped())
            .spawn()
            .unwrap();
        {
            use std::io::Write;
            child
                .stdin
                .take()
                .unwrap()
                .write_all(index_input.as_bytes())
                .unwrap();
        }
        assert!(child.wait().unwrap().success());

        let tree_out = Command::new("git")
            .args(["write-tree"])
            .current_dir(repo)
            .output()
            .unwrap();
        assert!(tree_out.status.success());
        let tree_sha = String::from_utf8_lossy(&tree_out.stdout).trim().to_string();

        let deadline = Instant::now() + Duration::from_secs(5);
        let listing =
            run_git_capture_bounded(repo, &["ls-tree", "-r", "--full-tree", &tree_sha], deadline)
                .expect("ls-tree >64 KiB must succeed without pipe deadlock");
        assert!(
            listing.len() > 120_000,
            "expected >120 KiB ls-tree output to exercise pipe buffer, got {} bytes",
            listing.len()
        );

        let mut links = Vec::new();
        collect_recursive_gitlinks(repo, &tree_sha, "", &mut links, deadline)
            .expect("collect_recursive_gitlinks must succeed on >64 KiB tree");
        assert!(links.is_empty());
    }

    #[test]
    fn test_parse_gitmodules_nul_entries_handles_custom_names_and_paths() {
        let raw = concat!(
            "submodule.sparkinfer_custom.path\nthird_party/sparkinfer/\0",
            "submodule.sparkinfer_custom.url\nhttps://github.com/tpurtell/sparkinfer-glmrt.git\0",
            "submodule.My.Nested Sub/v2.path\ndeps/inner\0",
            "submodule.My.Nested Sub/v2.url\nhttps://github.com/example/nested-inner.git\0",
            "submodule.orphan.path\nthird_party/no-url\0"
        )
        .as_bytes();
        let map = parse_gitmodules_nul_entries(raw);
        assert_eq!(map.len(), 2);
        assert_eq!(
            map.get("third_party/sparkinfer"),
            Some(&(
                "sparkinfer_custom".to_string(),
                "https://github.com/tpurtell/sparkinfer-glmrt.git".to_string()
            ))
        );
        assert_eq!(
            map.get("deps/inner"),
            Some(&(
                "My.Nested Sub/v2".to_string(),
                "https://github.com/example/nested-inner.git".to_string()
            ))
        );
        assert!(!map.contains_key("third_party/no-url"));
    }

    #[test]
    fn test_resolve_local_log_path_handles_colons_and_remote_prefixes() {
        let tmp = tempfile::TempDir::new().unwrap();
        let root = tmp.path().join("repo:with:colons");
        let work_dir = root.join("peerswarm.state/work");
        let log_dir = work_dir.join("data/2026/11/30");
        std::fs::create_dir_all(&log_dir).unwrap();
        let colon_log = log_dir.join("job-sync:colon.log");
        std::fs::write(&colon_log, "sync failed\n").unwrap();

        let ws = Workspace {
            repo_root: root.clone(),
            config_path: root.join("peerswarm.toml"),
            config: toml::from_str("[project]\nname = \"t\"\nmaster = \"agy\"\n").unwrap(),
            host_role: crate::config::HostRole::Coordinator,
            canonical_host_name: None,
            coordinator_host: None,
            state_dir: root.join("peerswarm.state"),
            peers_dir: root.join("peerswarm.state/peers"),
            caches_dir: root.join("peerswarm.state/caches"),
            work_dir: work_dir.clone(),
            data_dir: work_dir.join("data"),
            db_path: work_dir.join("peerswarm.db"),
            sessions_path: work_dir.join("sessions.json"),
            swarm_log_path: work_dir.join("swarm.log"),
        };

        let mut job = mk_job(1, "sync-fail", Some("agy"), "/tmp", "failed", "2026-11-30T00:00:00Z", None, None);
        job.host = "maxq".to_string();
        job.exec_mode = "remote_direct".to_string();

        // Relative local path containing colons resolves locally even for remote_direct
        job.log_path = "data/2026/11/30/job-sync:colon.log".to_string();
        assert_eq!(resolve_local_log_path(&ws, &job), Some(colon_log.clone()));

        // Absolute local path containing colons resolves locally even for remote_direct
        job.log_path = colon_log.display().to_string();
        assert_eq!(resolve_local_log_path(&ws, &job), Some(colon_log));

        // Host-prefixed remote log spec returns None (must fetch via SSH)
        job.log_path = "maxq:/home/tj/remote.log".to_string();
        assert_eq!(resolve_local_log_path(&ws, &job), None);
    }

    #[test]
    fn test_review307_i1_ssh_multiplexing_only_disabled_in_strict_mode() {
        let strict = build_ssh_bounded_capped_args("maxq", "true", 8, true);
        assert!(strict.iter().any(|a| a == "ControlMaster=no"));
        assert!(strict.iter().any(|a| a == "ControlPath=none"));
        assert!(strict.iter().any(|a| a == "ConnectTimeout=8"));

        let non_strict = build_ssh_bounded_capped_args("maxq", "true", 8, false);
        assert!(
            !non_strict.iter().any(|a| a.contains("ControlMaster")),
            "non-strict SSH probe (e.g. PSI check) must preserve ControlMaster multiplexing: {non_strict:?}"
        );
        assert!(
            !non_strict.iter().any(|a| a.contains("ControlPath")),
            "non-strict SSH probe must preserve ControlPath multiplexing: {non_strict:?}"
        );
        assert!(non_strict.iter().any(|a| a == "BatchMode=yes"));
        assert!(non_strict.iter().any(|a| a == "ConnectTimeout=8"));

        // Review #397 [NIT 5]: strict worker-compat probes reserve headroom for remote timeout.
        assert_eq!(compute_ssh_connect_timeout_secs(10, true), 4);
        assert_eq!(compute_ssh_connect_timeout_secs(6, true), 1);
        assert_eq!(compute_ssh_connect_timeout_secs(3, true), 1);
        assert_eq!(compute_ssh_connect_timeout_secs(10, false), 10);
    }

    #[test]
    fn test_review307_i2_and_nit4_scoped_c1_signal_guard_sig_ign_normal_nested_and_late_signal() {
        // Save current SIGHUP & SIGTERM dispositions:
        // - Set SIGHUP = SIG_IGN (simulating `nohup`)
        // - Set SIGTERM = SIG_DFL (normal signal)
        let mut orig_hup: libc::sigaction = unsafe { std::mem::zeroed() };
        let mut orig_term: libc::sigaction = unsafe { std::mem::zeroed() };
        let mut ign: libc::sigaction = unsafe { std::mem::zeroed() };
        ign.sa_sigaction = libc::SIG_IGN;
        let mut dfl: libc::sigaction = unsafe { std::mem::zeroed() };
        dfl.sa_sigaction = libc::SIG_DFL;
        unsafe {
            libc::sigemptyset(&mut ign.sa_mask);
            libc::sigemptyset(&mut dfl.sa_mask);
            assert_eq!(libc::sigaction(libc::SIGHUP, &ign, &mut orig_hup), 0);
            assert_eq!(libc::sigaction(libc::SIGTERM, &dfl, &mut orig_term), 0);
        }

        let read_disp = |sig: libc::c_int| -> usize {
            let mut cur: libc::sigaction = unsafe { std::mem::zeroed() };
            unsafe {
                assert_eq!(libc::sigaction(sig, std::ptr::null(), &mut cur), 0);
            }
            cur.sa_sigaction
        };
        let handler_addr = handle_c1_compat_signal as *const () as usize;

        {
            let outer = ScopedC1SignalGuard::install();
            // 1. Ignored signal (SIGHUP=SIG_IGN) is preserved untouched.
            assert_eq!(read_disp(libc::SIGHUP), libc::SIG_IGN);
            // 2. Normal signal (SIGTERM=SIG_DFL) installs our C1 handler.
            assert_eq!(read_disp(libc::SIGTERM), handler_addr);

            // 3. Nested guard: inner drop must NOT leave any gap (handler stays installed & flag intact!).
            {
                let _inner = ScopedC1SignalGuard::install();
                assert_eq!(read_disp(libc::SIGHUP), libc::SIG_IGN);
                assert_eq!(read_disp(libc::SIGTERM), handler_addr);
                // Simulate a late stop signal arriving right after C1 probe returned Ok(_),
                // BEFORE the guard drops!
                handle_c1_compat_signal(libc::SIGTERM);
                assert_eq!(C1_COMPAT_SIGNAL.load(Ordering::SeqCst), libc::SIGTERM);
            }
            // After inner guard drops, outer guard STILL holds handler AND late signal is NOT cleared!
            assert_eq!(read_disp(libc::SIGTERM), handler_addr);
            assert_eq!(read_disp(libc::SIGHUP), libc::SIG_IGN);
            assert_eq!(C1_COMPAT_SIGNAL.load(Ordering::SeqCst), libc::SIGTERM);

            // 4. Review #307 NIT 4: `check_c1_late_signal` catches the late signal before outer drops!
            let late_err = check_c1_late_signal("maxq")
                .unwrap_err()
                .to_string();
            assert!(
                late_err.contains("interrupted by signal") && late_err.contains("maxq"),
                "expected late-signal abort before guard drop, got: {late_err}"
            );
            drop(outer);
        }

        let after_hup = read_disp(libc::SIGHUP);
        let after_term = read_disp(libc::SIGTERM);
        let flag_after_drop = C1_COMPAT_SIGNAL.load(Ordering::SeqCst);
        // Restore original dispositions before asserting
        unsafe {
            let _ = libc::sigaction(libc::SIGHUP, &orig_hup, std::ptr::null_mut());
            let _ = libc::sigaction(libc::SIGTERM, &orig_term, std::ptr::null_mut());
        }
        assert_eq!(after_hup, libc::SIG_IGN, "SIGHUP SIG_IGN must remain untouched after drop");
        assert_eq!(after_term, libc::SIG_DFL, "SIGTERM must be restored to original SIG_DFL after drop");
        assert_eq!(flag_after_drop, 0, "C1_COMPAT_SIGNAL must be cleared on outer guard drop");
        assert!(check_c1_late_signal("maxq").is_ok(), "clean state must pass check_c1_late_signal");

        // 5. Review #311 [NIT 1]: an UNCONSUMED signal arriving right after `check_c1_late_signal`
        //    and before outermost `Drop` must be re-delivered via `libc::raise` to the restored
        //    original signal handler (zero lost-signal gap!).
        static RESTORED_SIG_RECEIVED: AtomicI32 = AtomicI32::new(0);
        extern "C" fn test_restored_handler(sig: libc::c_int) {
            RESTORED_SIG_RECEIVED.store(sig, Ordering::SeqCst);
        }
        RESTORED_SIG_RECEIVED.store(0, Ordering::SeqCst);
        let mut custom_sa: libc::sigaction = unsafe { std::mem::zeroed() };
        custom_sa.sa_sigaction = test_restored_handler as *const () as usize;
        unsafe {
            libc::sigemptyset(&mut custom_sa.sa_mask);
            assert_eq!(libc::sigaction(libc::SIGTERM, &custom_sa, &mut orig_term), 0);
        }
        {
            let _guard = ScopedC1SignalGuard::install();
            assert_eq!(read_disp(libc::SIGTERM), handler_addr);
            // Simulate signal arriving in the tiny window AFTER `check_c1_late_signal` returned Ok,
            // right before `_guard` drops (so `C1_COMPAT_SIGNAL` is non-zero and unconsumed!).
            handle_c1_compat_signal(libc::SIGTERM);
        }
        let delivered = RESTORED_SIG_RECEIVED.load(Ordering::SeqCst);
        let flag_after_reraise = C1_COMPAT_SIGNAL.load(Ordering::SeqCst);
        unsafe {
            let _ = libc::sigaction(libc::SIGTERM, &orig_term, std::ptr::null_mut());
        }
        assert_eq!(
            delivered,
            libc::SIGTERM,
            "Review #311 NIT 1: outermost Drop must re-deliver unconsumed pending signal to restored handler"
        );
        assert_eq!(flag_after_reraise, 0, "C1_COMPAT_SIGNAL must be cleared after re-delivery");

        // 6. Multiple signals while guard is active: latest signal retained, consumed once without
        //    double-delivery on drop!
        RESTORED_SIG_RECEIVED.store(0, Ordering::SeqCst);
        unsafe {
            assert_eq!(libc::sigaction(libc::SIGTERM, &custom_sa, &mut orig_term), 0);
        }
        {
            let _guard = ScopedC1SignalGuard::install();
            handle_c1_compat_signal(libc::SIGINT);
            handle_c1_compat_signal(libc::SIGTERM);
            let err = check_c1_late_signal("maxq").unwrap_err().to_string();
            assert!(err.contains(&format!("signal {}", libc::SIGTERM)));
            // Consumed via swap(0) -> Drop must NOT re-raise!
        }
        let after_consumed = RESTORED_SIG_RECEIVED.load(Ordering::SeqCst);
        unsafe {
            let _ = libc::sigaction(libc::SIGTERM, &orig_term, std::ptr::null_mut());
        }
        assert_eq!(
            after_consumed, 0,
            "Review #311 NIT 1: already-consumed signal must NOT be re-delivered on Drop"
        );
    }

    #[test]
    fn test_review311_nit1_c1_drop_reraises_unconsumed_signal_in_subprocess() {
        use std::os::unix::process::ExitStatusExt;

        // Use `PS_R311_*` prefix (NOT `PEERSWARM_*`, which Item #72's pre-main test constructor strips!).
        if let Ok(mode) = std::env::var("PS_R311_SUBPROC_C1_DROP_CASE") {
            let marker = std::env::var("PS_R311_SUBPROC_C1_DROP_MARKER").unwrap();
            let mut dfl: libc::sigaction = unsafe { std::mem::zeroed() };
            dfl.sa_sigaction = libc::SIG_DFL;
            unsafe {
                libc::sigemptyset(&mut dfl.sa_mask);
                assert_eq!(libc::sigaction(libc::SIGTERM, &dfl, std::ptr::null_mut()), 0);
            }
            if mode == "unconsumed" {
                {
                    let _guard = ScopedC1SignalGuard::install();
                    // C1 probe & check_c1_late_signal both succeeded cleanly:
                    check_c1_late_signal("seed-a").unwrap();
                    // Deterministically deliver a real OS SIGTERM right in the gap AFTER
                    // `check_c1_late_signal` and BEFORE `ScopedC1SignalGuard::drop`!
                    unsafe {
                        libc::raise(libc::SIGTERM);
                    }
                }
                // MUST NEVER REACH HERE (Drop must restore SIG_DFL and re-raise SIGTERM)!
                let _ = std::fs::write(&marker, "SIGNAL_LOST");
                std::process::exit(99);
            } else if mode == "handled_late" {
                let res = {
                    let _guard = ScopedC1SignalGuard::install();
                    unsafe {
                        libc::raise(libc::SIGTERM);
                    }
                    check_c1_late_signal("seed-a")
                };
                // Consumed by check_c1_late_signal -> Drop must NOT kill the process!
                assert!(res.is_err());
                std::fs::write(&marker, "HANDLED_CLEANLY").unwrap();
                return;
            }
            panic!("unknown mode {mode}");
        }

        let tmp = tempfile::TempDir::new().unwrap();
        let root = tmp.path().join("repo");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(
            root.join("peerswarm.toml"),
            "[project]\nname=\"demo\"\nintegration_branch=\"dev\"\nstate_dir=\"peerswarm.state\"\nmaster=\"agy\"\n[peers.agy]\ncli=\"agy\"\nvendor=\"google\"\nmodel=\"m\"\n",
        )
        .unwrap();
        let ws = Workspace::discover(Some(&root)).unwrap();
        crate::state::init_workspace(&ws, true).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();

        let exe = std::env::current_exe().unwrap();
        let marker_unconsumed = tmp.path().join("unconsumed.marker");
        let st_unconsumed = Command::new(&exe)
            .env("PS_R311_SUBPROC_C1_DROP_CASE", "unconsumed")
            .env("PS_R311_SUBPROC_C1_DROP_MARKER", &marker_unconsumed)
            .args([
                "--exact",
                "jobs::tests::test_review311_nit1_c1_drop_reraises_unconsumed_signal_in_subprocess",
            ])
            .status()
            .unwrap();
        assert_eq!(
            st_unconsumed.signal(),
            Some(libc::SIGTERM),
            "unconsumed signal between check_c1_late_signal and Drop must terminate subprocess via SIGTERM, got {st_unconsumed:?}"
        );
        assert!(
            !marker_unconsumed.exists(),
            "code after ScopedC1SignalGuard drop MUST NOT execute when unconsumed SIGTERM arrived!"
        );
        let jobs_cnt: i64 = conn.query_row("SELECT COUNT(*) FROM jobs", [], |r| r.get(0)).unwrap();
        let tix_cnt: i64 = conn
            .query_row("SELECT COUNT(*) FROM resource_tickets", [], |r| r.get(0))
            .unwrap();
        assert_eq!(jobs_cnt, 0, "zero job rows created");
        assert_eq!(tix_cnt, 0, "zero resource tickets created");

        let marker_handled = tmp.path().join("handled.marker");
        let st_handled = Command::new(&exe)
            .env("PS_R311_SUBPROC_C1_DROP_CASE", "handled_late")
            .env("PS_R311_SUBPROC_C1_DROP_MARKER", &marker_handled)
            .args([
                "--exact",
                "jobs::tests::test_review311_nit1_c1_drop_reraises_unconsumed_signal_in_subprocess",
            ])
            .status()
            .unwrap();
        assert!(
            st_handled.success(),
            "handled late signal must NOT double-raise SIGTERM in Drop: {st_handled:?}"
        );
        assert_eq!(
            std::fs::read_to_string(&marker_handled).unwrap(),
            "HANDLED_CLEANLY"
        );
    }

    #[test]
    fn test_item123_remote_log_cmd_and_tail_cut() {
        let mut job = mk_job(7, "r", None, "/w", "failed", "2026-12-02T10:00:00Z", None, None);
        job.host = "spark1".to_string();
        job.unit_name = "peerswarm-r.service".to_string();
        job.log_path = "spark1:/s/work/data/job-r.log".to_string();
        let n = 10 + API_JOB_LOG_OVERLAP_LINES;
        assert_eq!(
            remote_log_shell_cmd(&job, n),
            "tail -n 138 /s/work/data/job-r.log 2>/dev/null || journalctl --user -u peerswarm-r.service -n 138 --no-pager"
        );
        job.log_path = String::new();
        assert_eq!(remote_log_shell_cmd(&job, n), "journalctl --user -u peerswarm-r.service -n 138 --no-pager");

        assert_eq!(last_lines_of_tail(b"a\nb\nc\n", false, 2), "b\nc");
        assert_eq!(last_lines_of_tail(b"a\nb\nc\n", false, 10), "a\nb\nc");
        assert_eq!(last_lines_of_tail(b"rt of a line\nb\nc", true, 10), "b\nc");
        assert_eq!(last_lines_of_tail(b"one long line cut at both ends", true, 10), "");
        assert_eq!(last_lines_of_tail(b"", false, 10), "");
    }

    #[test]
    fn test_item123_raw_job_file_path_follows_links() {
        let tmp = tempfile::TempDir::new().unwrap();
        let root = tmp.path().join("repo");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(
            root.join("peerswarm.toml"),
            "[project]\nname=\"demo\"\nintegration_branch=\"dev\"\nstate_dir=\"peerswarm.state\"\nmaster=\"agy\"\n[peers.agy]\ncli=\"agy\"\nvendor=\"google\"\nmodel=\"m\"\n",
        )
        .unwrap();
        let ws = Workspace::discover(Some(&root)).unwrap();
        let day = ws.data_dir.join("2026/12/02");
        std::fs::create_dir_all(&day).unwrap();
        std::fs::write(day.join("job-foo.log"), "FAKE_TOKEN_123\n").unwrap();
        std::fs::write(day.join("notes.md"), "normal\n").unwrap();
        // No work/data/remote-units folder yet: a link to a raw log is still caught by where it leads.
        std::os::unix::fs::symlink(day.join("job-foo.log"), day.join("report.md")).unwrap();
        assert!(is_raw_job_file_path(&ws, &day.join("report.md")));
        assert!(!is_raw_job_file_path(&ws, &day.join("notes.md")));
        // A benign name that links into remote-units.
        let units = ws.data_dir.join("remote-units");
        std::fs::create_dir_all(&units).unwrap();
        std::fs::write(units.join("peerswarm-x.service"), "[Service]\n").unwrap();
        std::os::unix::fs::symlink(units.join("peerswarm-x.service"), day.join("unit.txt")).unwrap();
        assert!(is_raw_job_file_path(&ws, &day.join("unit.txt")));
        assert!(!is_raw_job_file_path(&ws, &day.join("notes.md")));
        // A trailing slash doesn't hide the name.
        assert!(is_raw_job_file_rel("data/2026/12/02/job-foo.log/"));
        assert!(!is_raw_job_file_rel("data/2026/12/02/job-audit.md/"));
        assert!(is_raw_job_file_rel("data/2026/12/02/job-foo.exit.ephemeral"));
        assert!(is_raw_job_file_rel("data/2026/12/02/JOB-foo.EXIT.EPHEMERAL.TMP.123abc"));
        assert!(!is_raw_job_file_rel("data/2026/12/02/report.exit.ephemeral"));
    }

    #[test]
    fn reconcile_remote_direct_jobs_respects_probe_interval_and_ignores_staging_dispatching() {
        let tmp = tempfile::TempDir::new().unwrap();
        let root = tmp.path().join("repo");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(
            root.join("peerswarm.toml"),
            "[project]\nname=\"demo\"\nintegration_branch=\"dev\"\nstate_dir=\"peerswarm.state\"\nmaster=\"agy\"\n[peers.agy]\ncli=\"agy\"\nvendor=\"google\"\nmodel=\"m\"\n",
        )
        .unwrap();
        let ws = Workspace::discover(Some(&root)).unwrap();
        std::fs::create_dir_all(&ws.work_dir).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();

        let now_s = now_iso();
        let stale_s = (Utc::now() - chrono::Duration::hours(2))
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        // 1. Freshly checked `running` remote_direct job -> skipped (within 30s interval, 0 SSH calls).
        conn.execute(
            "INSERT INTO jobs (name, unit_name, host, peer_id, workdir, locks_json, command, log_path, exit_file, status, exec_mode, started_at, last_checked_at)
             VALUES ('fresh-rd', 'peerswarm-fresh.service', 'nonexistent.invalid', 'agy', '/tmp', '[]', 'echo hi', 'nonexistent.invalid:/tmp/a.log', 'nonexistent.invalid:/tmp/a.exit', 'running', 'remote_direct', ?1, ?1)",
            params![now_s],
        ).unwrap();
        // 2. Old `staging` and `dispatching` remote_direct jobs -> must NEVER be probed/finalized here.
        for (idx, st) in ["staging", "dispatching"].iter().enumerate() {
            conn.execute(
                "INSERT INTO jobs (name, unit_name, host, peer_id, workdir, locks_json, command, log_path, exit_file, status, exec_mode, started_at, last_checked_at)
                 VALUES (?1, ?2, 'nonexistent.invalid', 'agy', '/tmp', '[]', 'echo hi', 'nonexistent.invalid:/tmp/b.log', 'nonexistent.invalid:/tmp/b.exit', ?3, 'remote_direct', ?4, ?4)",
                params![format!("rd-{idx}"), format!("peerswarm-rd-{idx}.service"), st, stale_s],
            ).unwrap();
        }

        let t0 = Instant::now();
        let n = reconcile_remote_direct_jobs(&ws, &conn, Duration::from_secs(2), Duration::from_secs(30)).unwrap();
        assert_eq!(n, 0);
        assert!(
            t0.elapsed() < Duration::from_millis(500),
            "fresh/staging/dispatching remote_direct jobs must skip without invoking SSH (took {:?})",
            t0.elapsed()
        );
    }

    #[test]
    fn test_validate_and_fence_remote_dispatch_survives_transient_sqlite_busy() {
        let tmp = tempfile::TempDir::new().unwrap();
        let root = tmp.path().join("repo");
        std::fs::create_dir_all(root.join("peerswarm.state/work")).unwrap();
        std::fs::write(
            root.join("peerswarm.toml"),
            r#"
[project]
name = "fence-busy-test"
integration_branch = "dev"
state_dir = "peerswarm.state"
master = "agy"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"

[resources]
order = ["maxq"]

[resources.definitions.maxq]
capacity = 1
ssh_host = "maxq"
"#,
        )
        .unwrap();
        let ws = Workspace::discover(Some(&root)).unwrap();
        let mut locker = crate::db::open_workspace_db(&ws).unwrap();
        let (pid, ticks) = current_pid_and_ticks();
        let now = now_iso();

        locker
            .execute(
                "INSERT INTO jobs (id, name, unit_name, host, peer_id, workdir, locks_json, command, log_path, exit_file, status, exec_mode, remote_phase, started_at)
                 VALUES (1, 'remote-fence', 'peerswarm-rf.service', 'maxq', 'agy', '.', '[\"maxq\"]', 'true', 'log', 'exit', 'running', 'remote_supervised', 'starting', ?1)",
                params![now],
            )
            .unwrap();
        locker
            .execute(
                "INSERT INTO resource_tickets (seq, resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, job_id, created_at, granted_at)
                 VALUES (10, '[\"maxq\"]', 1, 0, 'held', ?1, ?2, 'agy', 'cmd', 1, ?3, ?3)",
                params![pid, ticks, now],
            )
            .unwrap();
        locker
            .execute(
                "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (10, 'maxq', 0)",
                [],
            )
            .unwrap();

        let args = RemoteExecArgs {
            job_id: 1,
            host: "maxq".to_string(),
            unit_base: "peerswarm-rf".to_string(),
            workdir: ".".to_string(),
            expected_db: ws.db_path.clone(),
            exclusive: true,
            stop_grace_secs: 30,
            command: vec!["true".to_string()],
        };

        // Hold BEGIN IMMEDIATE longer than the worker connection's 25ms busy_timeout.
        let write_tx = locker
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .unwrap();
        let ws_worker = Workspace::discover(Some(&root)).unwrap();
        let db_path = ws.db_path.clone();
        let args_worker = RemoteExecArgs {
            job_id: args.job_id,
            host: args.host.clone(),
            unit_base: args.unit_base.clone(),
            workdir: args.workdir.clone(),
            expected_db: args.expected_db.clone(),
            exclusive: args.exclusive,
            stop_grace_secs: args.stop_grace_secs,
            command: args.command.clone(),
        };
        let (tx, rx) = mpsc::channel();
        let h = thread::spawn(move || {
            let conn = crate::db::open_db(&db_path).unwrap();
            conn.busy_timeout(Duration::from_millis(25)).unwrap();
            let res = validate_and_fence_remote_dispatch(
                &ws_worker,
                &conn,
                &args_worker,
                10,
                "/tmp/remote-units",
            );
            let _ = tx.send(res);
        });

        let early = rx.recv_timeout(Duration::from_millis(400));
        assert!(
            matches!(early, Err(mpsc::RecvTimeoutError::Timeout)),
            "validate_and_fence_remote_dispatch must retry SQLITE_BUSY instead of failing early: {early:?}"
        );
        write_tx.commit().unwrap();

        let transition = rx
            .recv_timeout(Duration::from_secs(5))
            .expect("validate_and_fence_remote_dispatch should finish after writer commits")
            .expect("validate_and_fence_remote_dispatch must survive transient SQLITE_BUSY");
        h.join().unwrap();

        match transition {
            FenceTransition::Fenced {
                ticket_seq,
                locks,
                exclusive,
                ..
            } => {
                assert_eq!(ticket_seq, 10);
                assert_eq!(locks, vec!["maxq".to_string()]);
                assert!(exclusive);
            }
            FenceTransition::CanceledBeforeDispatch => panic!("expected Fenced transition"),
        }

        let fenced_job_id: Option<i64> = locker
            .query_row(
                "SELECT fenced_job_id FROM resource_tickets WHERE seq = 10",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let (phase, units_dir): (Option<String>, Option<String>) = locker
            .query_row(
                "SELECT remote_phase, remote_units_dir FROM jobs WHERE id = 1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(fenced_job_id, Some(1));
        assert_eq!(phase.as_deref(), Some("dispatching"));
        assert_eq!(units_dir.as_deref(), Some("/tmp/remote-units"));
    }

    #[test]
    fn test_emit_job_terminal_notifications_survives_transient_sqlite_busy() {
        let tmp = tempfile::TempDir::new().unwrap();
        let root = tmp.path().join("repo");
        std::fs::create_dir_all(root.join("peerswarm.state/work")).unwrap();
        std::fs::write(
            root.join("peerswarm.toml"),
            r#"
[project]
name = "notify-busy-test"
integration_branch = "dev"
state_dir = "peerswarm.state"
master = "agy"

[health]
auto_nudge_on_mail = false

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"

[peers.codex]
cli = "codex"
vendor = "openai"
model = "gpt-6.2-sol"
"#,
        )
        .unwrap();
        let ws = Workspace::discover(Some(&root)).unwrap();
        let mut locker = crate::db::open_workspace_db(&ws).unwrap();
        let (pid, ticks) = current_pid_and_ticks();
        let now = now_iso();

        locker
            .execute(
                "INSERT INTO jobs (id, name, unit_name, host, peer_id, workdir, locks_json, command, log_path, exit_file, status, notify_master, started_at)
                 VALUES (1, 'busy-timeout-job', 'peerswarm-bt.service', 'local', 'codex', '.', '[\"gpu0\"]', 'true', 'log', 'exit', 'failed', 1, ?1)",
                params![now],
            )
            .unwrap();
        // Record an ungranted released ticket for job #1 so exit 75 attaches the lease-wait hint.
        locker
            .execute(
                "INSERT INTO resource_tickets (seq, resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, job_id, created_at, released_at)
                 VALUES (5, '[\"gpu0\"]', 1, 0, 'released', ?1, ?2, 'codex', 'cmd', 1, ?3, ?3)",
                params![pid, ticks, now],
            )
            .unwrap();
        let rec = get_job(&locker, 1).unwrap();

        let write_tx = locker
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .unwrap();
        let ws_worker = Workspace::discover(Some(&root)).unwrap();
        let db_path = ws.db_path.clone();
        let (tx, rx) = mpsc::channel();
        let rec_worker = rec.clone();
        let h = thread::spawn(move || {
            let conn = crate::db::open_db(&db_path).unwrap();
            conn.busy_timeout(Duration::from_millis(25)).unwrap();
            let res = emit_job_terminal_notifications(
                &ws_worker,
                &conn,
                &rec_worker,
                "failed",
                i64::from(resource::EXIT_WAIT_TIMEOUT),
            );
            let _ = tx.send(res);
        });

        let early = rx.recv_timeout(Duration::from_millis(400));
        assert!(
            matches!(early, Err(mpsc::RecvTimeoutError::Timeout)),
            "emit_job_terminal_notifications must retry SQLITE_BUSY instead of dropping alerts: {early:?}"
        );
        write_tx.commit().unwrap();

        rx.recv_timeout(Duration::from_secs(5))
            .expect("emit_job_terminal_notifications should finish after writer commits")
            .expect("emit_job_terminal_notifications must succeed after transient SQLITE_BUSY");
        h.join().unwrap();

        for peer in ["codex", "agy"] {
            let inbox = mail::inbox(&locker, peer, true, 10).unwrap();
            let alerts: Vec<_> = inbox
                .iter()
                .filter(|m| m.kind == "alert" && m.subject.contains("busy-timeout-job"))
                .collect();
            assert_eq!(
                alerts.len(),
                1,
                "expected exactly 1 failure alert for peer '{peer}', got {}",
                alerts.len()
            );
            assert!(
                alerts[0]
                    .body
                    .contains("Exit 75 can indicate lease wait expiry"),
                "expected exit-75 lease wait expiry hint in alert for '{peer}': {}",
                alerts[0].body
            );
        }

        // Repeating emit_job_terminal_notifications (e.g. a post-commit retry) must remain
        // strictly idempotent with zero duplicate alerts per peer (Review #1747 N1).
        emit_job_terminal_notifications(
            &ws,
            &locker,
            &rec,
            "failed",
            i64::from(resource::EXIT_WAIT_TIMEOUT),
        )
        .expect("repeat emit_job_terminal_notifications must succeed idempotently");
        for peer in ["codex", "agy"] {
            let inbox = mail::inbox(&locker, peer, true, 10).unwrap();
            let alerts: Vec<_> = inbox
                .iter()
                .filter(|m| m.kind == "alert" && m.subject.contains("busy-timeout-job"))
                .collect();
            assert_eq!(
                alerts.len(),
                1,
                "repeat emit_job_terminal_notifications must not duplicate alert for peer '{peer}'"
            );
        }
    }

    #[test]
    fn test_open_remote_exec_db_survives_transient_sqlite_busy() {
        let tmp = tempfile::TempDir::new().unwrap();
        let root = tmp.path().join("repo");
        std::fs::create_dir_all(root.join("peerswarm.state/work")).unwrap();
        let base_toml = r#"
[project]
name = "remote-open-busy-test"
integration_branch = "dev"
state_dir = "peerswarm.state"
master = "agy"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"
"#;
        std::fs::write(root.join("peerswarm.toml"), base_toml).unwrap();
        let ws_init = Workspace::discover(Some(&root)).unwrap();
        let mut locker = crate::db::open_workspace_db(&ws_init).unwrap();

        // Add a new peer in peerswarm.toml so sync_configured_peers must take BEGIN IMMEDIATE on open.
        let updated_toml = format!(
            "{base_toml}\n[peers.codex]\ncli = \"codex\"\nvendor = \"openai\"\nmodel = \"gpt-6.2-sol\"\n"
        );
        std::fs::write(root.join("peerswarm.toml"), &updated_toml).unwrap();

        // Subtest A: Force multiple SQLITE_BUSY retries through open_remote_exec_db_with_cap
        // (25ms per-attempt cap < 400ms writer lock) and verify recovery + 15s busy_timeout restore.
        {
            let write_tx = locker
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .unwrap();
            let ws_worker = Workspace::discover(Some(&root)).unwrap();
            let (tx, rx) = mpsc::channel();
            let h = thread::spawn(move || {
                let res = open_remote_exec_db_with_cap(
                    &ws_worker,
                    Duration::from_secs(5),
                    Duration::from_millis(25),
                );
                let timeout = res
                    .as_ref()
                    .ok()
                    .and_then(|c| crate::db::current_busy_timeout(c).ok());
                let _ = tx.send((res.map(|_| ()), timeout));
            });

            let early = rx.recv_timeout(Duration::from_millis(400));
            assert!(
                matches!(early, Err(mpsc::RecvTimeoutError::Timeout)),
                "open_remote_exec_db_with_cap must retry SQLITE_BUSY past 25ms cap: {early:?}"
            );
            write_tx.commit().unwrap();

            let (res, restored_timeout) = rx
                .recv_timeout(Duration::from_secs(5))
                .expect("open_remote_exec_db_with_cap should finish after writer commits");
            res.expect("open_remote_exec_db_with_cap must survive transient SQLITE_BUSY");
            h.join().unwrap();
            assert_eq!(
                restored_timeout,
                Some(crate::db::DEFAULT_SQLITE_BUSY_TIMEOUT),
                "opened connection must restore default 15s busy_timeout"
            );
            let codex_present: i64 = locker
                .query_row(
                    "SELECT COUNT(*) FROM peers WHERE id = 'codex'",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(codex_present, 1);
        }

        // Subtest B: Direct production open_remote_exec_db survives a transient lock when another
        // peer is added, and bounded open_remote_exec_db_with_cap fails cleanly on persistent lock.
        let third_toml = format!(
            "{updated_toml}\n[peers.claude]\ncli = \"claude\"\nvendor = \"anthropic\"\nmodel = \"claude-opus-5.5\"\n"
        );
        std::fs::write(root.join("peerswarm.toml"), &third_toml).unwrap();
        {
            let write_tx = locker
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .unwrap();
            let ws_fail = Workspace::discover(Some(&root)).unwrap();
            let started = Instant::now();
            let err = open_remote_exec_db_with_cap(
                &ws_fail,
                Duration::from_millis(250),
                Duration::from_millis(50),
            )
            .expect_err("persistent lock past max_wait must fail with SQLITE_BUSY");
            assert!(crate::db::is_sqlite_busy_or_locked(&err));
            assert!(
                started.elapsed() < Duration::from_secs(2),
                "bounded open_remote_exec_db_with_cap must not stall 15s: {:?}",
                started.elapsed()
            );

            let ws_direct = Workspace::discover(Some(&root)).unwrap();
            let (tx, rx) = mpsc::channel();
            let h = thread::spawn(move || {
                let res = open_remote_exec_db(&ws_direct).map(|_| ());
                let _ = tx.send(res);
            });
            let early = rx.recv_timeout(Duration::from_millis(250));
            assert!(
                matches!(early, Err(mpsc::RecvTimeoutError::Timeout)),
                "open_remote_exec_db must wait while write lock is held: {early:?}"
            );
            write_tx.commit().unwrap();
            rx.recv_timeout(Duration::from_secs(5))
                .expect("open_remote_exec_db should finish after writer commits")
                .expect("open_remote_exec_db must succeed after transient SQLITE_BUSY");
            h.join().unwrap();

            let claude_present: i64 = locker
                .query_row(
                    "SELECT COUNT(*) FROM peers WHERE id = 'claude'",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(claude_present, 1);
        }
    }

    #[test]
    fn test_precheck_remote_dispatch_survives_transient_sqlite_busy() {
        let tmp = tempfile::TempDir::new().unwrap();
        let root = tmp.path().join("repo");
        std::fs::create_dir_all(root.join("peerswarm.state/work")).unwrap();
        std::fs::write(
            root.join("peerswarm.toml"),
            r#"
[project]
name = "remote-precheck-busy-test"
integration_branch = "dev"
state_dir = "peerswarm.state"
master = "agy"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"

[resources]
order = ["maxq"]

[resources.definitions.maxq]
capacity = 1
exclusive_default = true
ssh_host = "maxq"
"#,
        )
        .unwrap();
        let ws = Workspace::discover(Some(&root)).unwrap();
        let mut locker = crate::db::open_workspace_db(&ws).unwrap();
        let (pid, ticks) = current_pid_and_ticks();
        let now = now_iso();

        locker
            .execute(
                "INSERT INTO jobs (id, name, unit_name, host, peer_id, workdir, locks_json, command, log_path, exit_file, status, notify_master, started_at, exec_mode, remote_phase, remote_units_dir)
                 VALUES (1, 'remote-precheck-job', 'peerswarm-rp.service', 'maxq', 'agy', '.', '[\"maxq\"]', 'true', 'log', 'exit', 'running', 0, ?1, 'remote_supervised', 'starting', '/tmp/precheck-units')",
                params![now],
            )
            .unwrap();
        locker
            .execute(
                "INSERT INTO resource_tickets (seq, resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, created_at, granted_at)
                 VALUES (10, '[\"maxq\"]', 1, 0, 'held', ?1, ?2, 'agy', 'cmd', ?3, ?3)",
                params![pid, ticks, now],
            )
            .unwrap();
        locker
            .execute(
                "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (10, 'maxq', 0)",
                [],
            )
            .unwrap();

        let make_args = || RemoteExecArgs {
            job_id: 1,
            host: "maxq".to_string(),
            unit_base: "peerswarm-rp".to_string(),
            workdir: ".".to_string(),
            expected_db: ws.db_path.clone(),
            exclusive: true,
            stop_grace_secs: 30,
            command: vec!["true".to_string()],
        };

        // Subtest A: ReadyToDispatch under transient SQLITE_BUSY past 25ms busy_timeout.
        {
            let write_tx = locker
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .unwrap();
            let ws_worker = Workspace::discover(Some(&root)).unwrap();
            let db_path = ws.db_path.clone();
            let args_worker = make_args();
            let (tx, rx) = mpsc::channel();
            let h = thread::spawn(move || {
                let conn = crate::db::open_db(&db_path).unwrap();
                conn.busy_timeout(Duration::from_millis(25)).unwrap();
                let res = precheck_remote_dispatch_with_ticket(&ws_worker, &conn, &args_worker, 10);
                let _ = tx.send(res);
            });

            let early = rx.recv_timeout(Duration::from_millis(400));
            assert!(
                matches!(early, Err(mpsc::RecvTimeoutError::Timeout)),
                "precheck_remote_dispatch must retry SQLITE_BUSY instead of failing early: {early:?}"
            );
            write_tx.commit().unwrap();

            let transition = rx
                .recv_timeout(Duration::from_secs(5))
                .expect("precheck_remote_dispatch should finish after writer commits")
                .expect("precheck_remote_dispatch must survive transient SQLITE_BUSY");
            h.join().unwrap();

            match transition {
                PreCheckTransition::ReadyToDispatch {
                    ticket_seq,
                    existing_remote_units_dir,
                } => {
                    assert_eq!(ticket_seq, 10);
                    assert_eq!(
                        existing_remote_units_dir.as_deref(),
                        Some("/tmp/precheck-units")
                    );
                }
                PreCheckTransition::CanceledBeforeDispatch => {
                    panic!("expected ReadyToDispatch transition");
                }
            }
        }

        // Subtest B: Cancellation committed by the blocking writer is observed cleanly after retry.
        {
            let write_tx = locker
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .unwrap();
            write_tx
                .execute("UPDATE jobs SET cancel_requested = 1 WHERE id = 1", [])
                .unwrap();
            let ws_worker = Workspace::discover(Some(&root)).unwrap();
            let db_path = ws.db_path.clone();
            let args_worker = make_args();
            let (tx, rx) = mpsc::channel();
            let h = thread::spawn(move || {
                let conn = crate::db::open_db(&db_path).unwrap();
                conn.busy_timeout(Duration::from_millis(25)).unwrap();
                let res = precheck_remote_dispatch_with_ticket(&ws_worker, &conn, &args_worker, 10);
                let _ = tx.send(res);
            });

            let early = rx.recv_timeout(Duration::from_millis(400));
            assert!(
                matches!(early, Err(mpsc::RecvTimeoutError::Timeout)),
                "precheck_remote_dispatch must retry SQLITE_BUSY before checking cancellation: {early:?}"
            );
            write_tx.commit().unwrap();

            let transition = rx
                .recv_timeout(Duration::from_secs(5))
                .expect("precheck_remote_dispatch should finish after cancellation commits")
                .expect("precheck_remote_dispatch must survive SQLITE_BUSY on cancel path");
            h.join().unwrap();

            assert!(
                matches!(transition, PreCheckTransition::CanceledBeforeDispatch),
                "expected CanceledBeforeDispatch, got {transition:?}"
            );
            let (status, phase): (String, Option<String>) = locker
                .query_row(
                    "SELECT status, remote_phase FROM jobs WHERE id = 1",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .unwrap();
            assert_eq!(status, "stopped");
            assert_eq!(phase.as_deref(), Some("terminal"));
        }
    }

    fn setup_oomd_diag_fixture(
        tmp: &tempfile::TempDir,
        name: &str,
        started_at: &str,
    ) -> (Workspace, Connection, i64, PathBuf) {
        let root = tmp.path().join("repo");
        std::fs::create_dir_all(root.join("peerswarm.state/work/data/2026/12/27")).unwrap();
        let cfg = r#"
[project]
name = "oomd-diag-test"
integration_branch = "dev"
state_dir = "peerswarm.state"
master = "agy"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"

[peers.claude]
cli = "claude"
vendor = "anthropic"
model = "claude-opus-5-6"
"#;
        std::fs::write(root.join("peerswarm.toml"), cfg).unwrap();
        let ws = Workspace::discover(Some(&root)).unwrap();
        let conn = crate::db::open_db(&ws.db_path).unwrap();
        let rel_log = format!("data/2026/12/27/job-{name}.log");
        let full_log = ws.work_dir.join(&rel_log);
        std::fs::write(
            &full_log,
            format!("[peerswarm-job #1 peerswarm-{name}.service] started {started_at}\n"),
        )
        .unwrap();
        conn.execute(
            "INSERT INTO jobs (name, unit_name, host, peer_id, workdir, locks_json, command, log_path, exit_file, status, notify_master, started_at, exec_mode)
             VALUES (?1, ?2, 'local', 'claude', ?3, '[]', 'echo run', ?4, '', 'running', 0, ?5, 'local')",
            params![
                name,
                format!("peerswarm-{name}.service"),
                root.display().to_string(),
                rel_log,
                started_at,
            ],
        )
        .unwrap();
        let job_id = conn.last_insert_rowid();
        (ws, conn, job_id, full_log)
    }

    fn recent_oomd_kill_line(scope_path: &str, age_secs: i64) -> String {
        let ts = (Utc::now() - chrono::Duration::seconds(age_secs)).to_rfc3339();
        format!(
            "{ts} raptor systemd-oomd[1070]: Killed {scope_path} due to memory pressure for /cuteafd.slice/cuteafd-containers.slice being 67.27% > 60.00% for > 20s with reclaim activity"
        )
    }

    #[test]
    fn oomd_diag_distinguishes_job_unit_vs_nearby_container_and_rejects_old_or_unrelated() {
        // 1. Exact job-unit match on exit 137 AND on exit 1 (must NEVER say "container"!).
        for exit_code in [137_i64, 1_i64] {
            let tmp = tempfile::TempDir::new().unwrap();
            let started = (Utc::now() - chrono::Duration::minutes(20)).to_rfc3339();
            let slug = format!("unit-hit-{exit_code}");
            let (ws, conn, job_id, log_path) = setup_oomd_diag_fixture(&tmp, &slug, &started);
            let unit_line = recent_oomd_kill_line(
                &format!("/user.slice/user-1000.slice/user@1000.service/app.slice/peerswarm-{slug}.service"),
                5,
            );
            let rec = mark_job_finished_with_oomd_probe(
                &ws,
                &conn,
                job_id,
                exit_code,
                None,
                |since, until, _dl| {
                    assert!(until > since);
                    Some(format!("{unit_line}\n"))
                },
            )
            .unwrap();
            assert_eq!(rec.status, "failed");
            assert_eq!(rec.exit_code, Some(exit_code));
            let log_text = std::fs::read_to_string(&log_path).unwrap();
            assert!(
                log_text.contains("systemd-oomd killed this job's systemd unit"),
                "exit={exit_code} exact unit kill must name job's systemd unit, got:\n{log_text}"
            );
            assert!(
                !log_text.contains("killed a nearby container")
                    && !log_text.contains("nearby container kill"),
                "exact unit kill must NOT be labeled as a container kill:\n{log_text}"
            );
            let inbox = mail::inbox(&conn, "claude", true, 10).unwrap();
            let alert = inbox
                .iter()
                .find(|m| m.kind == "alert" && m.subject.contains(&slug))
                .expect("expected failure alert mail");
            assert!(alert
                .body
                .contains("systemd-oomd killed this job's systemd unit"));
        }

        // 2. Nearby container kill within trailing 90s exit window on exit 137 AND exit 1.
        for exit_code in [137_i64, 1_i64] {
            let tmp = tempfile::TempDir::new().unwrap();
            let started = (Utc::now() - chrono::Duration::minutes(20)).to_rfc3339();
            let slug = format!("nearby-ctr-{exit_code}");
            let (ws, conn, job_id, log_path) = setup_oomd_diag_fixture(&tmp, &slug, &started);
            let ctr_line = recent_oomd_kill_line(
                "/cuteafd.slice/cuteafd-containers.slice/docker-04d048ffe46eaee0608dbea58fe3c43d7e8ad3462ddaa5e60eef0e6148c031b8.scope",
                4,
            );
            let tmux_line = recent_oomd_kill_line(
                "/user.slice/user-1000.slice/user@1000.service/tmux-spawn-abc.scope",
                2,
            );
            mark_job_finished_with_oomd_probe(&ws, &conn, job_id, exit_code, None, |_, _, _| {
                Some(format!("{tmux_line}\n{ctr_line}\n"))
            })
            .unwrap();
            let log_text = std::fs::read_to_string(&log_path).unwrap();
            assert!(
                log_text.contains("nearby container") && log_text.contains("container ownership unverified"),
                "exit={exit_code} container fallback must clearly mark unverified nearby container:\n{log_text}"
            );
            assert!(log_text.contains("docker-04d048ff"));
            assert!(
                !log_text.contains("tmux-spawn-abc.scope"),
                "must never include arbitrary tmux host unit kills:\n{log_text}"
            );
        }

        // 3. Exit 137 MUST reject an old container kill from hours earlier in the same long job
        //    AND MUST reject an arbitrary tmux host unit kill even 2 seconds before exit!
        {
            let tmp = tempfile::TempDir::new().unwrap();
            let started = (Utc::now() - chrono::Duration::hours(2)).to_rfc3339();
            let (ws, conn, job_id, log_path) = setup_oomd_diag_fixture(&tmp, "long-137", &started);
            let old_ctr = recent_oomd_kill_line(
                "/cuteafd.slice/cuteafd-containers.slice/docker-old000000000000000000000000000000000000000000000000000000000000.scope",
                3600,
            );
            let recent_tmux = recent_oomd_kill_line(
                "/user.slice/user-1000.slice/user@1000.service/tmux-spawn-xyz.scope",
                2,
            );
            mark_job_finished_with_oomd_probe(&ws, &conn, job_id, 137, None, |_, _, _| {
                Some(format!("{old_ctr}\n{recent_tmux}\n"))
            })
            .unwrap();
            let log_text = std::fs::read_to_string(&log_path).unwrap();
            assert!(
                log_text.contains("no matching systemd-oomd entry"),
                "stale container kill & tmux kill must NOT match on exit 137:\n{log_text}"
            );
            assert!(!log_text.contains("docker-old000"));
            assert!(!log_text.contains("tmux-spawn-xyz.scope"));
        }

        // 4. Non-137 failure with only unrelated tmux kill or stale container kill stays silent.
        {
            let tmp = tempfile::TempDir::new().unwrap();
            let started = (Utc::now() - chrono::Duration::hours(2)).to_rfc3339();
            let (ws, conn, job_id, log_path) =
                setup_oomd_diag_fixture(&tmp, "normal-exit-1", &started);
            let old_ctr = recent_oomd_kill_line(
                "/cuteafd.slice/cuteafd-containers.slice/docker-old000000000000000000000000000000000000000000000000000000000000.scope",
                3600,
            );
            let recent_tmux = recent_oomd_kill_line(
                "/user.slice/user-1000.slice/user@1000.service/tmux-spawn-abc.scope",
                2,
            );
            mark_job_finished_with_oomd_probe(&ws, &conn, job_id, 1, None, |_, _, _| {
                Some(format!("{old_ctr}\n{recent_tmux}\n"))
            })
            .unwrap();
            let log_text = std::fs::read_to_string(&log_path).unwrap();
            assert!(
                !log_text.contains("diagnostic:") && !log_text.contains("systemd-oomd:"),
                "unrelated/stale kills must not pollute ordinary exit 1 log:\n{log_text}"
            );
        }
    }

    #[test]
    fn oomd_diag_respects_caller_deadline_skip_and_cap() {
        use std::os::unix::fs::PermissionsExt;

        // 1. Expired or sub-50ms caller deadline MUST skip the probe entirely.
        let tmp = tempfile::TempDir::new().unwrap();
        let started = now_iso();
        let (ws, conn, job_id, log_path) = setup_oomd_diag_fixture(&tmp, "dl-expired", &started);
        let mut called = false;
        let rec = mark_job_finished_with_oomd_probe(
            &ws,
            &conn,
            job_id,
            137,
            Some(Instant::now() + Duration::from_millis(10)),
            |_, _, _| {
                called = true;
                Some(String::new())
            },
        )
        .unwrap();
        assert!(
            !called,
            "expired/tiny caller deadline must skip journalctl probe"
        );
        assert_eq!(rec.status, "failed");
        assert_eq!(rec.exit_code, Some(137));
        let log_text = std::fs::read_to_string(&log_path).unwrap();
        assert!(
            log_text.contains("systemd-oomd journal not checked or unavailable"),
            "skipped probe must not falsely claim 'no matching entry':\n{log_text}"
        );

        // 2. Tight caller deadline (180ms) caps a slow journalctl binary well below the 2s default.
        let tmp2 = tempfile::TempDir::new().unwrap();
        let (ws2, conn2, job_id2, log_path2) =
            setup_oomd_diag_fixture(&tmp2, "dl-capped", &started);
        let slow_bin = tmp2.path().join("slow-journalctl");
        std::fs::write(&slow_bin, "#!/usr/bin/env bash\nsleep 30\n").unwrap();
        std::fs::set_permissions(&slow_bin, std::fs::Permissions::from_mode(0o755)).unwrap();
        let caller_dl = Instant::now() + Duration::from_millis(180);
        let t0 = Instant::now();
        let rec2 = mark_job_finished_with_oomd_probe(
            &ws2,
            &conn2,
            job_id2,
            137,
            Some(caller_dl),
            |since, until, probe_dl| {
                assert!(probe_dl <= caller_dl);
                query_local_oomd_journal_with_bin(
                    slow_bin.to_str().unwrap(),
                    since,
                    until,
                    probe_dl,
                )
            },
        )
        .unwrap();
        let elapsed = t0.elapsed();
        assert!(
            elapsed < Duration::from_millis(1200),
            "slow journalctl probe must honor caller deadline, took {elapsed:?}"
        );
        assert_eq!(rec2.status, "failed");
        assert_eq!(rec2.exit_code, Some(137));
        let log_text2 = std::fs::read_to_string(&log_path2).unwrap();
        assert!(log_text2.contains("systemd-oomd journal not checked or unavailable"));
    }

    #[test]
    fn oomd_journal_query_requests_newest_first_and_degrades_cleanly() {
        use std::os::unix::fs::PermissionsExt;
        let tmp = tempfile::TempDir::new().unwrap();

        // 1. Missing binary -> None cleanly.
        let missing = tmp.path().join("no-such-journalctl");
        assert!(query_local_oomd_journal_with_bin(
            missing.to_str().unwrap(),
            1000,
            1010,
            Instant::now() + Duration::from_secs(2),
        )
        .is_none());

        // 2. Non-zero exit -> None cleanly.
        let fail_bin = tmp.path().join("fail-journalctl");
        std::fs::write(&fail_bin, "#!/usr/bin/env bash\nexit 1\n").unwrap();
        std::fs::set_permissions(&fail_bin, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert!(query_local_oomd_journal_with_bin(
            fail_bin.to_str().unwrap(),
            1000,
            1010,
            Instant::now() + Duration::from_secs(2),
        )
        .is_none());

        // 3. Empty stdout -> Some("") -> None parsed.
        let empty_bin = tmp.path().join("empty-journalctl");
        std::fs::write(&empty_bin, "#!/usr/bin/env bash\nexit 0\n").unwrap();
        std::fs::set_permissions(&empty_bin, std::fs::Permissions::from_mode(0o755)).unwrap();
        let raw_empty = query_local_oomd_journal_with_bin(
            empty_bin.to_str().unwrap(),
            1000,
            1010,
            Instant::now() + Duration::from_secs(2),
        )
        .expect("empty journalctl output");
        assert!(parse_oomd_kill_lines(&raw_empty, "job.service", 4, None).is_none());

        // 4. Reverse (`-r -n 128`) argv verified + newest-first lines restored chronologically.
        let args_out = tmp.path().join("argv.txt");
        let ok_bin = tmp.path().join("ok-journalctl");
        let reversed_journal = "\
2026-12-27T06:51:19+08:00 raptor systemd-oomd[1070]: Killed /cuteafd.slice/cuteafd-containers.slice/docker-newer0000000000000000000000000000000000000000000000000000000000.scope due to memory pressure
2026-12-27T06:51:15+08:00 raptor systemd-oomd[1070]: Killed /cuteafd.slice/cuteafd-containers.slice/docker-older0000000000000000000000000000000000000000000000000000000000.scope due to memory pressure
";
        std::fs::write(
            &ok_bin,
            format!(
                "#!/usr/bin/env bash\nprintf '%s\\n' \"$@\" > {}\ncat <<'EOF'\n{reversed_journal}EOF\n",
                shell_quote(args_out.to_str().unwrap())
            ),
        )
        .unwrap();
        std::fs::set_permissions(&ok_bin, std::fs::Permissions::from_mode(0o755)).unwrap();
        let raw_ok = query_local_oomd_journal_with_bin(
            ok_bin.to_str().unwrap(),
            1798325470,
            1798325490,
            Instant::now() + Duration::from_secs(2),
        )
        .expect("ok journalctl output");
        let argv_seen: Vec<String> = std::fs::read_to_string(&args_out)
            .unwrap()
            .lines()
            .map(String::from)
            .collect();
        assert_eq!(
            argv_seen,
            vec![
                "-u",
                "systemd-oomd",
                "--since",
                "@1798325470",
                "--until",
                "@1798325490",
                "-r",
                "-n",
                OOMD_JOURNAL_MAX_LINES,
                "--no-pager",
                "-o",
                "short-iso",
            ]
        );
        let (kind, parsed) = parse_oomd_kill_lines(&raw_ok, "peerswarm-ling33.service", 4, None)
            .expect("expected nearby container match");
        assert_eq!(kind, OomdKillMatchKind::NearbyContainer);
        assert_eq!(parsed.len(), 2);
        assert!(parsed[0].contains("docker-older"));
        assert!(parsed[1].contains("docker-newer"));
    }

    #[test]
    fn parse_systemd_exec_exit_code_preserves_sigkill_and_oom_kill() {
        let mut killed_num = HashMap::new();
        killed_num.insert("ExecMainCode".into(), "2".into());
        killed_num.insert("ExecMainStatus".into(), "9".into());
        assert_eq!(parse_systemd_exec_exit_code(&killed_num), Some(137));

        let mut killed_str = HashMap::new();
        killed_str.insert("ExecMainCode".into(), "killed".into());
        killed_str.insert("ExecMainStatus".into(), "15".into());
        assert_eq!(parse_systemd_exec_exit_code(&killed_str), Some(143));

        let mut oom_res = HashMap::new();
        oom_res.insert("ExecMainCode".into(), "0".into());
        oom_res.insert("ExecMainStatus".into(), "0".into());
        oom_res.insert("Result".into(), "oom-kill".into());
        assert_eq!(parse_systemd_exec_exit_code(&oom_res), Some(137));

        let mut normal = HashMap::new();
        normal.insert("ExecMainCode".into(), "1".into());
        normal.insert("ExecMainStatus".into(), "3".into());
        normal.insert("Result".into(), "exit-code".into());
        assert_eq!(parse_systemd_exec_exit_code(&normal), Some(3));
    }

    #[test]
    fn oomd_query_windows_bounds_container_fallback_to_exit_window() {
        let started = "2026-12-26T20:00:00Z";
        let finished = "2026-12-26T22:51:23Z";
        let w = oomd_query_windows(started, finished).unwrap();
        let started_ts = DateTime::parse_from_rfc3339(started).unwrap().timestamp();
        let finished_ts = DateTime::parse_from_rfc3339(finished).unwrap().timestamp();
        assert_eq!(w.query_since, started_ts - 2);
        assert_eq!(w.query_until, finished_ts + 5);
        assert_eq!(
            w.container_since,
            finished_ts - OOMD_CONTAINER_LOOKBACK_SECS
        );
        assert_eq!(w.container_until, finished_ts + 5);
        assert!(w.container_since > w.query_since);
        assert!(oomd_query_windows("not-a-timestamp", finished).is_none());
    }

    #[test]
    fn remote_unit_command_keeps_control_group_kill_mode() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(
            tmp.path().join("peerswarm.toml"),
            "[project]\nname=\"fixture\"\nmaster=\"agy\"\n[peers.agy]\ncli=\"agy\"\nvendor=\"google\"\nmodel=\"m\"\n",
        )
        .unwrap();
        let ws = Workspace::load_from_root(tmp.path().to_path_buf()).unwrap();
        let layout = RemoteLayout {
            remote_units_dir: "/tmp/remote-units".into(),
            remote_repo_root: None,
            remote_state_dir: None,
        };
        let lease = RemoteLeaseEnv {
            locks_csv: "maxq-build",
            fence_id: "17:3",
            remote_host: "maxq",
            claim_dir: "/tmp/remote-units/u1.claim",
            parent_alloc_slots_json: "{\"maxq-build\":[0]}",
            parent_exclusive: false,
            parent_release_by_epoch: None,
            compat_prefix: None,
            default_build_jobs: None,
        };
        let supervised = build_remote_unit_command(
            &ws,
            "maxq",
            WorkerCompatPolicy::Legacy,
            &layout,
            "/tmp/wd",
            "u1-r1-0123456789abcdef0123456789abcdef",
            "sleep 10",
            true,
            60,
            Some(&lease),
            17,
            None,
        );
        assert!(
            supervised.contains("--property=KillMode=control-group"),
            "remote supervised worker unit must keep KillMode=control-group: {supervised}"
        );
        assert!(
            !supervised.contains("--property=KillMode=mixed"),
            "remote supervised worker unit must not use KillMode=mixed: {supervised}"
        );

        let direct = build_remote_unit_command(
            &ws,
            "maxq",
            WorkerCompatPolicy::Legacy,
            &layout,
            "/tmp/wd",
            "u2-r1-0123456789abcdef0123456789abcdef",
            "sleep 10",
            false,
            60,
            None,
            18,
            None,
        );
        assert!(
            direct.contains("--property=KillMode=control-group"),
            "remote direct worker unit must keep KillMode=control-group: {direct}"
        );
        assert!(
            !direct.contains("--property=KillMode=mixed"),
            "remote direct worker unit must not use KillMode=mixed: {direct}"
        );
    }
}
