use crate::config::Workspace;
use crate::db::log_event;
use crate::models::{now_epoch, now_iso, ResourceTicket};
use crate::proc_util::{
    ancestor_pids, current_pid_and_ticks, is_process_alive, set_nice, signal_process_group,
};
use anyhow::{bail, Context, Result};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde::Serialize;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::os::fd::AsRawFd;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::sync::atomic::{AtomicI32, Ordering};
use std::thread;
use std::time::{Duration, Instant};

pub use crate::exclusive_hosts::{
    exclusive_hosts, ExclusiveHostEntry, ExclusiveHostsOptions, ExclusiveHostsReport,
};

pub const EXIT_WAIT_TIMEOUT: i32 = 75;
pub const EXIT_NESTED_REFUSED: i32 = 77;
pub const EXIT_WORKER_LEASE_REFUSED: i32 = EXIT_NESTED_REFUSED;
pub const EXIT_PREFLIGHT_FAILED: i32 = 78;
pub const EXIT_MAX_RUN_OVERRAN: i32 = 124;

static RECEIVED_SIGNAL: AtomicI32 = AtomicI32::new(0);

extern "C" fn handle_signal(sig: libc::c_int) {
    RECEIVED_SIGNAL.store(sig, Ordering::SeqCst);
}

fn install_signal_handlers() {
    RECEIVED_SIGNAL.store(0, Ordering::SeqCst);
    unsafe {
        let mut sa: libc::sigaction = std::mem::zeroed();
        sa.sa_sigaction = handle_signal as *const () as usize;
        libc::sigemptyset(&mut sa.sa_mask);
        sa.sa_flags = 0;
        libc::sigaction(libc::SIGTERM, &sa, std::ptr::null_mut());
        libc::sigaction(libc::SIGINT, &sa, std::ptr::null_mut());
        libc::sigaction(libc::SIGHUP, &sa, std::ptr::null_mut());
    }
}

pub const DEFAULT_MAX_CPU_PSI_AVG10: f64 = 10.0;
pub const DEFAULT_MAX_MEM_PSI_AVG10: f64 = 5.0;
/// Single uniform interval between host PSI probes while waiting on pressure or unreadable PSI (N2).
const PRESSURE_PROBE_INTERVAL: Duration = Duration::from_secs(2);
/// Max probe timeout per remote PSI check (further clamped to remaining `--wait` budget, N2).
const PRESSURE_PROBE_MAX_TIMEOUT: Duration = Duration::from_secs(6);
/// Hard cap on stdout/stderr bytes buffered from a remote PSI probe (N1).
const PRESSURE_PROBE_MAX_BYTES: usize = 16 * 1024;
/// Number of retries after an initial unreadable PSI probe before granting with a warning (I3).
const MAX_UNREADABLE_PSI_RETRIES: u32 = 2;
/// Bounded retry limits for transient SQLITE_BUSY/SQLITE_LOCKED during ticket release/reap.
const RELEASE_BUSY_MAX_RETRIES: u32 = 8;
const RELEASE_BUSY_MAX_WAIT: Duration = Duration::from_secs(10);
const REAP_BUSY_MAX_RETRIES: u32 = 10;
const REAP_BUSY_MAX_WAIT: Duration = Duration::from_secs(15);
/// Short cleanup retry budget when a wait-loop deadline expires while DB is still locked.
const TIMEOUT_CLEANUP_MAX_RETRIES: u32 = 2;
const TIMEOUT_CLEANUP_MAX_WAIT: Duration = Duration::from_millis(500);
/// Short busy_timeout cap for single-shot `--wait 0` attempts so a brief unrelated writer or
/// filesystem stall does not cause spurious SQLITE_BUSY while a persistent lock still fails promptly.
pub(crate) const SINGLE_SHOT_BUSY_CAP: Duration = Duration::from_secs(2);
/// Minimum interval between repeated stderr logs for transient SQLite busy retries.
const BUSY_LOG_INTERVAL: Duration = Duration::from_secs(15);

fn sleep_interruptible(dur: Duration) {
    let _ = crate::db::sleep_interruptible_flag(dur, &RECEIVED_SIGNAL);
}

/// Build an interruptible retry sleeper for bounded DB retries in `resource.rs`:
/// - When no signal has been received yet, a fresh SIGTERM/SIGINT/SIGHUP aborts retries promptly.
/// - When a signal was already received before cleanup began, bounded teardown retries still run
///   within their short budget instead of immediately aborting and leaking the ticket.
fn make_resource_retry_sleep() -> impl FnMut(Duration) -> bool {
    let stop_on_signal = RECEIVED_SIGNAL.load(Ordering::SeqCst) == 0;
    move |dur: Duration| {
        if stop_on_signal {
            crate::db::sleep_interruptible_flag(dur, &RECEIVED_SIGNAL)
        } else {
            if !dur.is_zero() {
                thread::sleep(dur);
            }
            false
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PsiSample {
    pub cpu_avg10: f64,
    pub mem_avg10: f64,
}

/// Human-readable host label for the local coordinator host (e.g., `"raptor"` when
/// `telemetry.host_aliases` maps `local -> raptor`, else `coordinator_host`, else `"local"`).
pub fn local_coordinator_host_label(ws: &Workspace) -> String {
    let aliased = ws.canonicalize_host_name("local");
    if !aliased.is_empty() && aliased != "local" {
        return aliased;
    }
    if let Some(ref ch) = ws.coordinator_host {
        let trimmed = ch.trim();
        if !trimmed.is_empty() {
            return ws.canonicalize_host_name(trimmed);
        }
    }
    "local".to_string()
}

/// Canonical remote host owning a configured resource (`None` = local coordinator host).
pub fn resource_owner_host(ws: &Workspace, res_name: &str) -> Option<String> {
    ws.config
        .resources
        .definitions
        .get(res_name)
        .and_then(|d| d.ssh_host.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| ws.canonicalize_host_name(s))
}

fn is_reserved_local_resource(res_name: &str) -> bool {
    matches!(res_name, "build" | "cpu-gate" | "gpu0" | "gpu1" | "sparks")
}

/// Return true if resource `res_name` belongs to remote `target_canon` (either via explicit
/// `ssh_host`, or — for legacy minimal configs without `ssh_host` — matching resource name when
/// not a reserved coordinator-local lock like `build`/`cpu-gate`/`gpu0`/`gpu1`/`sparks`).
fn resource_belongs_to_remote_host(ws: &Workspace, res_name: &str, target_canon: &str) -> bool {
    if let Some(owner) = resource_owner_host(ws, res_name) {
        return owner == target_canon;
    }
    !is_reserved_local_resource(res_name) && ws.canonicalize_host_name(res_name) == target_canon
}

/// Return all configured resource lock names valid for `target_host`, in canonical order.
pub fn valid_locks_for_host(ws: &Workspace, target_host: &str) -> Vec<String> {
    let target_canon = ws.canonicalize_host_name(target_host);
    let mut names: Vec<String> = ws.config.resources.order.clone();
    for k in ws.config.resources.definitions.keys() {
        if !names.contains(k) {
            names.push(k.clone());
        }
    }
    names
        .into_iter()
        .filter(|name| resource_belongs_to_remote_host(ws, name, &target_canon))
        .collect()
}

fn is_build_capable_resource(ws: &Workspace, res_name: &str) -> bool {
    if res_name.ends_with("-build") || res_name == "build" {
        return true;
    }
    ws.config
        .resources
        .definitions
        .get(res_name)
        .map(|d| d.capacity > 1 || d.default_build_jobs.is_some())
        .unwrap_or(false)
}

/// Fail-closed multi-lock check (Item #85 / Review #216 I1):
/// Refuse any request combining a `pressure_check` resource with any other lock so pressure
/// delays on one host can never hold up unrelated resources in FIFO order.
pub fn validate_pressure_lock_combination(
    ws: &Workspace,
    canonical_locks: &[String],
) -> Result<()> {
    if canonical_locks.len() <= 1 {
        return Ok(());
    }
    let pressure_locks: Vec<&str> = canonical_locks
        .iter()
        .filter(|r| {
            ws.config
                .resources
                .definitions
                .get(r.as_str())
                .and_then(|d| d.pressure_check)
                .unwrap_or(false)
        })
        .map(String::as_str)
        .collect();
    if pressure_locks.is_empty() {
        return Ok(());
    }
    bail!(
        "refused multi-lock request [{}]: pressure-checked resource(s) [{}] cannot be combined with other locks (pressure delays on one host must not hold up unrelated resources; request each lock separately)",
        canonical_locks.join(", "),
        pressure_locks.join(", ")
    );
}

/// Fail-closed host-scoped lock validation for `peerswarm job run --host <remote>` (Item #85).
///
/// Rejects coordinator-local locks (`ssh_host = None`, e.g. `build`, `cpu-gate`, `gpu0`, `gpu1`,
/// `sparks`) and locks owned by a different remote host (e.g. `--host maxq --locks kakapo`) so
/// remote jobs can never starve the coordinator's local build pool or lock another host's leases.
pub fn validate_locks_for_remote_host(
    ws: &Workspace,
    target_host: &str,
    canonical_locks: &[String],
) -> Result<()> {
    if canonical_locks.is_empty() {
        return Ok(());
    }
    let local_label = local_coordinator_host_label(ws);
    let target_canon = ws.canonicalize_host_name(target_host);
    if target_canon.is_empty()
        || target_canon == "local"
        || target_canon == "localhost"
        || target_canon == local_label
    {
        return Ok(());
    }

    let mut rejected: Vec<(&str, String)> = Vec::new();
    for res in canonical_locks {
        if !resource_belongs_to_remote_host(ws, res, &target_canon) {
            let owner_desc = match resource_owner_host(ws, res) {
                Some(h) => format!("'{h}'"),
                None => {
                    if local_label == "local" {
                        "local coordinator".to_string()
                    } else {
                        format!("{local_label} (local coordinator)")
                    }
                }
            };
            rejected.push((res.as_str(), owner_desc));
        }
    }
    if rejected.is_empty() {
        return Ok(());
    }

    let bad_names: Vec<&str> = rejected.iter().map(|(n, _)| *n).collect();
    let reasons: Vec<String> = rejected
        .iter()
        .map(|(n, owner)| format!("lock '{n}' belongs to {owner}"))
        .collect();
    let valid = valid_locks_for_host(ws, target_host);
    let (build_locks, exclusive_locks): (Vec<String>, Vec<String>) = valid
        .into_iter()
        .partition(|name| is_build_capable_resource(ws, name));
    let requested_compile_lock = rejected
        .iter()
        .any(|(n, _)| matches!(*n, "build" | "cpu-gate"));

    // Review #216 N3: never suggest an exclusive/GPU lock for CPU compiles, tailor guidance for
    // build hosts vs serving/exclusive hosts, and always note omitting `--locks` gives no protection.
    let suggestion = if requested_compile_lock {
        if !build_locks.is_empty() {
            format!(
                "For CPU/build work on '{target_canon}', use its build lock(s): {} (do not use exclusive/GPU locks for compiles; omitting --locks provides no concurrency protection).",
                build_locks.join(", ")
            )
        } else if !exclusive_locks.is_empty() {
            format!(
                "No build lock is configured for '{target_canon}' (do not use exclusive/GPU lock(s) [{}] for CPU compiles; configure a dedicated counting build lock with ssh_host = \"{target_canon}\" in peerswarm.toml, noting that omitting --locks provides no concurrency protection).",
                exclusive_locks.join(", ")
            )
        } else {
            format!(
                "No locks are configured for '{target_canon}' in peerswarm.toml (define a [resources.definitions.<name>] entry with ssh_host = \"{target_canon}\"; omitting --locks provides no concurrency protection)."
            )
        }
    } else if !build_locks.is_empty() || !exclusive_locks.is_empty() {
        let mut parts = Vec::new();
        if !build_locks.is_empty() {
            parts.push(format!("build lock(s): {}", build_locks.join(", ")));
        }
        if !exclusive_locks.is_empty() {
            parts.push(format!(
                "exclusive/GPU lock(s): {}",
                exclusive_locks.join(", ")
            ));
        }
        format!(
            "Configured lock(s) for '{target_canon}': {} (omitting --locks provides no concurrency protection).",
            parts.join("; ")
        )
    } else {
        format!(
            "No locks are configured for '{target_canon}' in peerswarm.toml (define a [resources.definitions.<name>] entry with ssh_host = \"{target_canon}\"; omitting --locks provides no concurrency protection)."
        )
    };
    bail!(
        "refused --locks [{}] for remote --host {}: {}, not '{}'. {}",
        bad_names.join(", "),
        target_host,
        reasons.join("; "),
        target_canon,
        suggestion
    );
}

/// Compute the strictest configured default `CARGO_BUILD_JOBS` env cap across all held resources.
/// Note: this sets a default env cap, not a hard limit (`cargo -j N` or an inner script setting
/// `CARGO_BUILD_JOBS` still overrides it).
pub fn effective_default_build_jobs(ws: &Workspace, resources: &[String]) -> Option<u32> {
    resources
        .iter()
        .filter_map(|r| ws.config.resources.definitions.get(r))
        .filter_map(|d| d.default_build_jobs)
        .filter(|&n| n > 0)
        .min()
}

/// Clamp an optional existing `CARGO_BUILD_JOBS` value against `max_jobs`:
/// preserves a lower positive caller value (`<= max_jobs`), otherwise applies `max_jobs`.
pub fn clamp_build_jobs(existing: Option<&str>, max_jobs: u32) -> u32 {
    match existing
        .map(str::trim)
        .and_then(|s| s.parse::<u32>().ok())
        .filter(|&n| n > 0)
    {
        Some(n) if n <= max_jobs => n,
        _ => max_jobs,
    }
}

/// Parse `avg10=<val>` from the `some` line of Linux `/proc/pressure/{cpu,memory}`.
/// Returns an explicit error reason when missing, malformed, NaN, infinite, or negative (I3).
pub fn parse_psi_some_avg10(text: &str) -> std::result::Result<f64, String> {
    for line in text.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with("some ") {
            for tok in trimmed.split_whitespace().skip(1) {
                if let Some(val) = tok.strip_prefix("avg10=") {
                    let parsed = val
                        .parse::<f64>()
                        .map_err(|_| format!("malformed avg10 value {:?}", val))?;
                    if !parsed.is_finite() {
                        return Err(format!("non-finite avg10 value {:?}", val));
                    }
                    if parsed < 0.0 {
                        return Err(format!("negative avg10 value {:?}", val));
                    }
                    return Ok(parsed);
                }
            }
            return Err("missing avg10= field on PSI 'some' line".to_string());
        }
    }
    Err("missing PSI 'some' line".to_string())
}

/// Parse stdout from `# PEERSWARM_PSI_PROBE` (`CPU:...` / `MEM:...` lines).
/// Both CPU and memory `some avg10` values are required; missing or invalid values fail (I3).
pub fn parse_remote_psi_output(stdout: &str) -> std::result::Result<PsiSample, String> {
    let mut cpu_line: Option<&str> = None;
    let mut mem_line: Option<&str> = None;
    for line in stdout.lines() {
        if let Some(rest) = line.strip_prefix("CPU:") {
            cpu_line = Some(rest);
        } else if let Some(rest) = line.strip_prefix("MEM:") {
            mem_line = Some(rest);
        }
    }
    let cpu_raw = cpu_line.ok_or_else(|| "missing CPU PSI line in probe output".to_string())?;
    let mem_raw = mem_line.ok_or_else(|| "missing memory PSI line in probe output".to_string())?;
    let cpu_avg10 =
        parse_psi_some_avg10(cpu_raw).map_err(|e| format!("unreadable CPU PSI ({e})"))?;
    let mem_avg10 =
        parse_psi_some_avg10(mem_raw).map_err(|e| format!("unreadable memory PSI ({e})"))?;
    Ok(PsiSample {
        cpu_avg10,
        mem_avg10,
    })
}

fn probe_local_psi() -> std::result::Result<PsiSample, String> {
    let cpu_raw = std::fs::read_to_string("/proc/pressure/cpu")
        .map_err(|e| format!("failed reading /proc/pressure/cpu: {e}"))?;
    let mem_raw = std::fs::read_to_string("/proc/pressure/memory")
        .map_err(|e| format!("failed reading /proc/pressure/memory: {e}"))?;
    let cpu_avg10 =
        parse_psi_some_avg10(&cpu_raw).map_err(|e| format!("unreadable CPU PSI ({e})"))?;
    let mem_avg10 =
        parse_psi_some_avg10(&mem_raw).map_err(|e| format!("unreadable memory PSI ({e})"))?;
    Ok(PsiSample {
        cpu_avg10,
        mem_avg10,
    })
}

#[derive(Debug)]
enum PsiProbeError {
    Interrupted(i32),
    Unreadable(String),
}

fn probe_remote_psi(host: &str, probe_deadline: Instant) -> std::result::Result<PsiSample, PsiProbeError> {
    let script = "# PEERSWARM_PSI_PROBE\nprintf 'CPU:'; head -n 1 /proc/pressure/cpu 2>/dev/null || true; printf '\\nMEM:'; head -n 1 /proc/pressure/memory 2>/dev/null || true; printf '\\n'";
    match crate::jobs::run_ssh_bounded_capped(
        host,
        script,
        probe_deadline,
        PRESSURE_PROBE_MAX_BYTES,
        Some(&RECEIVED_SIGNAL),
    ) {
        crate::jobs::BoundedSshOutcome::Interrupted(sig) => Err(PsiProbeError::Interrupted(sig)),
        crate::jobs::BoundedSshOutcome::TimedOut => Err(PsiProbeError::Unreadable(
            "ssh PSI probe timed out".to_string(),
        )),
        crate::jobs::BoundedSshOutcome::OutputExceeded { stream } => Err(PsiProbeError::Unreadable(
            format!("ssh PSI probe {stream} exceeded byte limit"),
        )),
        crate::jobs::BoundedSshOutcome::SpawnFailed(err) => Err(PsiProbeError::Unreadable(
            format!("failed spawning ssh PSI probe: {err}"),
        )),
        crate::jobs::BoundedSshOutcome::Output(out) => {
            if !out.status.success() {
                let err_txt = String::from_utf8_lossy(&out.stderr);
                let detail = err_txt.trim();
                let msg = if detail.is_empty() {
                    format!("ssh exited {:?}", out.status.code())
                } else {
                    format!("ssh exited {:?}: {detail}", out.status.code())
                };
                return Err(PsiProbeError::Unreadable(msg));
            }
            parse_remote_psi_output(&String::from_utf8_lossy(&out.stdout))
                .map_err(PsiProbeError::Unreadable)
        }
    }
}

#[derive(Debug)]
enum PressureVerdict {
    Clear,
    Interrupted(i32),
    Delayed {
        resource: String,
        host_label: String,
        cpu_avg10: f64,
        max_cpu: f64,
        mem_avg10: f64,
        max_mem: f64,
    },
    Unreadable {
        resource: String,
        host_label: String,
        reason: String,
    },
}

fn check_resources_pressure(
    ws: &Workspace,
    canonical: &[String],
    wait_deadline: Instant,
) -> PressureVerdict {
    let local_label = local_coordinator_host_label(ws);
    for res in canonical {
        let Some(def) = ws.config.resources.definitions.get(res) else {
            continue;
        };
        if !def.pressure_check.unwrap_or(false) {
            continue;
        }
        let max_cpu = def
            .max_cpu_psi_avg10
            .filter(|v| v.is_finite() && *v >= 0.0)
            .unwrap_or(DEFAULT_MAX_CPU_PSI_AVG10);
        let max_mem = def
            .max_mem_psi_avg10
            .filter(|v| v.is_finite() && *v >= 0.0)
            .unwrap_or(DEFAULT_MAX_MEM_PSI_AVG10);

        let (host_label, sample) = match def
            .ssh_host
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(ssh_host) => {
                let label = ws.canonicalize_host_name(ssh_host);
                let probe_deadline = wait_deadline.min(Instant::now() + PRESSURE_PROBE_MAX_TIMEOUT);
                match probe_remote_psi(ssh_host, probe_deadline) {
                    Ok(s) => (label, s),
                    Err(PsiProbeError::Interrupted(sig)) => {
                        return PressureVerdict::Interrupted(sig);
                    }
                    Err(PsiProbeError::Unreadable(reason)) => {
                        return PressureVerdict::Unreadable {
                            resource: res.clone(),
                            host_label: label,
                            reason,
                        };
                    }
                }
            }
            None => match probe_local_psi() {
                Ok(s) => (local_label.clone(), s),
                Err(reason) => {
                    return PressureVerdict::Unreadable {
                        resource: res.clone(),
                        host_label: local_label,
                        reason,
                    };
                }
            },
        };

        if sample.cpu_avg10 > max_cpu || sample.mem_avg10 > max_mem {
            return PressureVerdict::Delayed {
                resource: res.clone(),
                host_label,
                cpu_avg10: sample.cpu_avg10,
                max_cpu,
                mem_avg10: sample.mem_avg10,
                max_mem,
            };
        }
    }
    PressureVerdict::Clear
}

/// Head-of-line (HOL) blocking summary for an idle or partially-free resource whose FIFO head is
/// a multi-resource ticket waiting on one or more other busy/contended resources (#626).
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct HolBlockerInfo {
    pub head_seq: i64,
    pub head_owner: String,
    pub waiting_on: Vec<String>,
    pub blocked_behind: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub earliest_start_epoch: Option<i64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ResourceStatusEntry {
    pub name: String,
    /// Host owning this resource (local coordinator host label e.g. `"raptor"` / `"local"`, or `ssh_host`).
    pub host: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ssh_host: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_build_jobs: Option<u32>,
    #[serde(default)]
    pub pressure_check: bool,
    pub capacity: usize,
    pub held_slots: usize,
    pub description: String,
    pub holders: Vec<HolderSummary>,
    pub queued: Vec<QueueSummary>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hol_blocked: Option<HolBlockerInfo>,
}

/// §9.4 (`lease.holder`): structured attribution linking a held/queued lease row to its owning
/// durable job, gate, or ad-hoc task.
#[derive(Debug, Clone, Serialize)]
pub struct LeaseHolderAttribution {
    /// `"job" | "gate" | "adhoc" | "unknown"`
    pub kind: String,
    pub job_id: Option<i64>,
    pub job_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host: Option<String>,
    pub item_id: Option<i64>,
    pub peer: Option<String>,
    pub task: Option<String>,
    pub branch: Option<String>,
    pub sha: Option<String>,
    /// `"recorded" | "cgroup" | "none"`
    pub source: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct HolderSummary {
    pub seq: i64,
    pub slots: Vec<i64>,
    pub exclusive: bool,
    pub is_gate: bool,
    pub pid: i64,
    pub owner: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_peer: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_id: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_host: Option<String>,
    pub command: String,
    pub granted_at: Option<String>,
    pub release_by_epoch: Option<f64>,
    #[serde(default)]
    pub fenced_job_id: Option<i64>,
    pub holder: LeaseHolderAttribution,
}

#[derive(Debug, Clone, Serialize)]
pub struct QueueSummary {
    pub seq: i64,
    pub resources: Vec<String>,
    pub exclusive: bool,
    pub pid: i64,
    pub owner: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_peer: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_id: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_host: Option<String>,
    pub max_run_secs: Option<i64>,
    pub created_at: String,
    pub holder: LeaseHolderAttribution,
}

#[derive(Debug, Clone, Serialize)]
pub struct ResourceStatusReport {
    pub reaped: usize,
    pub resources: Vec<ResourceStatusEntry>,
}

#[derive(Debug, Clone, Serialize)]
pub struct GrantInfo {
    pub ticket_seq: i64,
    pub host: Option<String>,
    pub resources: Vec<String>,
    pub slots: BTreeMap<String, Vec<i64>>,
    pub exclusive: bool,
    pub is_gate: bool,
    pub pid: i64,
    pub owner: String,
    pub backfilled_ahead_of: Option<i64>,
    pub release_by_epoch: Option<f64>,
    pub granted_at: String,
    #[serde(default)]
    pub borrowed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_fence_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_host: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub borrowed_resources: Vec<String>,
}

#[derive(Debug, Default, Clone, Copy)]
pub struct TicketMeta<'a> {
    pub task: Option<&'a str>,
    pub branch: Option<&'a str>,
    pub sha: Option<&'a str>,
}

#[derive(Debug)]
pub struct ExecOptions<'a> {
    pub locks: Vec<String>,
    pub exclusive: bool,
    pub wait_secs: u64,
    pub wait_deadline: Option<Instant>,
    pub max_run_secs: Option<u64>,
    pub no_backfill: bool,
    pub stop_grace_secs: u64,
    pub is_gate: bool,
    pub preflight: Option<&'a str>,
    pub preflight_at_grant: bool,
    pub preflight_timeout_secs: u64,
    pub owner: &'a str,
    pub task: Option<&'a str>,
    pub branch: Option<&'a str>,
    pub sha: Option<&'a str>,
    pub nice: Option<i32>,
    pub command: Vec<String>,
}

#[derive(Debug)]
pub struct HoldOptions<'a> {
    pub locks: Vec<String>,
    pub pool: Option<&'a str>,
    pub prefer: Option<&'a str>,
    pub fallback: Vec<String>,
    pub probe_ssh: bool,
    pub exclusive: bool,
    pub wait_secs: u64,
    pub wait_deadline: Option<Instant>,
    pub max_run_secs: Option<u64>,
    pub stop_grace_secs: u64,
    pub is_gate: bool,
    pub ready_file: Option<&'a Path>,
    pub container: Option<&'a str>,
    pub owner: &'a str,
    pub task: Option<&'a str>,
    pub branch: Option<&'a str>,
    pub sha: Option<&'a str>,
}

fn ticket_needs_reap(
    pid: i64,
    ticks: i64,
    state: &str,
    fenced_job_id: Option<i64>,
    release_by_epoch: Option<f64>,
) -> bool {
    if is_process_alive(pid, ticks) {
        return false;
    }
    if state == "held" && fenced_job_id.is_some() {
        return release_by_epoch.is_some();
    }
    true
}

fn has_reapable_dead_ticket_rows(conn: &Connection) -> Result<bool> {
    let mut stmt = conn.prepare(
        "SELECT pid, pid_start_ticks, state, fenced_job_id, release_by_epoch
         FROM resource_tickets WHERE state IN ('queued', 'held')",
    )?;
    let rows = stmt.query_map([], |r| {
        Ok((
            r.get::<_, i64>(0)?,
            r.get::<_, i64>(1)?,
            r.get::<_, String>(2)?,
            r.get::<_, Option<i64>>(3)?,
            r.get::<_, Option<f64>>(4)?,
        ))
    })?;
    for row in rows {
        let (pid, ticks, state, fenced_job_id, release_by_epoch) = row?;
        if ticket_needs_reap(pid, ticks, &state, fenced_job_id, release_by_epoch) {
            return Ok(true);
        }
    }
    Ok(false)
}

fn has_reapable_dead_in_slices(held: &[ResourceTicket], queued: &[ResourceTicket]) -> bool {
    held.iter().chain(queued.iter()).any(|t| {
        ticket_needs_reap(
            t.pid,
            t.pid_start_ticks,
            &t.state,
            t.fenced_job_id,
            t.release_by_epoch,
        )
    })
}

fn reap_dead_tickets_once(conn: &mut Connection) -> Result<usize> {
    // Fast read-only path: when every active ticket belongs to a live process (the 99.9% steady
    // state), avoid taking a BEGIN IMMEDIATE write lock on dashboard snapshots and collector ticks.
    if !has_reapable_dead_ticket_rows(conn)? {
        return Ok(0);
    }
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let count = reap_dead_in_tx(&tx)?;
    tx.commit()?;
    Ok(count)
}

/// Remove tickets and allocations belonging to dead or PID-recycled processes.
pub fn reap_dead_tickets(conn: &mut Connection) -> Result<usize> {
    let deadline = Instant::now() + REAP_BUSY_MAX_WAIT;
    crate::db::retry_sqlite_busy_bounded_with_sleep(
        REAP_BUSY_MAX_RETRIES,
        REAP_BUSY_MAX_WAIT,
        crate::db::SQLITE_BUSY_RETRY_BASE,
        crate::db::SQLITE_BUSY_RETRY_MAX,
        make_resource_retry_sleep(),
        || {
            let remaining = deadline.saturating_duration_since(Instant::now());
            let mut guard = crate::db::BusyTimeoutGuard::clamp(conn, remaining);
            reap_dead_tickets_once(guard.conn())
        },
    )
}

fn reap_dead_in_tx(tx: &rusqlite::Transaction<'_>) -> Result<usize> {
    let live_rows: Vec<(i64, i64, i64, String, Option<i64>)> = {
        let mut stmt = tx.prepare(
            "SELECT seq, pid, pid_start_ticks, state, fenced_job_id FROM resource_tickets WHERE state IN ('queued', 'held')",
        )?;
        let mapped = stmt.query_map([], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
        })?;
        mapped.collect::<rusqlite::Result<Vec<_>>>()?
    };
    let now = now_iso();
    let mut reaped = 0usize;
    for (seq, pid, ticks, state, fenced_job_id) in live_rows {
        if !is_process_alive(pid, ticks) {
            if state == "held" && fenced_job_id.is_some() {
                // Durably fenced ticket: NEVER reap allocations solely because the local
                // owner PID died. Clear `release_by_epoch` so bounded backfill never assumes
                // a release deadline while remote termination is unconfirmed.
                tx.execute(
                    "UPDATE resource_tickets SET release_by_epoch = NULL WHERE seq = ?1 AND release_by_epoch IS NOT NULL",
                    params![seq],
                )?;
                continue;
            }
            tx.execute("DELETE FROM resource_allocations WHERE ticket_seq = ?1", params![seq])?;
            tx.execute(
                "UPDATE resource_tickets SET state = 'released', released_at = ?1 WHERE seq = ?2",
                params![now, seq],
            )?;
            reaped += 1;
        }
    }
    Ok(reaped)
}

#[derive(Debug, Clone)]
struct JobAttrRow {
    id: i64,
    name: String,
    unit_name: String,
    host: String,
    peer_id: Option<String>,
    item_id: Option<i64>,
    workdir: String,
    status: String,
}

/// Extract leaf systemd `.service` unit name from Linux `/proc/<pid>/cgroup` text (§9.4 fallback).
pub(crate) fn parse_cgroup_systemd_unit(cgroup_text: &str) -> Option<String> {
    for line in cgroup_text.lines() {
        let trimmed = line.trim();
        let Some((_, path)) = trimmed.rsplit_once(':') else {
            continue;
        };
        for seg in path.rsplit('/') {
            if seg.ends_with(".service") && !seg.is_empty() {
                return Some(seg.to_string());
            }
        }
    }
    None
}

fn cgroup_systemd_unit_for_pid(pid: i64, expected_start_ticks: i64) -> Option<String> {
    if pid <= 0 {
        return None;
    }
    // Guard against PID reuse before reading /proc/<pid>/cgroup (Review #56 N1).
    if !is_process_alive(pid, expected_start_ticks) {
        return None;
    }
    let content = std::fs::read_to_string(format!("/proc/{pid}/cgroup")).ok()?;
    parse_cgroup_systemd_unit(&content)
}

fn clean_opt_meta(v: Option<&str>) -> Option<String> {
    v.map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.chars().filter(|c| !c.is_control()).take(160).collect())
}

pub fn resource_status(ws: &Workspace, conn: &mut Connection) -> Result<ResourceStatusReport> {
    let reaped = reap_dead_tickets(conn)?;

    let active_tickets = load_active_tickets(conn)?;
    let allocs = load_allocations(conn)?;

    // Build lookup maps from jobs + worktrees so holders[] and queued[] expose derived owner_peer,
    // job_id, and full §9.4 `holder` attribution without spawning subprocesses.
    let mut job_by_id: HashMap<i64, JobAttrRow> = HashMap::new();
    let mut job_by_ticket: HashMap<i64, i64> = HashMap::new();
    let mut job_by_unit: HashMap<String, i64> = HashMap::new();
    let mut running_remote_jobs_by_host: HashMap<String, Vec<i64>> = HashMap::new();
    if let Ok(mut stmt) = conn.prepare(
        "SELECT id, name, unit_name, host, peer_id, item_id, workdir, ticket_seq, status
         FROM jobs
         WHERE status IN ('running', 'queued', 'staging', 'dispatching') OR ticket_seq IS NOT NULL
         ORDER BY id DESC LIMIT 300",
    ) {
        if let Ok(rows) = stmt.query_map([], |r| {
            Ok((
                JobAttrRow {
                    id: r.get(0)?,
                    name: r.get(1)?,
                    unit_name: r.get(2)?,
                    host: r.get(3)?,
                    peer_id: r.get(4)?,
                    item_id: r.get(5)?,
                    workdir: r.get(6)?,
                    status: r.get(8)?,
                },
                r.get::<_, Option<i64>>(7)?,
            ))
        }) {
            for (job, tseq) in rows.flatten() {
                let jid = job.id;
                if let Some(seq) = tseq {
                    job_by_ticket.entry(seq).or_insert(jid);
                }
                if !job.unit_name.is_empty() {
                    job_by_unit.entry(job.unit_name.clone()).or_insert(jid);
                    if let Some(base) = job.unit_name.strip_suffix(".service") {
                        job_by_unit.entry(base.to_string()).or_insert(jid);
                    }
                }
                // Review #56 I1: ONLY truly running remote jobs without an already-bound ticket_seq
                // (never queued/staging/dispatching jobs, and never jobs already bound to a different
                // ticket) are eligible for inferred remote-host attribution.
                if job.host != "local" && job.status == "running" && tseq.is_none() {
                    running_remote_jobs_by_host
                        .entry(job.host.clone())
                        .or_default()
                        .push(jid);
                }
                job_by_id.insert(jid, job);
            }
        }
    }

    // Tracked worktrees for O(1) branch/task enrichment from job.workdir
    let mut worktrees: Vec<(String, String, String)> = Vec::new();
    if let Ok(mut stmt) = conn.prepare("SELECT path, branch, task_slug FROM worktrees") {
        if let Ok(rows) = stmt.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        }) {
            worktrees.extend(rows.flatten());
        }
    }
    let find_worktree_meta = |workdir: &str| -> (Option<String>, Option<String>) {
        if workdir.is_empty() {
            return (None, None);
        }
        let mut best: Option<(&str, &str, usize)> = None;
        for (p, br, slug) in &worktrees {
            if workdir == p || workdir.starts_with(&format!("{}/", p.trim_end_matches('/'))) {
                if best.map(|(_, _, l)| p.len() > l).unwrap_or(true) {
                    best = Some((br.as_str(), slug.as_str(), p.len()));
                }
            }
        }
        match best {
            Some((br, slug, _)) => (
                Some(br.to_string()).filter(|s| !s.is_empty()),
                Some(slug.to_string()).filter(|s| !s.is_empty()),
            ),
            None => (None, None),
        }
    };

    let configured_peers: Vec<String> = ws.config.peers.keys().cloned().collect();
    let infer_peer_from_owner = |owner: &str| -> Option<String> {
        let lower = owner.trim().to_ascii_lowercase();
        for p in &configured_peers {
            if lower == p.to_ascii_lowercase() {
                return Some(p.clone());
            }
        }
        for p in &configured_peers {
            let pl = p.to_ascii_lowercase();
            if lower
                .split(|c: char| !c.is_ascii_alphanumeric())
                .any(|tok| tok == pl)
            {
                return Some(p.clone());
            }
        }
        None
    };

    let local_host_label = local_coordinator_host_label(ws);
    let resolve_holder = |t: &ResourceTicket| -> (Option<String>, Option<i64>, Option<String>, LeaseHolderAttribution) {
        // 1. Direct recorded job_id / fenced_job_id / jobs.ticket_seq match.
        // Only trust job_id / fenced_job_id when the referenced job row exists in jobs (Review #56 N2).
        let mut matched_job_id: Option<i64> = t
            .job_id
            .filter(|jid| job_by_id.contains_key(jid))
            .or_else(|| t.fenced_job_id.filter(|jid| job_by_id.contains_key(jid)))
            .or_else(|| job_by_ticket.get(&t.seq).copied());
        let mut source: &'static str = if matched_job_id.is_some() {
            "recorded"
        } else {
            "none"
        };

        // 2. Fallback: local /proc/<pid>/cgroup leaf systemd unit -> jobs.unit_name
        // (checks pid_start_ticks to prevent PID-reuse misattribution, Review #56 N1).
        if matched_job_id.is_none() {
            if let Some(unit) = cgroup_systemd_unit_for_pid(t.pid, t.pid_start_ticks) {
                if let Some(&jid) = job_by_unit.get(&unit) {
                    matched_job_id = Some(jid);
                    source = "cgroup";
                }
            }
        }

        // 3. Fallback: held remote-host lock with a unique truly-running remote job on that host.
        // Never attribute a queued ticket to a running job or a held ticket to a queued/staging/dispatching
        // job, and always label fallback matches `source: "inferred"` (Review #56 I1).
        if matched_job_id.is_none() && t.state == "held" {
            for res_name in &t.resources {
                if let Some(jids) = running_remote_jobs_by_host.get(res_name) {
                    if jids.len() == 1 {
                        matched_job_id = Some(jids[0]);
                        source = "inferred";
                        break;
                    }
                }
            }
        }

        let job_row = matched_job_id.and_then(|jid| job_by_id.get(&jid));
        let (wt_branch, wt_task) = job_row
            .map(|j| find_worktree_meta(&j.workdir))
            .unwrap_or((None, None));

        let peer = job_row
            .and_then(|j| j.peer_id.clone())
            .or_else(|| infer_peer_from_owner(&t.owner));
        let job_name = job_row.map(|j| j.name.clone());
        let job_host = job_row.map(|j| {
            let trimmed = j.host.trim();
            if trimmed.is_empty() || trimmed == "local" || trimmed == "localhost" {
                local_host_label.clone()
            } else {
                ws.canonicalize_host_name(trimmed)
            }
        });
        let item_id = job_row.and_then(|j| j.item_id);
        let task = t.task.clone().or(wt_task);
        let branch = t.branch.clone().or(wt_branch);
        let sha = t.sha.clone();

        let has_recorded_meta = t.task.is_some() || t.branch.is_some() || t.sha.is_some();
        if source == "none" && has_recorded_meta {
            source = "recorded";
        }

        let kind = if matched_job_id.is_some() {
            "job"
        } else if t.is_gate {
            "gate"
        } else if task.is_some()
            || (!t.command.trim().is_empty() && t.command.trim() != "peerswarm resource hold")
        {
            "adhoc"
        } else {
            "unknown"
        };

        let attr = LeaseHolderAttribution {
            kind: kind.to_string(),
            job_id: matched_job_id,
            job_name,
            host: job_host.clone(),
            item_id,
            peer: peer.clone(),
            task,
            branch,
            sha,
            source: source.to_string(),
        };
        (peer, matched_job_id, job_host, attr)
    };

    let mut names: Vec<String> = ws.config.resources.order.clone();
    for k in ws.config.resources.definitions.keys() {
        if !names.contains(k) {
            names.push(k.clone());
        }
    }
    for t in &active_tickets {
        for r in &t.resources {
            if !names.contains(r) {
                names.push(r.clone());
            }
        }
    }

    let held_tickets: Vec<ResourceTicket> = active_tickets
        .iter()
        .filter(|t| t.state == "held")
        .cloned()
        .collect();
    let queued_tickets: Vec<ResourceTicket> = active_tickets
        .iter()
        .filter(|t| t.state == "queued")
        .cloned()
        .collect();
    let hol_by_res = compute_hol_blockers(ws, &held_tickets, &queued_tickets, &allocs, now_epoch());

    let mut entries = Vec::new();
    for name in names {
        let cap = ws.resource_capacity(&name);
        let def = ws.config.resources.definitions.get(&name);
        let desc = def.map(|d| d.description.clone()).unwrap_or_default();
        let ssh_host = def
            .and_then(|d| d.ssh_host.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| ws.canonicalize_host_name(s));
        let host = ssh_host
            .clone()
            .unwrap_or_else(|| local_host_label.clone());
        let default_build_jobs = def.and_then(|d| d.default_build_jobs).filter(|&n| n > 0);
        let pressure_check = def.and_then(|d| d.pressure_check).unwrap_or(false);

        let mut holders = Vec::new();
        let mut queued = Vec::new();
        let mut held_slots = 0usize;

        for t in &active_tickets {
            if !t.resources.contains(&name) {
                continue;
            }
            let (owner_peer, job_id, job_host, holder) = resolve_holder(t);
            if t.state == "held" {
                let slots: Vec<i64> = allocs
                    .get(&t.seq)
                    .and_then(|m| m.get(&name))
                    .cloned()
                    .unwrap_or_default();
                held_slots += slots.len();
                holders.push(HolderSummary {
                    seq: t.seq,
                    slots,
                    exclusive: t.exclusive,
                    is_gate: t.is_gate,
                    pid: t.pid,
                    owner: t.owner.clone(),
                    owner_peer,
                    job_id,
                    job_host,
                    command: t.command.clone(),
                    granted_at: t.granted_at.clone(),
                    release_by_epoch: t.release_by_epoch,
                    fenced_job_id: t.fenced_job_id,
                    holder,
                });
            } else if t.state == "queued" {
                queued.push(QueueSummary {
                    seq: t.seq,
                    resources: t.resources.clone(),
                    exclusive: t.exclusive,
                    pid: t.pid,
                    owner: t.owner.clone(),
                    owner_peer,
                    job_id,
                    job_host,
                    max_run_secs: t.max_run_secs,
                    created_at: t.created_at.clone(),
                    holder,
                });
            }
        }

        let hol_blocked = hol_by_res.get(&name).cloned();
        entries.push(ResourceStatusEntry {
            name,
            host,
            ssh_host,
            default_build_jobs,
            pressure_check,
            capacity: cap,
            held_slots,
            description: desc,
            holders,
            queued,
            hol_blocked,
        });
    }

    Ok(ResourceStatusReport { reaped, resources: entries })
}

pub fn pick_from_pool(
    ws: &Workspace,
    conn: &mut Connection,
    pool_name: &str,
    prefer: Option<&str>,
    extra_fallback: &[String],
    probe_ssh: bool,
) -> Result<String> {
    let _ = reap_dead_tickets(conn)?;
    let pool = ws
        .config
        .resources
        .pools
        .get(pool_name)
        .ok_or_else(|| anyhow::anyhow!("unknown resource pool '{}'", pool_name))?;

    let active = load_active_tickets(conn)?;
    let allocs = load_allocations(conn)?;

    let held_count = |res: &str| -> usize {
        active
            .iter()
            .filter(|t| t.state == "held")
            .filter_map(|t| allocs.get(&t.seq).and_then(|m| m.get(res)))
            .map(Vec::len)
            .sum()
    };

    let mut candidates: Vec<(usize, bool, usize, String)> = Vec::new();
    for (idx, member) in pool.members.iter().enumerate() {
        if probe_ssh {
            let host = ws
                .config
                .resources
                .definitions
                .get(member)
                .and_then(|d| d.ssh_host.as_deref())
                .unwrap_or(member.as_str());
            if !ssh_host_reachable(host) {
                continue;
            }
        }
        let held = held_count(member);
        let cap = ws.resource_capacity(member);
        if held < cap {
            candidates.push((held, prefer != Some(member.as_str()), idx, member.clone()));
        }
    }
    if !candidates.is_empty() {
        candidates.sort();
        return Ok(candidates[0].3.clone());
    }

    // Try fallbacks that are completely free
    let fallbacks: Vec<String> = if !extra_fallback.is_empty() {
        extra_fallback.to_vec()
    } else {
        pool.fallback.clone()
    };
    for fb in &fallbacks {
        let held = held_count(fb);
        let cap = ws.resource_capacity(fb);
        if held < cap {
            if probe_ssh {
                let host = ws
                    .config
                    .resources
                    .definitions
                    .get(fb)
                    .and_then(|d| d.ssh_host.as_deref())
                    .unwrap_or(fb.as_str());
                if !ssh_host_reachable(host) {
                    continue;
                }
            }
            return Ok(fb.clone());
        }
    }

    // If all pool members are currently full, return the least-loaded reachable primary member so caller can queue on it
    if let Some(first) = pool.members.first() {
        let mut all_members: Vec<(usize, bool, usize, String)> = pool
            .members
            .iter()
            .enumerate()
            .map(|(i, m)| (held_count(m), prefer != Some(m.as_str()), i, m.clone()))
            .collect();
        all_members.sort();
        return Ok(all_members.first().map(|x| x.3.clone()).unwrap_or_else(|| first.clone()));
    }
    bail!("resource pool '{}' has no usable members", pool_name);
}

fn ssh_host_reachable(host: &str) -> bool {
    Command::new("ssh")
        .args(["-o", "BatchMode=yes", "-o", "ConnectTimeout=5", host, "true"])
        .output()
        .map(|o| o.status.success())
        .unwrap_or(false)
}

pub fn run_preflight(cmd: &str, timeout_secs: u64) -> Result<()> {
    let mut child = Command::new("bash")
        .args(["-lc", cmd])
        .spawn()
        .with_context(|| format!("failed spawning preflight '{}'", cmd))?;
    let deadline = Instant::now() + Duration::from_secs(timeout_secs.max(1));
    loop {
        if let Some(status) = child.try_wait()? {
            if status.success() {
                return Ok(());
            }
            bail!("preflight exited with {}", status);
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            bail!("preflight timed out after {}s", timeout_secs);
        }
        thread::sleep(Duration::from_millis(100));
    }
}

enum NestCheck {
    Clean,
    /// Inside an ancestor lease that already covers the request: an enclosing `--gate` that
    /// declares every requested lock, or an ancestor lease that holds every requested lock itself
    /// (with `--exclusive` only when that lease is exclusive). The request passes through.
    Enclosed(i64),
    Refused(String),
}

/// `ticket #N on [..] held by job #J 'name' (PID P)` for nesting diagnostics.
fn describe_enclosing_ticket(tx: &rusqlite::Transaction<'_>, t: &ResourceTicket) -> String {
    let job = t.job_id.or(t.fenced_job_id).and_then(|jid| {
        tx.query_row("SELECT name FROM jobs WHERE id = ?1", params![jid], |r| r.get::<_, String>(0))
            .optional()
            .ok()
            .flatten()
            .map(|name| format!("job #{jid} '{name}'"))
    });
    let holder = job.unwrap_or_else(|| {
        if t.owner.trim().is_empty() {
            "an ancestor process".to_string()
        } else {
            format!("'{}'", t.owner)
        }
    });
    format!("ticket #{} on {:?} held by {holder} (PID {})", t.seq, t.resources, t.pid)
}

fn check_nesting_in_tx(
    tx: &rusqlite::Transaction<'_>,
    requested: &[String],
    exclusive: bool,
) -> Result<NestCheck> {
    let my_pid = std::process::id() as i64;
    let ancestors: HashSet<(i64, i64)> = ancestor_pids(my_pid).into_iter().collect();

    let held_tickets = load_tickets_by_state_in_tx(tx, "held")?;
    let mut enclosing: Option<i64> = None;

    for t in &held_tickets {
        if !ancestors.contains(&(t.pid, t.pid_start_ticks)) {
            continue;
        }
        let missing: Vec<&String> = requested.iter().filter(|r| !t.resources.contains(r)).collect();
        if t.is_gate {
            // Enclosing gate: every requested resource must be declared by the enclosing gate
            if let Some(req) = missing.first() {
                return Ok(NestCheck::Refused(format!(
                    "refusing nested lock '{}' inside enclosing gate {} which only declares {:?}",
                    req,
                    describe_enclosing_ticket(tx, t),
                    t.resources
                )));
            }
            enclosing = Some(t.seq);
            continue;
        }
        let bf_note = t
            .backfilled_ahead_of
            .map(|b| format!(" (backfilled ahead of ticket #{b})"))
            .unwrap_or_default();
        let holder = describe_enclosing_ticket(tx, t);
        if !missing.is_empty() {
            return Ok(NestCheck::Refused(format!(
                "refusing nested lock acquisition for {:?}: this command already runs inside {holder}{bf_note}, which does not hold {:?}. \
                 A command inside a lease may only re-request locks that lease holds. Either start the outer command without --locks \
                 so the inner command takes its own locks, or put every lock it needs in the outer --locks",
                requested, missing
            )));
        }
        if exclusive && !t.exclusive {
            return Ok(NestCheck::Refused(format!(
                "refusing nested --exclusive lock acquisition for {:?}: this command already runs inside {holder}{bf_note}, \
                 a shared (non-exclusive) lease. Either start the outer command without --locks so the inner command takes \
                 its own locks, or make the outer lease --exclusive",
                requested
            )));
        }
        // Every requested lock is already held by this ancestor's lease: pass through under it.
        enclosing = Some(t.seq);
    }

    Ok(match enclosing {
        Some(seq) => NestCheck::Enclosed(seq),
        None => NestCheck::Clean,
    })
}

/// Acquire resources via fair FIFO SQLite queue with optional bounded backfill.
#[allow(clippy::too_many_arguments)]
pub fn acquire_ticket(
    ws: &Workspace,
    conn: &mut Connection,
    locks: &[String],
    exclusive: bool,
    is_gate: bool,
    wait_secs: u64,
    max_run_secs: Option<u64>,
    no_backfill: bool,
    stop_grace_secs: u64,
    owner: &str,
    command_label: &str,
) -> Result<std::result::Result<GrantInfo, i32>> {
    acquire_ticket_with_meta(
        ws,
        conn,
        locks,
        exclusive,
        is_gate,
        wait_secs,
        max_run_secs,
        no_backfill,
        stop_grace_secs,
        owner,
        command_label,
        &TicketMeta::default(),
    )
}

#[allow(clippy::too_many_arguments)]
pub fn acquire_ticket_with_meta(
    ws: &Workspace,
    conn: &mut Connection,
    locks: &[String],
    exclusive: bool,
    is_gate: bool,
    wait_secs: u64,
    max_run_secs: Option<u64>,
    no_backfill: bool,
    stop_grace_secs: u64,
    owner: &str,
    command_label: &str,
    meta: &TicketMeta<'_>,
) -> Result<std::result::Result<GrantInfo, i32>> {
    let deadline = Instant::now() + Duration::from_secs(wait_secs);
    acquire_ticket_with_meta_deadline(
        ws,
        conn,
        locks,
        exclusive,
        is_gate,
        wait_secs,
        deadline,
        max_run_secs,
        no_backfill,
        stop_grace_secs,
        owner,
        command_label,
        meta,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn acquire_ticket_with_meta_deadline(
    ws: &Workspace,
    conn: &mut Connection,
    locks: &[String],
    exclusive: bool,
    is_gate: bool,
    wait_secs: u64,
    deadline: Instant,
    max_run_secs: Option<u64>,
    no_backfill: bool,
    stop_grace_secs: u64,
    owner: &str,
    command_label: &str,
    meta: &TicketMeta<'_>,
) -> Result<std::result::Result<GrantInfo, i32>> {
    let canonical = ws.canonicalize_resources(locks)?;
    // Item #85 / Review #216 (I1): refuse multi-lock requests combining a pressure-checked
    // resource with any other lock BEFORE inserting any ticket row into SQLite.
    validate_pressure_lock_combination(ws, &canonical)?;
    let (pid, ticks) = current_pid_and_ticks();
    let raw_job_id: Option<i64> = std::env::var("PEERSWARM_JOB_ID")
        .ok()
        .and_then(|s| s.trim().parse::<i64>().ok())
        .filter(|&id| id > 0);
    let rec_task = clean_opt_meta(meta.task)
        .or_else(|| clean_opt_meta(std::env::var("PEERSWARM_TASK").ok().as_deref()));
    let rec_branch = clean_opt_meta(meta.branch)
        .or_else(|| clean_opt_meta(std::env::var("PEERSWARM_BRANCH").ok().as_deref()));
    let rec_sha = clean_opt_meta(meta.sha)
        .or_else(|| clean_opt_meta(std::env::var("PEERSWARM_SHA").ok().as_deref()));

    let single_shot = wait_secs == 0;
    let enforce_deadline = if single_shot { None } else { Some(deadline) };

    // Enqueue atomically after checking nesting, retrying transient SQLITE_BUSY/SQLITE_LOCKED
    // with bounded jittered exponential backoff within `--wait`.
    let (seq, enclosing_gate_seq) = {
        let mut enqueue_attempt: u32 = 0;
        let mut last_enqueue_busy_log: Option<Instant> = None;
        loop {
            let sig = RECEIVED_SIGNAL.load(Ordering::SeqCst);
            if sig != 0 {
                return Ok(Err(128 + sig));
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if !single_shot && remaining.is_zero() {
                eprintln!(
                    "peerswarm resource: timed out after {}s enqueuing resource ticket for {:?} while database remained locked",
                    wait_secs, canonical
                );
                return Ok(Err(EXIT_WAIT_TIMEOUT));
            }
            let busy_cap = if single_shot {
                SINGLE_SHOT_BUSY_CAP
            } else {
                remaining
            };
            let res: Result<std::result::Result<(i64, Option<i64>), i32>> = {
                let mut busy_guard = crate::db::BusyTimeoutGuard::clamp(conn, busy_cap);
                (|| {
                    let tx = busy_guard
                        .conn()
                        .transaction_with_behavior(TransactionBehavior::Immediate)?;
                    if enforce_deadline.is_some_and(|dl| Instant::now() >= dl) {
                        eprintln!(
                            "peerswarm resource: timed out after {}s enqueuing resource ticket for {:?}",
                            wait_secs, canonical
                        );
                        return Ok(Err(EXIT_WAIT_TIMEOUT));
                    }
                    reap_dead_in_tx(&tx)?;
                    let gate_seq = match check_nesting_in_tx(&tx, &canonical, exclusive)? {
                        NestCheck::Clean => None,
                        NestCheck::Enclosed(g) => Some(g),
                        NestCheck::Refused(msg) => {
                            eprintln!("peerswarm resource: {msg}");
                            return Ok(Err(EXIT_NESTED_REFUSED));
                        }
                    };
                    // Validate PEERSWARM_JOB_ID against existing active rows in `jobs` so fabricated/stale
                    // env values cannot spoof job attribution (Review #56 N2).
                    let rec_job_id: Option<i64> = match raw_job_id {
                        Some(jid) => {
                            let valid_job: bool = tx
                                .query_row(
                                    "SELECT 1 FROM jobs
                                     WHERE id = ?1
                                       AND status IN ('running', 'queued', 'staging', 'dispatching')",
                                    params![jid],
                                    |_| Ok(true),
                                )
                                .optional()?
                                .unwrap_or(false);
                            if valid_job { Some(jid) } else { None }
                        }
                        None => None,
                    };
                    let res_json = serde_json::to_string(&canonical)?;
                    tx.execute(
                        "INSERT INTO resource_tickets (
                            resources_json, exclusive, is_gate, state, pid, pid_start_ticks,
                            owner, command, max_run_secs, stop_grace_secs, enclosing_gate_seq,
                            job_id, task, branch, sha, created_at
                        ) VALUES (?1, ?2, ?3, 'queued', ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)",
                        params![
                            res_json,
                            if exclusive { 1 } else { 0 },
                            if is_gate { 1 } else { 0 },
                            pid,
                            ticks,
                            owner,
                            command_label,
                            max_run_secs.map(|v| v as i64),
                            stop_grace_secs as i64,
                            gate_seq,
                            rec_job_id,
                            rec_task,
                            rec_branch,
                            rec_sha,
                            now_iso()
                        ],
                    )?;
                    let seq = tx.last_insert_rowid();
                    if enforce_deadline.is_some_and(|dl| Instant::now() >= dl) {
                        eprintln!(
                            "peerswarm resource: timed out after {}s enqueuing resource ticket for {:?}",
                            wait_secs, canonical
                        );
                        return Ok(Err(EXIT_WAIT_TIMEOUT));
                    }
                    tx.commit()?;
                    Ok(Ok((seq, gate_seq)))
                })()
            };
            match res {
                Ok(Ok(pair)) => break pair,
                Ok(Err(code)) => return Ok(Err(code)),
                Err(err) if crate::db::is_sqlite_busy_or_locked(&err) => {
                    let sig = RECEIVED_SIGNAL.load(Ordering::SeqCst);
                    if sig != 0 {
                        return Ok(Err(128 + sig));
                    }
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        eprintln!(
                            "peerswarm resource: timed out after {}s enqueuing resource ticket for {:?} while database remained locked ({err:#})",
                            wait_secs, canonical
                        );
                        return Ok(Err(EXIT_WAIT_TIMEOUT));
                    }
                    let should_log = last_enqueue_busy_log
                        .map(|t| t.elapsed() >= BUSY_LOG_INTERVAL)
                        .unwrap_or(true);
                    if should_log {
                        last_enqueue_busy_log = Some(Instant::now());
                        eprintln!(
                            "peerswarm resource: transient SQLite lock while enqueuing {:?} (attempt {}); retrying within --wait ({err:#})",
                            canonical,
                            enqueue_attempt + 1
                        );
                    }
                    let sleep_dur = crate::db::sqlite_busy_backoff_delay(
                        enqueue_attempt,
                        crate::db::SQLITE_BUSY_RETRY_BASE,
                        crate::db::SQLITE_BUSY_RETRY_MAX,
                    )
                    .min(remaining);
                    enqueue_attempt = enqueue_attempt.saturating_add(1);
                    if !sleep_dur.is_zero() {
                        sleep_interruptible(sleep_dur);
                    }
                }
                Err(err) => return Err(err),
            }
        }
    };

    let gate_ancestors: HashSet<i64> = std::env::var("PEERSWARM_GATE_TICKETS")
        .or_else(|_| std::env::var("CUTEAFD_HW_GATE_TICKETS"))
        .unwrap_or_default()
        .split(':')
        .filter_map(|s| s.parse::<i64>().ok())
        .chain(enclosing_gate_seq)
        .collect();

    let needs_pressure_check = enclosing_gate_seq.is_none()
        && canonical.iter().any(|r| {
            ws.config
                .resources
                .definitions
                .get(r)
                .and_then(|d| d.pressure_check)
                .unwrap_or(false)
        });
    let mut last_pressure_probe: Option<Instant> = None;
    let mut last_pressure_log: Option<Instant> = None;
    let mut unreadable_attempts: u32 = 0;
    let mut poll_busy_attempt: u32 = 0;
    let mut grant_busy_attempt: u32 = 0;
    let mut last_busy_log: Option<Instant> = None;

    loop {
        let sig = RECEIVED_SIGNAL.load(Ordering::SeqCst);
        if sig != 0 {
            let _ = release_ticket_with_budget(
                conn,
                seq,
                TIMEOUT_CLEANUP_MAX_RETRIES,
                TIMEOUT_CLEANUP_MAX_WAIT,
            );
            return Ok(Err(128 + sig));
        }

        let mut pressure_delayed = false;
        let mut probed_this_iter = false;
        if needs_pressure_check {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if !single_shot && remaining.is_zero() {
                let _ = release_ticket_with_budget(
                    conn,
                    seq,
                    TIMEOUT_CLEANUP_MAX_RETRIES,
                    TIMEOUT_CLEANUP_MAX_WAIT,
                );
                eprintln!(
                    "peerswarm resource: timed out after {}s waiting for {:?}",
                    wait_secs, canonical
                );
                return Ok(Err(EXIT_WAIT_TIMEOUT));
            }
            let busy_cap = if single_shot {
                SINGLE_SHOT_BUSY_CAP
            } else {
                remaining
            };
            // Only probe host PSI when slots are physically free & FIFO/backfill allows this
            // ticket to grant right now (zero SSH traffic while queued behind held slots!).
            let ready_res = {
                let mut busy_guard = crate::db::BusyTimeoutGuard::clamp(conn, busy_cap);
                can_ticket_grant_now(
                    ws,
                    busy_guard.conn(),
                    seq,
                    &canonical,
                    exclusive,
                    is_gate,
                    max_run_secs,
                    no_backfill,
                    stop_grace_secs,
                    &gate_ancestors,
                )
            };
            let ready_for_grant = match ready_res {
                Ok(ready) => {
                    poll_busy_attempt = 0;
                    ready
                }
                Err(err) if crate::db::is_sqlite_busy_or_locked(&err) => {
                    match handle_wait_loop_sqlite_busy(
                        conn,
                        seq,
                        &canonical,
                        wait_secs,
                        deadline,
                        "polling",
                        err,
                        &mut poll_busy_attempt,
                        &mut last_busy_log,
                    ) {
                        BusyWaitAction::Retry => continue,
                        BusyWaitAction::Interrupted(code) => return Ok(Err(code)),
                        BusyWaitAction::TimedOut => return Ok(Err(EXIT_WAIT_TIMEOUT)),
                    }
                }
                Err(err) => {
                    let _ = release_ticket(conn, seq);
                    return Err(err);
                }
            };
            if ready_for_grant {
                let probe_due = last_pressure_probe
                    .map(|t| t.elapsed() >= PRESSURE_PROBE_INTERVAL)
                    .unwrap_or(true);
                if probe_due {
                    last_pressure_probe = Some(Instant::now());
                    probed_this_iter = true;
                    match check_resources_pressure(ws, &canonical, deadline) {
                        PressureVerdict::Clear => {
                            unreadable_attempts = 0;
                        }
                        PressureVerdict::Interrupted(sig) => {
                            let _ = release_ticket_with_budget(
                                conn,
                                seq,
                                TIMEOUT_CLEANUP_MAX_RETRIES,
                                TIMEOUT_CLEANUP_MAX_WAIT,
                            );
                            return Ok(Err(128 + sig));
                        }
                        PressureVerdict::Delayed {
                            resource,
                            host_label,
                            cpu_avg10,
                            max_cpu,
                            mem_avg10,
                            max_mem,
                        } => {
                            unreadable_attempts = 0;
                            pressure_delayed = true;
                            let should_log = last_pressure_log
                                .map(|t| t.elapsed() >= Duration::from_secs(15))
                                .unwrap_or(true);
                            if should_log {
                                last_pressure_log = Some(Instant::now());
                                eprintln!(
                                    "peerswarm resource: delaying new grant for '{}' on {} due to host PSI pressure (cpu_avg10={:.2}/{:.2}, mem_avg10={:.2}/{:.2})",
                                    resource,
                                    host_label,
                                    cpu_avg10,
                                    max_cpu,
                                    mem_avg10,
                                    max_mem,
                                );
                            }
                        }
                        PressureVerdict::Unreadable {
                            resource,
                            host_label,
                            reason,
                        } => {
                            unreadable_attempts = unreadable_attempts.saturating_add(1);
                            if unreadable_attempts <= MAX_UNREADABLE_PSI_RETRIES {
                                pressure_delayed = true;
                                eprintln!(
                                    "peerswarm resource: warning: PSI unreadable for '{}' on {} ({reason}); retry {unreadable_attempts}/{MAX_UNREADABLE_PSI_RETRIES} within --wait",
                                    resource, host_label
                                );
                            } else {
                                eprintln!(
                                    "peerswarm resource: warning: PSI unreadable for '{}' on {} after {unreadable_attempts} attempts ({reason}); granting without pressure verification",
                                    resource, host_label
                                );
                            }
                        }
                    }
                } else {
                    pressure_delayed = true;
                }
            } else {
                pressure_delayed = true;
            }
        }

        // Review #216 (I2): ALWAYS re-check interrupt signal AFTER any probe and BEFORE granting!
        let sig_after_probe = RECEIVED_SIGNAL.load(Ordering::SeqCst);
        if sig_after_probe != 0 {
            let _ = release_ticket_with_budget(
                conn,
                seq,
                TIMEOUT_CLEANUP_MAX_RETRIES,
                TIMEOUT_CLEANUP_MAX_WAIT,
            );
            return Ok(Err(128 + sig_after_probe));
        }

        // Review #216 (N2): ALWAYS re-check `--wait` deadline after a probe and BEFORE granting so
        // a slow probe can never grant a lease after `--wait` has already expired (while preserving
        // single-shot `--wait 0` semantics for non-probed locks).
        if probed_this_iter && Instant::now() >= deadline {
            let _ = release_ticket_with_budget(
                conn,
                seq,
                TIMEOUT_CLEANUP_MAX_RETRIES,
                TIMEOUT_CLEANUP_MAX_WAIT,
            );
            eprintln!(
                "peerswarm resource: timed out after {}s waiting for {:?}",
                wait_secs, canonical
            );
            return Ok(Err(EXIT_WAIT_TIMEOUT));
        }

        if !pressure_delayed {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if !single_shot && remaining.is_zero() {
                let _ = release_ticket_with_budget(
                    conn,
                    seq,
                    TIMEOUT_CLEANUP_MAX_RETRIES,
                    TIMEOUT_CLEANUP_MAX_WAIT,
                );
                eprintln!(
                    "peerswarm resource: timed out after {}s waiting for {:?}",
                    wait_secs, canonical
                );
                return Ok(Err(EXIT_WAIT_TIMEOUT));
            }
            let busy_cap = if single_shot {
                SINGLE_SHOT_BUSY_CAP
            } else {
                remaining
            };
            let grant_res = {
                let mut busy_guard = crate::db::BusyTimeoutGuard::clamp(conn, busy_cap);
                try_grant_ticket(
                    ws,
                    busy_guard.conn(),
                    seq,
                    &canonical,
                    exclusive,
                    is_gate,
                    max_run_secs,
                    no_backfill,
                    stop_grace_secs,
                    &gate_ancestors,
                    enclosing_gate_seq,
                    enforce_deadline,
                )
            };
            let attempt = match grant_res {
                Ok(grant) => {
                    grant_busy_attempt = 0;
                    grant
                }
                Err(err) if crate::db::is_sqlite_busy_or_locked(&err) => {
                    match handle_wait_loop_sqlite_busy(
                        conn,
                        seq,
                        &canonical,
                        wait_secs,
                        deadline,
                        "waiting",
                        err,
                        &mut grant_busy_attempt,
                        &mut last_busy_log,
                    ) {
                        BusyWaitAction::Retry => continue,
                        BusyWaitAction::Interrupted(code) => return Ok(Err(code)),
                        BusyWaitAction::TimedOut => return Ok(Err(EXIT_WAIT_TIMEOUT)),
                    }
                }
                Err(err) => {
                    let _ = release_ticket(conn, seq);
                    return Err(err);
                }
            };
            if let Some(grant) = attempt {
                return Ok(Ok(grant));
            }
        }

        if Instant::now() >= deadline {
            let _ = release_ticket_with_budget(
                conn,
                seq,
                TIMEOUT_CLEANUP_MAX_RETRIES,
                TIMEOUT_CLEANUP_MAX_WAIT,
            );
            eprintln!(
                "peerswarm resource: timed out after {}s waiting for {:?}",
                wait_secs, canonical
            );
            return Ok(Err(EXIT_WAIT_TIMEOUT));
        }
        let sleep_dur = deadline
            .saturating_duration_since(Instant::now())
            .min(Duration::from_millis(250));
        if !sleep_dur.is_zero() {
            sleep_interruptible(sleep_dur);
        }
    }
}

enum BusyWaitAction {
    Retry,
    Interrupted(i32),
    TimedOut,
}

#[allow(clippy::too_many_arguments)]
fn handle_wait_loop_sqlite_busy(
    conn: &mut Connection,
    seq: i64,
    canonical: &[String],
    wait_secs: u64,
    deadline: Instant,
    phase: &str,
    err: anyhow::Error,
    busy_attempt: &mut u32,
    last_busy_log: &mut Option<Instant>,
) -> BusyWaitAction {
    let sig = RECEIVED_SIGNAL.load(Ordering::SeqCst);
    if sig != 0 {
        let _ = release_ticket_with_budget(
            conn,
            seq,
            TIMEOUT_CLEANUP_MAX_RETRIES,
            TIMEOUT_CLEANUP_MAX_WAIT,
        );
        return BusyWaitAction::Interrupted(128 + sig);
    }
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        let _ = release_ticket_with_budget(
            conn,
            seq,
            TIMEOUT_CLEANUP_MAX_RETRIES,
            TIMEOUT_CLEANUP_MAX_WAIT,
        );
        eprintln!(
            "peerswarm resource: timed out after {}s waiting for {:?} (ticket #{seq}) while database remained locked ({err:#})",
            wait_secs, canonical
        );
        return BusyWaitAction::TimedOut;
    }
    let should_log = last_busy_log
        .map(|t| t.elapsed() >= BUSY_LOG_INTERVAL)
        .unwrap_or(true);
    if should_log {
        *last_busy_log = Some(Instant::now());
        eprintln!(
            "peerswarm resource: transient SQLite lock while {phase} for {:?} (ticket #{seq}, retry {}); preserving FIFO position and retrying ({err:#})",
            canonical,
            *busy_attempt + 1
        );
    }
    let sleep_dur = crate::db::sqlite_busy_backoff_delay(
        *busy_attempt,
        crate::db::SQLITE_BUSY_RETRY_BASE,
        crate::db::SQLITE_BUSY_RETRY_MAX,
    )
    .min(remaining);
    *busy_attempt = busy_attempt.saturating_add(1);
    if !sleep_dur.is_zero() {
        sleep_interruptible(sleep_dur);
    }
    BusyWaitAction::Retry
}

fn ticket_is_canceled_local_hardware(
    conn: &Connection,
    seq: i64,
    canonical: &[String],
) -> Result<bool> {
    if !canonical
        .iter()
        .any(|r| matches!(r.as_str(), "gpu0" | "gpu1" | "sparks"))
    {
        return Ok(false);
    }
    let canceled = conn.query_row(
        "SELECT EXISTS(
            SELECT 1 FROM resource_tickets t JOIN jobs j ON j.id = t.job_id
            WHERE t.seq = ?1 AND j.cancel_requested = 1
              AND (j.exec_mode = 'local' OR (j.exec_mode = '' AND j.host = 'local'))
        )",
        [seq],
        |r| r.get::<_, bool>(0),
    )?;
    Ok(canceled)
}

fn slots_needed(exclusive: bool, cap: usize) -> usize {
    if exclusive {
        cap.max(1)
    } else {
        1
    }
}

/// Evaluate whether `seq` can be granted right now given a consistent snapshot of `held`,
/// `queued`, and `allocs`. Returns `Some((chosen_slots, backfilled_ahead_of, release_by))` if
/// grantable, or `None` if blocked by active allocations or older FIFO waiters.
#[allow(clippy::too_many_arguments)]
fn evaluate_grant_eligibility(
    ws: &Workspace,
    seq: i64,
    canonical: &[String],
    exclusive: bool,
    is_gate: bool,
    max_run_secs: Option<u64>,
    no_backfill: bool,
    stop_grace_secs: u64,
    gate_ancestors: &HashSet<i64>,
    held: &[ResourceTicket],
    queued: &[ResourceTicket],
    allocs: &HashMap<i64, HashMap<String, Vec<i64>>>,
) -> Option<(BTreeMap<String, Vec<i64>>, Option<i64>, Option<f64>)> {
    evaluate_grant_eligibility_at(
        ws,
        seq,
        canonical,
        exclusive,
        is_gate,
        max_run_secs,
        no_backfill,
        stop_grace_secs,
        gate_ancestors,
        held,
        queued,
        allocs,
        now_epoch(),
    )
}

#[allow(clippy::too_many_arguments)]
fn evaluate_grant_eligibility_at(
    ws: &Workspace,
    seq: i64,
    canonical: &[String],
    exclusive: bool,
    is_gate: bool,
    max_run_secs: Option<u64>,
    no_backfill: bool,
    stop_grace_secs: u64,
    gate_ancestors: &HashSet<i64>,
    held: &[ResourceTicket],
    queued: &[ResourceTicket],
    allocs: &HashMap<i64, HashMap<String, Vec<i64>>>,
    now_ep: f64,
) -> Option<(BTreeMap<String, Vec<i64>>, Option<i64>, Option<f64>)> {
    let mut chosen_slots: BTreeMap<String, Vec<i64>> = BTreeMap::new();
    let mut free_by_res: HashMap<&str, usize> = HashMap::new();
    for res in canonical {
        let cap = ws.resource_capacity(res);
        let used: HashSet<i64> = allocs
            .values()
            .filter_map(|m| m.get(res))
            .flatten()
            .copied()
            .collect();
        let free_count = cap.saturating_sub(used.len());
        if exclusive {
            if !used.is_empty() {
                return None;
            }
            chosen_slots.insert(res.clone(), (0..cap as i64).collect());
        } else {
            let free = (0..cap as i64).find(|s| !used.contains(s))?;
            chosen_slots.insert(res.clone(), vec![free]);
        }
        free_by_res.insert(res.as_str(), free_count);
    }

    // Per-resource contention check (#626):
    // On a counting pool (e.g. `build` 1/5 or `kakapo` 0/3), if remaining free slots AFTER
    // granting this ticket still cover the full slot demand of EVERY earlier queued ticket on
    // that resource (`free_count >= my_need + reserved_by_older`), granting this ticket can NEVER
    // delay any earlier waiter — even if this ticket has no `--max-run`. Only resources without
    // surplus free capacity create contention requiring time-bounded conservative backfill.
    let mut contending_older: Vec<&ResourceTicket> = Vec::new();
    for res in canonical {
        let cap = ws.resource_capacity(res);
        let free_count = *free_by_res.get(res.as_str()).unwrap_or(&0);
        let my_need = slots_needed(exclusive, cap);
        let older_on_res: Vec<&ResourceTicket> = queued
            .iter()
            .filter(|t| {
                t.seq < seq
                    && !gate_ancestors.contains(&t.seq)
                    && t.resources.contains(res)
            })
            .collect();
        if older_on_res.is_empty() {
            continue;
        }
        let reserved_by_older: usize = older_on_res
            .iter()
            .map(|t| slots_needed(t.exclusive, cap))
            .fold(0usize, usize::saturating_add);
        if free_count >= my_need.saturating_add(reserved_by_older) {
            continue;
        }
        contending_older.extend(older_on_res);
    }
    contending_older.sort_by_key(|t| t.seq);
    contending_older.dedup_by_key(|t| t.seq);

    let hard_margin = stop_grace_secs as f64 + 5.0;
    let release_by = if no_backfill {
        None
    } else {
        max_run_secs.map(|m| now_ep + m as f64 + hard_margin)
    };
    let mut backfilled_ahead_of: Option<i64> = None;

    if !contending_older.is_empty() {
        let my_rel = release_by?;
        if is_gate {
            return None;
        }
        let w_map = compute_blocking_deadlines(ws, held, queued, allocs, seq, now_ep);
        for older in &contending_older {
            match w_map.get(&older.seq).copied().flatten() {
                Some(deadline) if my_rel <= deadline => {}
                _ => return None,
            }
        }
        backfilled_ahead_of = Some(contending_older[0].seq);
    }

    Some((chosen_slots, backfilled_ahead_of, release_by))
}

/// Fast read-only eligibility check (mirrors `try_grant_ticket` without mutating SQLite unless a
/// dead ticket must be reaped) so pressure-checked tickets only probe local/remote PSI when a
/// slot is actually ready to grant, and idle waiters take zero SQLite write locks.
#[allow(clippy::too_many_arguments)]
fn can_ticket_grant_now(
    ws: &Workspace,
    conn: &mut Connection,
    seq: i64,
    canonical: &[String],
    exclusive: bool,
    is_gate: bool,
    max_run_secs: Option<u64>,
    no_backfill: bool,
    stop_grace_secs: u64,
    gate_ancestors: &HashSet<i64>,
) -> Result<bool> {
    let (canceled, held, queued, allocs) = {
        let tx = conn.transaction_with_behavior(TransactionBehavior::Deferred)?;
        let canceled = ticket_is_canceled_local_hardware(&tx, seq, canonical)?;
        if canceled {
            return Ok(false);
        }
        let held = load_tickets_by_state_in_tx(&tx, "held")?;
        let queued = load_tickets_by_state_in_tx(&tx, "queued")?;
        let allocs = load_allocations_in_tx(&tx)?;
        (canceled, held, queued, allocs)
    };
    let _ = canceled;

    let (held, queued, allocs) = if has_reapable_dead_in_slices(&held, &queued) {
        let _ = reap_dead_tickets_once(conn)?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Deferred)?;
        if ticket_is_canceled_local_hardware(&tx, seq, canonical)? {
            return Ok(false);
        }
        let held = load_tickets_by_state_in_tx(&tx, "held")?;
        let queued = load_tickets_by_state_in_tx(&tx, "queued")?;
        let allocs = load_allocations_in_tx(&tx)?;
        (held, queued, allocs)
    } else {
        (held, queued, allocs)
    };

    Ok(evaluate_grant_eligibility(
        ws,
        seq,
        canonical,
        exclusive,
        is_gate,
        max_run_secs,
        no_backfill,
        stop_grace_secs,
        gate_ancestors,
        &held,
        &queued,
        &allocs,
    )
    .is_some())
}

#[allow(clippy::too_many_arguments)]
fn try_grant_ticket(
    ws: &Workspace,
    conn: &mut Connection,
    seq: i64,
    canonical: &[String],
    exclusive: bool,
    is_gate: bool,
    max_run_secs: Option<u64>,
    no_backfill: bool,
    stop_grace_secs: u64,
    gate_ancestors: &HashSet<i64>,
    enclosing_gate_seq: Option<i64>,
    grant_deadline: Option<Instant>,
) -> Result<Option<GrantInfo>> {
    // Read-only precheck (DEFERRED snapshot -> zero write lock in WAL mode!): avoid taking
    // BEGIN IMMEDIATE every 250ms while slots are held by live holders or older FIFO waiters.
    {
        let tx = conn.transaction_with_behavior(TransactionBehavior::Deferred)?;
        if ticket_is_canceled_local_hardware(&tx, seq, canonical)? {
            return Ok(None);
        }
        if enclosing_gate_seq.is_none() {
            let held = load_tickets_by_state_in_tx(&tx, "held")?;
            let queued = load_tickets_by_state_in_tx(&tx, "queued")?;
            let allocs = load_allocations_in_tx(&tx)?;
            if !has_reapable_dead_in_slices(&held, &queued)
                && evaluate_grant_eligibility(
                    ws,
                    seq,
                    canonical,
                    exclusive,
                    is_gate,
                    max_run_secs,
                    no_backfill,
                    stop_grace_secs,
                    gate_ancestors,
                    &held,
                    &queued,
                    &allocs,
                )
                .is_none()
            {
                return Ok(None);
            }
        }
    }

    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    if grant_deadline.is_some_and(|dl| Instant::now() >= dl) {
        return Ok(None);
    }
    reap_dead_in_tx(&tx)?;

    // Serialize a local durable hardware grant with job stop. A canceled job must
    // not acquire a fresh hardware allocation after the stop transaction.
    if ticket_is_canceled_local_hardware(&tx, seq, canonical)? {
        tx.commit()?;
        return Ok(None);
    }

    // Inside an enclosing gate or an ancestor lease that already holds these resources, that
    // lease already holds our turn: grant at once with no slots of our own.
    if enclosing_gate_seq.is_some() {
        let granted_at = now_iso();
        let release_by = if no_backfill {
            None
        } else {
            max_run_secs.map(|m| now_epoch() + m as f64 + stop_grace_secs as f64 + 5.0)
        };
        tx.execute(
            "UPDATE resource_tickets SET state = 'held', granted_at = ?1, release_by_epoch = ?2 WHERE seq = ?3",
            params![granted_at, release_by, seq],
        )?;
        if grant_deadline.is_some_and(|dl| Instant::now() >= dl) {
            return Ok(None);
        }
        tx.commit()?;
        return Ok(Some(GrantInfo {
            ticket_seq: seq,
            host: canonical.first().cloned(),
            resources: canonical.to_vec(),
            slots: BTreeMap::new(),
            exclusive,
            is_gate,
            pid: std::process::id() as i64,
            owner: String::new(),
            backfilled_ahead_of: None,
            release_by_epoch: release_by,
            granted_at,
            borrowed: false,
            parent_fence_id: None,
            parent_host: None,
            borrowed_resources: Vec::new(),
        }));
    }

    let held = load_tickets_by_state_in_tx(&tx, "held")?;
    let queued = load_tickets_by_state_in_tx(&tx, "queued")?;
    let allocs = load_allocations_in_tx(&tx)?;

    // 1-2. Authoritative check under BEGIN IMMEDIATE: physical slots + FIFO/bounded backfill.
    let Some((chosen_slots, backfilled_ahead_of, release_by)) = evaluate_grant_eligibility(
        ws,
        seq,
        canonical,
        exclusive,
        is_gate,
        max_run_secs,
        no_backfill,
        stop_grace_secs,
        gate_ancestors,
        &held,
        &queued,
        &allocs,
    ) else {
        tx.commit()?;
        return Ok(None);
    };

    // 3. Grant atomically (never committing past `--wait` deadline)!
    let granted_at = now_iso();
    for (res, slots) in &chosen_slots {
        for slot in slots {
            tx.execute(
                "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (?1, ?2, ?3)",
                params![seq, res, slot],
            )?;
        }
    }
    tx.execute(
        "UPDATE resource_tickets SET
            state = 'held',
            granted_at = ?1,
            release_by_epoch = ?2,
            backfilled_ahead_of = ?3
         WHERE seq = ?4",
        params![granted_at, release_by, backfilled_ahead_of, seq],
    )?;
    let owner: String = tx.query_row(
        "SELECT owner FROM resource_tickets WHERE seq = ?1",
        params![seq],
        |r| r.get(0),
    )?;
    if grant_deadline.is_some_and(|dl| Instant::now() >= dl) {
        return Ok(None);
    }
    tx.commit()?;

    Ok(Some(GrantInfo {
        ticket_seq: seq,
        host: canonical.first().cloned(),
        resources: canonical.to_vec(),
        slots: chosen_slots,
        exclusive,
        is_gate,
        pid: std::process::id() as i64,
        owner,
        backfilled_ahead_of,
        release_by_epoch: release_by,
        granted_at,
        borrowed: false,
        parent_fence_id: None,
        parent_host: None,
        borrowed_resources: Vec::new(),
    }))
}

fn sort_dedup_times(times: &mut Vec<f64>) {
    times.sort_by(|a, b| a.total_cmp(b));
    times.dedup_by(|a, b| (*a - *b).abs() == 0.0);
}

/// Map each resource -> effective release epoch for every currently allocated slot (one entry per
/// slot in `resource_allocations`). Zero-slot enclosed child tickets contribute nothing, while an
/// exclusive holder spanning `cap` slots contributes `cap` entries.
///
/// Unbounded (`release_by_epoch = None`, e.g. interactive holds or fenced jobs) and overdue holders
/// clamp to `now_ep`, modeling the worst-case (earliest possible) release time:
/// - **Conservative-backfill soundness (monotonicity)**: `held_ready_time_on_res` and
///   `fifo_ready_time_on_res` are monotonically non-decreasing in every held slot's release time.
///   Treating an unbounded slot as already free at `now_ep` therefore yields a strict lower bound
///   on `T`'s shadow reservation `W(T)`:
///   - If `T` needs 1 slot on a counting pool holding `[bounded(3600s), unbounded(None)]`, clamping
///     the unbounded slot to `now_ep` gives `r_held = now_ep` (`W(T) = None`), refusing backfill
///     because the unbounded holder could free `T`'s slot at any instant.
///   - If `T` requires ALL of `[sparks(bounded 3600s), gpu1(unbounded), gpu0(free)]` (or an
///     exclusive lock spanning a bounded + unbounded slot), an extra unbounded blocker can only
///     delay `T` further than if that resource were already free (`max(T_sparks, T_gpu1) >=
///     T_sparks`). Any backfill `K` on `gpu0` finishing by `<= release_by(sparks)` guarantees `T`
///     is never delayed past `max(release_by(sparks), actual_finish(gpu1))` — the exact same
///     bounded-reservation guarantee as when `gpu1` is free or bounded.
/// - **Strict starvation-freedom**: the instant all bounded blockers clear (leaving only unbounded
///   holders), `W(T)` drops to `now_ep` (`None`), so no new backfill can ever jump ahead of `T`.
fn build_held_slot_deadlines(
    held: &[ResourceTicket],
    allocs: &HashMap<i64, HashMap<String, Vec<i64>>>,
    now_ep: f64,
) -> HashMap<String, Vec<f64>> {
    let held_rel: HashMap<i64, f64> = held
        .iter()
        .map(|h| {
            let eff = h
                .release_by_epoch
                .filter(|v| v.is_finite())
                .unwrap_or(now_ep)
                .max(now_ep);
            (h.seq, eff)
        })
        .collect();
    let mut by_res: HashMap<String, Vec<f64>> = HashMap::new();
    for (ticket_seq, res_map) in allocs {
        let eff_rel = held_rel.get(ticket_seq).copied().unwrap_or(now_ep);
        for (res, slots) in res_map {
            let entry = by_res.entry(res.clone()).or_default();
            for _ in 0..slots.len() {
                entry.push(eff_rel);
            }
        }
    }
    by_res
}

/// Earliest time `t >= now_ep` when `cap - still_held(t) >= need` on a single resource.
/// Automatically yields `min` across held slots for non-exclusive waiters on full pools and `max`
/// across held slots for exclusive waiters.
fn held_ready_time_on_res(
    cap: usize,
    need: usize,
    held_slot_rels: &[f64],
    now_ep: f64,
) -> f64 {
    let mut times = Vec::with_capacity(held_slot_rels.len() + 1);
    times.push(now_ep);
    times.extend_from_slice(held_slot_rels);
    sort_dedup_times(&mut times);
    for t in times {
        let still_held = held_slot_rels.iter().filter(|&&r| r > t).count();
        if cap.saturating_sub(still_held) >= need {
            return t;
        }
    }
    now_ep
}

/// Earliest time `t >= now_ep` when a single resource can satisfy `need` in FIFO order after
/// currently-held slots and earlier queued waiters `(need_prev, W(prev))`.
fn fifo_ready_time_on_res(
    cap: usize,
    need: usize,
    held_slot_rels: &[f64],
    prev_waits: &[(usize, f64)],
    now_ep: f64,
) -> f64 {
    let mut times = Vec::with_capacity(held_slot_rels.len() + prev_waits.len() + 1);
    times.push(now_ep);
    times.extend_from_slice(held_slot_rels);
    times.extend(prev_waits.iter().map(|&(_, w_prev)| w_prev));
    sort_dedup_times(&mut times);
    for t in times {
        let still_held = held_slot_rels.iter().filter(|&&r| r > t).count();
        let free_at = cap.saturating_sub(still_held);
        let still_ahead = prev_waits
            .iter()
            .filter(|&&(_, w_prev)| w_prev > t)
            .map(|&(n, _)| n)
            .fold(0usize, usize::saturating_add);
        if free_at >= need.saturating_add(still_ahead) {
            return t;
        }
    }
    now_ep
}

/// Compute W(T), the conservative backfill shadow start time for every older queued ticket
/// `T.seq < before_seq`, preserving strict starvation-freedom (#626):
/// - Across all resources in `T.resources`, takes the **maximum** ready time (T needs ALL of its
///   resources simultaneously, so a bounded bottleneck like `sparks` or `export-mem` bounds T's
///   shadow reservation `max(bounded_release_by, actual_unbounded_release)` even if another
///   resource is free or held by a shorter/unbounded lease — see `build_held_slot_deadlines` for
///   the monotonicity & starvation-freedom proof).
/// - Within a single resource, uses actual slot allocations in `allocs` (ignoring enclosed
///   zero-slot child tickets) and honors `exclusive` vs counting-pool slots.
/// - Accounts for earlier queued waiters on each resource without falsely treating surplus
///   counting slots as blocking, and checks whether T itself could backfill ahead of earlier
///   queued waiters at `t_held_all` so later tickets never steal a backfillable waiter's turn.
/// - Returns `Some(deadline)` iff `deadline > now_ep`, or `None` when T could start immediately
///   (or is blocked only by unbounded leases -> no conservative backfill past T).
fn compute_blocking_deadlines(
    ws: &Workspace,
    held: &[ResourceTicket],
    queued: &[ResourceTicket],
    allocs: &HashMap<i64, HashMap<String, Vec<i64>>>,
    before_seq: i64,
    now_ep: f64,
) -> HashMap<i64, Option<f64>> {
    let mut w_num: HashMap<i64, f64> = HashMap::new();
    let mut w: HashMap<i64, Option<f64>> = HashMap::new();
    let held_by_res = build_held_slot_deadlines(held, allocs, now_ep);

    let mut older_queued: Vec<&ResourceTicket> =
        queued.iter().filter(|t| t.seq < before_seq).collect();
    older_queued.sort_by_key(|t| t.seq);

    for t in &older_queued {
        let mut t_held_all = now_ep;
        let mut t_fifo_all = now_ep;
        let mut per_res_prev: Vec<(&str, Vec<(usize, f64)>)> =
            Vec::with_capacity(t.resources.len());

        for res in &t.resources {
            let cap = ws.resource_capacity(res);
            let need = slots_needed(t.exclusive, cap);
            let rels = held_by_res.get(res.as_str()).map(Vec::as_slice).unwrap_or(&[]);

            let r_held = held_ready_time_on_res(cap, need, rels, now_ep);
            if r_held > t_held_all {
                t_held_all = r_held;
            }

            let mut prev_waits: Vec<(usize, f64)> = Vec::new();
            for prev in &older_queued {
                if prev.seq >= t.seq {
                    break;
                }
                if t.enclosing_gate_seq == Some(prev.seq) {
                    continue;
                }
                if prev.resources.contains(res) {
                    let prev_w = w_num.get(&prev.seq).copied().unwrap_or(now_ep);
                    prev_waits.push((slots_needed(prev.exclusive, cap), prev_w));
                }
            }

            let r_fifo = fifo_ready_time_on_res(cap, need, rels, &prev_waits, now_ep);
            if r_fifo > t_fifo_all {
                t_fifo_all = r_fifo;
            }
            per_res_prev.push((res.as_str(), prev_waits));
        }

        // If earlier queued waiters push T's FIFO start past T's held-slot ready time, check
        // whether T itself could conservatively backfill ahead of those queued waiters earlier.
        let mut w_val = t_fifo_all;
        if t_fifo_all > t_held_all && !t.is_gate {
            if let Some(m) = t.max_run_secs.filter(|&m| m >= 0) {
                let dur = (m as f64) + (t.stop_grace_secs.max(0) as f64) + 5.0;
                let mut cand_times = vec![t_held_all];
                for (res, prev_waits) in &per_res_prev {
                    if let Some(rels) = held_by_res.get(*res) {
                        for &r in rels {
                            if r > t_held_all && r < t_fifo_all {
                                cand_times.push(r);
                            }
                        }
                    }
                    for &(_, w_prev) in prev_waits {
                        if w_prev > t_held_all && w_prev < t_fifo_all {
                            cand_times.push(w_prev);
                        }
                    }
                }
                sort_dedup_times(&mut cand_times);
                for cand_t in cand_times {
                    let can_bf_at_t = per_res_prev.iter().all(|(res, prev_waits)| {
                        let cap = ws.resource_capacity(res);
                        let need = slots_needed(t.exclusive, cap);
                        let rels = held_by_res.get(*res).map(Vec::as_slice).unwrap_or(&[]);
                        let still_held = rels.iter().filter(|&&r| r > cand_t).count();
                        let free_at = cap.saturating_sub(still_held);
                        let still_ahead: usize = prev_waits
                            .iter()
                            .filter(|&&(_, w_prev)| w_prev > cand_t)
                            .map(|&(n, _)| n)
                            .fold(0usize, usize::saturating_add);
                        if free_at >= need.saturating_add(still_ahead) {
                            return true;
                        }
                        prev_waits
                            .iter()
                            .filter(|&&(_, w_prev)| w_prev > cand_t)
                            .all(|&(_, w_prev)| cand_t + dur <= w_prev)
                    });
                    if can_bf_at_t {
                        w_val = cand_t;
                        break;
                    }
                }
            }
        }

        w_num.insert(t.seq, w_val);
        if w_val > now_ep {
            w.insert(t.seq, Some(w_val));
        } else {
            w.insert(t.seq, None);
        }
    }
    w
}

/// Detect resources with free capacity whose FIFO head is a multi-resource ticket waiting on one
/// or more other busy or contended resources (#626 Option c).
fn compute_hol_blockers(
    ws: &Workspace,
    held: &[ResourceTicket],
    queued: &[ResourceTicket],
    allocs: &HashMap<i64, HashMap<String, Vec<i64>>>,
    now_ep: f64,
) -> HashMap<String, HolBlockerInfo> {
    let mut out: HashMap<String, HolBlockerInfo> = HashMap::new();
    if queued.is_empty() {
        return out;
    }

    let mut used_by_res: HashMap<&str, usize> = HashMap::new();
    for res_map in allocs.values() {
        for (res, slots) in res_map {
            *used_by_res.entry(res.as_str()).or_insert(0) += slots.len();
        }
    }

    let mut sorted_queued: Vec<&ResourceTicket> = queued.iter().collect();
    sorted_queued.sort_by_key(|t| t.seq);

    let w_map = compute_blocking_deadlines(ws, held, queued, allocs, i64::MAX, now_ep);

    let mut queued_by_res: HashMap<&str, Vec<&ResourceTicket>> = HashMap::new();
    for t in &sorted_queued {
        for r in &t.resources {
            queued_by_res.entry(r.as_str()).or_default().push(*t);
        }
    }

    for (res_name, q_list) in queued_by_res {
        let cap = ws.resource_capacity(res_name);
        let used = *used_by_res.get(res_name).unwrap_or(&0);
        let free = cap.saturating_sub(used);
        if free == 0 {
            continue;
        }
        let Some(&head) = q_list.first() else {
            continue;
        };
        if head.resources.len() <= 1 {
            continue;
        }
        // Only flag HOL blocking on `res_name` when `res_name` itself has enough free capacity
        // for `head`, so the reason `head` cannot start is genuinely another resource.
        if free < slots_needed(head.exclusive, cap) {
            continue;
        }

        let mut waiting_on = Vec::new();
        for other in &head.resources {
            if other == res_name {
                continue;
            }
            let other_cap = ws.resource_capacity(other);
            let other_used = *used_by_res.get(other.as_str()).unwrap_or(&0);
            let other_free = other_cap.saturating_sub(other_used);
            let head_need_other = slots_needed(head.exclusive, other_cap);
            let reserved_before_head: usize = sorted_queued
                .iter()
                .take_while(|prev| prev.seq < head.seq)
                .filter(|prev| {
                    head.enclosing_gate_seq != Some(prev.seq) && prev.resources.contains(other)
                })
                .map(|prev| slots_needed(prev.exclusive, other_cap))
                .fold(0usize, usize::saturating_add);
            if other_free < head_need_other.saturating_add(reserved_before_head) {
                waiting_on.push(other.clone());
            }
        }
        if waiting_on.is_empty() {
            continue;
        }

        let earliest_start_epoch = w_map
            .get(&head.seq)
            .copied()
            .flatten()
            .map(|ep| ep.ceil() as i64);
        out.insert(
            res_name.to_string(),
            HolBlockerInfo {
                head_seq: head.seq,
                head_owner: head.owner.clone(),
                waiting_on,
                blocked_behind: q_list.len().saturating_sub(1),
                earliest_start_epoch,
            },
        );
    }

    out
}

/// Read-only HOL-blocking snapshot for scheduling pokes (never writes or reaps SQLite).
pub(crate) fn hol_blockers_readonly(
    ws: &Workspace,
    conn: &Connection,
) -> HashMap<String, HolBlockerInfo> {
    let Ok(active) = load_active_tickets(conn) else {
        return HashMap::new();
    };
    let Ok(allocs) = load_allocations(conn) else {
        return HashMap::new();
    };
    let held: Vec<ResourceTicket> = active
        .iter()
        .filter(|t| t.state == "held")
        .cloned()
        .collect();
    let queued: Vec<ResourceTicket> = active
        .iter()
        .filter(|t| t.state == "queued")
        .cloned()
        .collect();
    compute_hol_blockers(ws, &held, &queued, &allocs, now_epoch())
}

fn release_ticket_once(conn: &mut Connection, seq: i64) -> Result<()> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let fenced: Option<i64> = tx
        .query_row(
            "SELECT fenced_job_id FROM resource_tickets WHERE seq = ?1",
            params![seq],
            |r| r.get(0),
        )
        .optional()?
        .flatten();
    if fenced.is_some() {
        // Durably fenced ticket: local process exit MUST NOT release the allocation.
        // Clear any bounded release deadline so backfill cannot assume a bogus completion time.
        tx.execute(
            "UPDATE resource_tickets SET release_by_epoch = NULL WHERE seq = ?1",
            params![seq],
        )?;
        tx.commit()?;
        return Ok(());
    }
    tx.execute("DELETE FROM resource_allocations WHERE ticket_seq = ?1", params![seq])?;
    tx.execute(
        "UPDATE resource_tickets SET state = 'released', released_at = ?1 WHERE seq = ?2 AND state != 'released'",
        params![now_iso(), seq],
    )?;
    tx.commit()?;
    Ok(())
}

fn release_ticket_with_budget(
    conn: &mut Connection,
    seq: i64,
    max_retries: u32,
    max_total_wait: Duration,
) -> Result<()> {
    let deadline = Instant::now() + max_total_wait;
    crate::db::retry_sqlite_busy_bounded_with_sleep(
        max_retries,
        max_total_wait,
        crate::db::SQLITE_BUSY_RETRY_BASE,
        crate::db::SQLITE_BUSY_RETRY_MAX,
        make_resource_retry_sleep(),
        || {
            let remaining = deadline.saturating_duration_since(Instant::now());
            let mut guard = crate::db::BusyTimeoutGuard::clamp(conn, remaining);
            release_ticket_once(guard.conn(), seq)
        },
    )
}

pub fn release_ticket(conn: &mut Connection, seq: i64) -> Result<()> {
    release_ticket_with_budget(conn, seq, RELEASE_BUSY_MAX_RETRIES, RELEASE_BUSY_MAX_WAIT)
}

/// Unfence and release a coordinator ticket inside an active SQLite write transaction.
/// Callers MUST invoke this ONLY after remote lifecycle termination is authoritatively confirmed.
pub fn unfence_and_release_ticket_raw(conn: &Connection, seq: i64, job_id: i64) -> Result<()> {
    let fenced: Option<i64> = conn
        .query_row(
            "SELECT fenced_job_id FROM resource_tickets WHERE seq = ?1",
            params![seq],
            |r| r.get(0),
        )
        .optional()?
        .flatten();
    if let Some(owner_job) = fenced {
        if owner_job != job_id {
            bail!(
                "refusing to unfence ticket #{seq}: fenced to job #{owner_job}, not job #{job_id}"
            );
        }
    }
    conn.execute(
        "DELETE FROM resource_allocations WHERE ticket_seq = ?1",
        params![seq],
    )?;
    conn.execute(
        "UPDATE resource_tickets
            SET fenced_job_id = NULL,
                state = 'released',
                released_at = COALESCE(released_at, ?1),
                release_by_epoch = NULL
          WHERE seq = ?2 AND state != 'released'",
        params![now_iso(), seq],
    )?;
    Ok(())
}

/// Full execution wrapper: preflight -> acquire FIFO/backfill locks -> run CMD in its own process group
/// -> forward SIGTERM/SIGINT/SIGHUP with teardown grace -> enforce --max-run -> release locks.
pub fn exec_with_locks(ws: &Workspace, conn: &mut Connection, opts: ExecOptions<'_>) -> Result<i32> {
    if opts.command.is_empty() {
        bail!("no command specified after `--`");
    }
    install_signal_handlers();

    // Pre-enqueue preflight
    if let Some(pf) = opts.preflight {
        if !opts.preflight_at_grant {
            if let Err(err) = run_preflight(pf, opts.preflight_timeout_secs) {
                eprintln!("peerswarm resource: preflight failed before enqueue: {err}");
                return Ok(EXIT_PREFLIGHT_FAILED);
            }
        }
    }

    let cmd_label = opts.command.join(" ");
    let ticket_meta = TicketMeta {
        task: opts.task,
        branch: opts.branch,
        sha: opts.sha,
    };
    let deadline = opts
        .wait_deadline
        .unwrap_or_else(|| Instant::now() + Duration::from_secs(opts.wait_secs));
    let grant = match acquire_ticket_with_meta_deadline(
        ws,
        conn,
        &opts.locks,
        opts.exclusive,
        opts.is_gate,
        opts.wait_secs,
        deadline,
        opts.max_run_secs,
        opts.no_backfill,
        opts.stop_grace_secs,
        opts.owner,
        &cmd_label,
        &ticket_meta,
    )? {
        Ok(g) => g,
        Err(code) => return Ok(code),
    };

    let seq = grant.ticket_seq;
    let grant_instant = Instant::now();

    // Post-grant preflight while holding locks
    if let Some(pf) = opts.preflight {
        if let Err(err) = run_preflight(pf, opts.preflight_timeout_secs) {
            eprintln!("peerswarm resource: at-grant preflight failed: {err}");
            let _ = release_ticket(conn, seq);
            return Ok(EXIT_PREFLIGHT_FAILED);
        }
    }

    // Build environment for child
    let held_csv = merge_held_env("PEERSWARM_LOCKS_HELD", &grant.resources);
    let gate_env = if opts.is_gate {
        let existing = std::env::var("PEERSWARM_GATE_TICKETS").unwrap_or_default();
        if existing.is_empty() {
            seq.to_string()
        } else {
            format!("{existing}:{seq}")
        }
    } else {
        std::env::var("PEERSWARM_GATE_TICKETS").unwrap_or_default()
    };

    let mut cmd = Command::new(&opts.command[0]);
    cmd.args(&opts.command[1..]);
    cmd.env("PEERSWARM_LOCKS_HELD", &held_csv);
    cmd.env("PEERSWARM_RESOURCE_TICKET", seq.to_string());
    if let Some(max_jobs) = effective_default_build_jobs(ws, &grant.resources) {
        let existing = std::env::var("CARGO_BUILD_JOBS").ok();
        let eff = clamp_build_jobs(existing.as_deref(), max_jobs);
        cmd.env("CARGO_BUILD_JOBS", eff.to_string());
    }
    if !gate_env.is_empty() {
        cmd.env("PEERSWARM_GATE_TICKETS", &gate_env);
    }
    if let Some(prefix) = &ws.config.resources.compat_env_prefix {
        let compat_held = merge_held_env(&format!("{prefix}_LOCKS_HELD"), &grant.resources);
        cmd.env(format!("{prefix}_LOCKS_HELD"), &compat_held);
        if !gate_env.is_empty() {
            cmd.env(format!("{prefix}_GATE_TICKETS"), &gate_env);
        }
    }
    let nice_val = opts.nice;
    unsafe {
        cmd.pre_exec(move || {
            libc::setpgid(0, 0);
            if let Some(n) = nice_val {
                set_nice(n);
            }
            Ok(())
        });
    }

    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(err) => {
            let _ = release_ticket(conn, seq);
            return Err(err).with_context(|| format!("failed spawning '{}'", opts.command[0]));
        }
    };

    let exit_code = supervise_child(
        &mut child,
        opts.max_run_secs,
        grant_instant,
        opts.stop_grace_secs,
        None,
    )?;

    if let Err(err) = release_ticket(conn, seq) {
        eprintln!("peerswarm resource: warning: failed releasing ticket #{seq}: {err:#}");
    }
    Ok(exit_code)
}

fn supervise_child(
    child: &mut Child,
    max_run_secs: Option<u64>,
    grant_instant: Instant,
    stop_grace_secs: u64,
    parent_claim: Option<(&Path, &str)>,
) -> Result<i32> {
    let pgid = child.id() as i32;
    let mut stopping_since: Option<Instant> = None;
    let mut stop_reason_sig: Option<i32> = None;
    let mut overran = false;
    let mut parent_revoked = false;
    let mut last_claim_check = Instant::now();

    loop {
        if let Some(status) = child.try_wait()? {
            if parent_revoked {
                return Ok(EXIT_WORKER_LEASE_REFUSED);
            }
            if overran {
                return Ok(EXIT_MAX_RUN_OVERRAN);
            }
            if let Some(sig) = stop_reason_sig {
                return Ok(128 + sig);
            }
            return Ok(status.code().unwrap_or(1));
        }

        if stopping_since.is_none() {
            let sig = RECEIVED_SIGNAL.load(Ordering::SeqCst);
            if sig != 0 {
                stop_reason_sig = Some(sig);
                stopping_since = Some(Instant::now());
                signal_process_group(pgid, sig);
            } else if let Some(max_s) = max_run_secs {
                if grant_instant.elapsed() >= Duration::from_secs(max_s) {
                    overran = true;
                    stopping_since = Some(Instant::now());
                    eprintln!(
                        "peerswarm resource: --max-run {}s exceeded; sending SIGTERM to process group {}",
                        max_s, pgid
                    );
                    signal_process_group(pgid, libc::SIGTERM);
                }
            }
            if stopping_since.is_none() {
                if let Some((claim_dir, fence_id)) = parent_claim {
                    if last_claim_check.elapsed() >= Duration::from_millis(500) {
                        last_claim_check = Instant::now();
                        if let Err(reason) = verify_parent_claim_active(claim_dir, fence_id) {
                            parent_revoked = true;
                            stopping_since = Some(Instant::now());
                            eprintln!(
                                "peerswarm resource: parent lease '{}' is no longer active ({reason}); sending SIGTERM to process group {}",
                                fence_id, pgid
                            );
                            signal_process_group(pgid, libc::SIGTERM);
                        }
                    }
                }
            }
        } else if let Some(started) = stopping_since {
            if started.elapsed() >= Duration::from_secs(stop_grace_secs) {
                eprintln!(
                    "peerswarm resource: stop grace {}s elapsed; sending SIGKILL to process group {}",
                    stop_grace_secs, pgid
                );
                signal_process_group(pgid, libc::SIGKILL);
                let _ = child.wait();
                if parent_revoked {
                    return Ok(EXIT_WORKER_LEASE_REFUSED);
                }
                if overran {
                    return Ok(EXIT_MAX_RUN_OVERRAN);
                }
                return Ok(stop_reason_sig.map(|s| 128 + s).unwrap_or(137));
            }
        }

        thread::sleep(Duration::from_millis(150));
    }
}

/// Daemon lease holder (replaces `build-resource.py` long-lived leases and Python `with` locks).
pub fn hold_locks(ws: &Workspace, conn: &mut Connection, opts: HoldOptions<'_>) -> Result<i32> {
    install_signal_handlers();

    let resolved_locks = if let Some(pool) = opts.pool {
        let picked = pick_from_pool(ws, conn, pool, opts.prefer, &opts.fallback, opts.probe_ssh)?;
        vec![picked]
    } else {
        opts.locks
    };

    let ticket_meta = TicketMeta {
        task: opts.task,
        branch: opts.branch,
        sha: opts.sha,
    };
    let deadline = opts
        .wait_deadline
        .unwrap_or_else(|| Instant::now() + Duration::from_secs(opts.wait_secs));
    let grant = match acquire_ticket_with_meta_deadline(
        ws,
        conn,
        &resolved_locks,
        opts.exclusive,
        opts.is_gate,
        opts.wait_secs,
        deadline,
        opts.max_run_secs,
        false,
        opts.stop_grace_secs,
        opts.owner,
        "peerswarm resource hold",
        &ticket_meta,
    )? {
        Ok(g) => g,
        Err(code) => return Ok(code),
    };

    if let Some(ready) = opts.ready_file {
        if let Some(parent) = ready.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let tmp = ready.with_extension(format!("tmp.{}", std::process::id()));
        std::fs::write(&tmp, serde_json::to_string_pretty(&grant)?)?;
        std::fs::rename(&tmp, ready)?;
    }

    let grant_instant = Instant::now();
    let initial_ppid = unsafe { libc::getppid() };
    let mut exit_code = 0;

    loop {
        let sig = RECEIVED_SIGNAL.load(Ordering::SeqCst);
        if sig != 0 {
            exit_code = 128 + sig;
            break;
        }
        if initial_ppid > 1 && unsafe { libc::getppid() } != initial_ppid {
            // Parent exited without signalling us; clean up automatically
            break;
        }
        if let Some(max_s) = opts.max_run_secs {
            if grant_instant.elapsed() >= Duration::from_secs(max_s) {
                exit_code = EXIT_MAX_RUN_OVERRAN;
                break;
            }
        }
        thread::sleep(Duration::from_millis(200));
    }

    // Stop optional owned container before releasing lease!
    if let Some(container) = opts.container {
        let ssh_host = grant
            .resources
            .first()
            .and_then(|r| ws.config.resources.definitions.get(r))
            .and_then(|d| d.ssh_host.as_deref());
        stop_container_best_effort(container, ssh_host);
    }

    if let Err(err) = release_ticket(conn, grant.ticket_seq) {
        eprintln!(
            "peerswarm resource: warning: failed releasing ticket #{}: {err:#}",
            grant.ticket_seq
        );
    }
    Ok(exit_code)
}

#[derive(Debug, Clone)]
struct WorkerBorrowedLease {
    ticket_seq: i64,
    fence_id: String,
    worker_host: String,
    claim_dir: PathBuf,
    held_locks: Vec<String>,
    requested: Vec<String>,
    parent_alloc_slots: BTreeMap<String, Vec<i64>>,
    parent_exclusive: bool,
    parent_release_by_epoch: Option<f64>,
}

fn parse_remote_fence_id(raw: &str) -> Option<(i64, i64)> {
    let trimmed = raw.trim();
    let (j, t) = trimmed.split_once(':')?;
    if j != j.trim() || t != t.trim() || t.contains(':') {
        return None;
    }
    let job_id = j.parse::<i64>().ok()?;
    let ticket_seq = t.parse::<i64>().ok()?;
    if job_id <= 0 || ticket_seq <= 0 {
        return None;
    }
    Some((job_id, ticket_seq))
}

fn parse_locks_csv(raw: &str) -> Vec<String> {
    let mut out = Vec::new();
    for part in raw.split(',') {
        let clean = part.trim().trim_end_matches(".lock").to_string();
        if !clean.is_empty() && !out.contains(&clean) {
            out.push(clean);
        }
    }
    out
}

fn resource_matches_host(ws: &Workspace, res_name: &str, host_canonical: &str) -> bool {
    if ws.canonicalize_host_name(res_name) == host_canonical {
        return true;
    }
    if let Some(def) = ws.config.resources.definitions.get(res_name) {
        if let Some(ref ssh) = def.ssh_host {
            if ws.canonicalize_host_name(ssh) == host_canonical {
                return true;
            }
        }
    }
    false
}

fn is_worker_local_slot(res_name: &str) -> bool {
    matches!(res_name, "build" | "cpu-gate")
}

/// Verify that the parent remote launcher's persisted claim directory proves an ACTIVE, unfenced
/// parent execution matching `expected_fence_id` (zero remote DB):
/// 1. `<claim_dir>/fenced` (reconciler tombstone) MUST NOT exist.
/// 2. `<claim_dir>/active_fence` MUST exist and equal `expected_fence_id`.
/// 3. `<claim_dir>/launch.lock` MUST be held under an active exclusive kernel `flock` by the
///    parent launcher process (a non-blocking `LOCK_EX | LOCK_NB` attempt MUST fail with EWOULDBLOCK).
fn verify_parent_claim_active(claim_dir: &Path, expected_fence_id: &str) -> std::result::Result<(), String> {
    if !claim_dir.is_dir() {
        return Err(format!(
            "parent claim directory '{}' does not exist",
            claim_dir.display()
        ));
    }
    if claim_dir.join("fenced").exists() {
        return Err(format!(
            "parent claim '{}' has been fenced/revoked by coordinator reconciliation",
            claim_dir.display()
        ));
    }
    let active_fence_path = claim_dir.join("active_fence");
    let recorded = std::fs::read_to_string(&active_fence_path).map_err(|err| {
        format!(
            "missing or unreadable active fence marker '{}': {err}",
            active_fence_path.display()
        )
    })?;
    if recorded.trim() != expected_fence_id {
        return Err(format!(
            "active fence marker '{}' mismatch: found {:?}, expected {:?}",
            active_fence_path.display(),
            recorded.trim(),
            expected_fence_id
        ));
    }
    let lock_path = claim_dir.join("launch.lock");
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&lock_path)
        .map_err(|err| {
            format!(
                "missing or unreadable parent launch lock '{}': {err}",
                lock_path.display()
            )
        })?;
    let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    if rc == 0 {
        // Acquired lock immediately -> NO live parent launcher holds it! Release immediately and fail closed.
        unsafe {
            libc::flock(file.as_raw_fd(), libc::LOCK_UN);
        }
        return Err(format!(
            "parent launcher lock '{}' is not actively held (parent execution has ended)",
            lock_path.display()
        ));
    }
    let err = std::io::Error::last_os_error();
    let code = err.raw_os_error().unwrap_or(0);
    if code == libc::EWOULDBLOCK || code == libc::EAGAIN {
        Ok(())
    } else {
        Err(format!(
            "failed verifying parent launcher lock '{}': {err}",
            lock_path.display()
        ))
    }
}

/// Fail-closed validation for worker-mode lease borrowing (Council #36 Vote #1 + Review #34 B3/I5).
/// Never opens or creates `peerswarm.db`.
fn validate_worker_borrowed_lease(
    ws: &Workspace,
    requested_locks: &[String],
) -> Result<std::result::Result<WorkerBorrowedLease, i32>> {
    let canonical = ws.canonicalize_resources(requested_locks)?;
    let coord = ws.coordinator_host_label();
    let local_host = ws.canonical_host_name.clone();
    let remote_host_env = std::env::var("PEERSWARM_REMOTE_HOST")
        .ok()
        .map(|s| ws.canonicalize_host_name(&s))
        .filter(|s| !s.is_empty());
    let host_hint = remote_host_env
        .as_deref()
        .or(local_host.as_deref())
        .unwrap_or("<host>");

    // 1. Require valid PEERSWARM_REMOTE_FENCE_ID
    let fence_raw = std::env::var("PEERSWARM_REMOTE_FENCE_ID").unwrap_or_default();
    let Some((_job_id, ticket_seq)) = parse_remote_fence_id(&fence_raw) else {
        eprintln!(
            "peerswarm resource: worker mode refused lock {:?}: missing or invalid PEERSWARM_REMOTE_FENCE_ID (expected '<job_id>:<ticket_seq>'); launch this command via `peerswarm job run --host {} --locks {} -- <cmd>` from {}",
            canonical, host_hint, host_hint, coord
        );
        return Ok(Err(EXIT_WORKER_LEASE_REFUSED));
    };
    let fence_id = fence_raw.trim().to_string();

    // 2. Verify canonical local host identity positively matches PEERSWARM_REMOTE_HOST
    //    (resolving `host.toml` `host_name` and tracked `telemetry.host_aliases`, e.g. `oliver` -> `maxq`)
    let Some(remote_host) = remote_host_env else {
        eprintln!(
            "peerswarm resource: worker mode refused lock {:?}: missing PEERSWARM_REMOTE_HOST; launch via `peerswarm job run --host {} --locks {} -- <cmd>` from {}",
            canonical, host_hint, host_hint, coord
        );
        return Ok(Err(EXIT_WORKER_LEASE_REFUSED));
    };
    let Some(actual_local_host) = local_host else {
        eprintln!(
            "peerswarm resource: worker mode refused lock {:?}: cannot determine canonical local hostname to verify PEERSWARM_REMOTE_HOST={}",
            canonical, remote_host
        );
        return Ok(Err(EXIT_WORKER_LEASE_REFUSED));
    };
    if actual_local_host != remote_host {
        eprintln!(
            "peerswarm resource: worker mode refused lock {:?}: canonical local host '{}' does not match PEERSWARM_REMOTE_HOST '{}'",
            canonical, actual_local_host, remote_host
        );
        return Ok(Err(EXIT_WORKER_LEASE_REFUSED));
    }

    // 3. Require PEERSWARM_LOCKS_HELD to explicitly hold THIS worker's host resource
    let held_raw = std::env::var("PEERSWARM_LOCKS_HELD").unwrap_or_default();
    let held_locks = parse_locks_csv(&held_raw);
    if held_locks.is_empty() {
        eprintln!(
            "peerswarm resource: worker mode refused lock {:?}: missing PEERSWARM_LOCKS_HELD for fenced lease '{}'; launch this command via `peerswarm job run --host {} --locks {} -- <cmd>` from {}",
            canonical, fence_id, remote_host, remote_host, coord
        );
        return Ok(Err(EXIT_WORKER_LEASE_REFUSED));
    }
    let parent_holds_this_worker = held_locks
        .iter()
        .any(|h| resource_matches_host(ws, h, &remote_host));
    if !parent_holds_this_worker {
        eprintln!(
            "peerswarm resource: worker mode refused lock {:?}: parent lease '{}' (PEERSWARM_LOCKS_HELD={}) does not hold this worker host '{}'",
            canonical,
            fence_id,
            held_locks.join(","),
            remote_host
        );
        return Ok(Err(EXIT_WORKER_LEASE_REFUSED));
    }

    // 4. Verify active parent execution lifetime via persisted claim dir (`active_fence` + kernel `flock`)
    let claim_dir_raw = std::env::var("PEERSWARM_REMOTE_CLAIM_DIR").unwrap_or_default();
    if claim_dir_raw.trim().is_empty() {
        eprintln!(
            "peerswarm resource: worker mode refused lock {:?}: missing PEERSWARM_REMOTE_CLAIM_DIR for fenced lease '{}'; launch via `peerswarm job run --host {} --locks {} -- <cmd>` from {}",
            canonical, fence_id, remote_host, remote_host, coord
        );
        return Ok(Err(EXIT_WORKER_LEASE_REFUSED));
    }
    let claim_dir = PathBuf::from(claim_dir_raw.trim());
    if let Err(reason) = verify_parent_claim_active(&claim_dir, &fence_id) {
        eprintln!(
            "peerswarm resource: worker mode refused lock {:?}: parent lease '{}' is not active ({reason})",
            canonical, fence_id
        );
        return Ok(Err(EXIT_WORKER_LEASE_REFUSED));
    }

    // 5. Require verified, non-empty parent coordinator allocation metadata consistent with
    //    PEERSWARM_LOCKS_HELD and this worker host (never accept missing/empty/mismatched slots).
    let parent_alloc_slots: BTreeMap<String, Vec<i64>> =
        match std::env::var("PEERSWARM_PARENT_ALLOC_SLOTS") {
            Ok(raw) if !raw.trim().is_empty() => match serde_json::from_str(raw.trim()) {
                Ok(m) => m,
                Err(err) => {
                    eprintln!(
                        "peerswarm resource: worker mode refused lock {:?}: malformed PEERSWARM_PARENT_ALLOC_SLOTS: {err}",
                        canonical
                    );
                    return Ok(Err(EXIT_WORKER_LEASE_REFUSED));
                }
            },
            _ => {
                eprintln!(
                    "peerswarm resource: worker mode refused lock {:?}: missing PEERSWARM_PARENT_ALLOC_SLOTS for fenced lease '{}'; launch via `peerswarm job run --host {} --locks {} -- <cmd>` from {}",
                    canonical, fence_id, remote_host, remote_host, coord
                );
                return Ok(Err(EXIT_WORKER_LEASE_REFUSED));
            }
        };
    if parent_alloc_slots.is_empty() {
        eprintln!(
            "peerswarm resource: worker mode refused lock {:?}: empty PEERSWARM_PARENT_ALLOC_SLOTS for fenced lease '{}'",
            canonical, fence_id
        );
        return Ok(Err(EXIT_WORKER_LEASE_REFUSED));
    }
    let mut has_worker_host_alloc = false;
    for (res_name, slots) in &parent_alloc_slots {
        if slots.is_empty() || slots.iter().any(|s| *s < 0) {
            eprintln!(
                "peerswarm resource: worker mode refused lock {:?}: invalid slot allocation {:?} for resource '{}' in PEERSWARM_PARENT_ALLOC_SLOTS",
                canonical, slots, res_name
            );
            return Ok(Err(EXIT_WORKER_LEASE_REFUSED));
        }
        if !held_locks.iter().any(|h| h == res_name) {
            eprintln!(
                "peerswarm resource: worker mode refused lock {:?}: PEERSWARM_PARENT_ALLOC_SLOTS resource '{}' is not present in PEERSWARM_LOCKS_HELD ({})",
                canonical,
                res_name,
                held_locks.join(",")
            );
            return Ok(Err(EXIT_WORKER_LEASE_REFUSED));
        }
        if resource_matches_host(ws, res_name, &remote_host) {
            has_worker_host_alloc = true;
        }
    }
    if !has_worker_host_alloc {
        eprintln!(
            "peerswarm resource: worker mode refused lock {:?}: PEERSWARM_PARENT_ALLOC_SLOTS does not contain an active slot allocation for worker host '{}'",
            canonical, remote_host
        );
        return Ok(Err(EXIT_WORKER_LEASE_REFUSED));
    }
    let parent_exclusive = match std::env::var("PEERSWARM_PARENT_EXCLUSIVE") {
        Ok(raw) if !raw.trim().is_empty() => match raw.trim().to_ascii_lowercase().as_str() {
            "1" | "true" => true,
            "0" | "false" => false,
            other => {
                eprintln!(
                    "peerswarm resource: worker mode refused lock {:?}: malformed PEERSWARM_PARENT_EXCLUSIVE {:?}",
                    canonical, other
                );
                return Ok(Err(EXIT_WORKER_LEASE_REFUSED));
            }
        },
        _ => false,
    };
    let parent_release_by_epoch = match std::env::var("PEERSWARM_PARENT_RELEASE_BY_EPOCH") {
        Ok(raw) if !raw.trim().is_empty() => match raw.trim().parse::<f64>() {
            Ok(v) if v.is_finite() => Some(v),
            _ => {
                eprintln!(
                    "peerswarm resource: worker mode refused lock {:?}: malformed PEERSWARM_PARENT_RELEASE_BY_EPOCH {:?}",
                    canonical, raw
                );
                return Ok(Err(EXIT_WORKER_LEASE_REFUSED));
            }
        },
        _ => None,
    };

    // 6. Enforce strict per-resource borrowing scope: ONLY worker-local slots (`build`, `cpu-gate`)
    //    or this worker's own held host resource!
    for req in &canonical {
        let allowed = if is_worker_local_slot(req) {
            true // parent_holds_this_worker already proven above!
        } else {
            held_locks.iter().any(|h| h == req) && resource_matches_host(ws, req, &remote_host)
        };

        if !allowed {
            eprintln!(
                "peerswarm resource: worker mode refused lock '{}': not covered by parent fenced lease '{}' on worker '{}' (PEERSWARM_LOCKS_HELD={}); workers may only borrow their own fenced host lease for worker-local resources (build, cpu-gate, or held host)",
                req,
                fence_id,
                remote_host,
                held_locks.join(",")
            );
            return Ok(Err(EXIT_WORKER_LEASE_REFUSED));
        }
    }

    Ok(Ok(WorkerBorrowedLease {
        ticket_seq,
        fence_id,
        worker_host: remote_host,
        claim_dir,
        held_locks,
        requested: canonical,
        parent_alloc_slots,
        parent_exclusive,
        parent_release_by_epoch,
    }))
}

/// Worker-mode `resource exec`: validates forwarded fenced parent lease and executes CMD directly
/// (respecting `--preflight`, `--nice`, `--max-run`, `--stop-grace`, and signal forwarding)
/// with ZERO local `peerswarm.db` created or opened.
/// Preserves the parent's actual `PEERSWARM_LOCKS_HELD` unchanged and exports borrowed worker-local
/// aliases separately in `PEERSWARM_BORROWED_LOCKS`.
pub fn exec_with_locks_worker(ws: &Workspace, opts: ExecOptions<'_>) -> Result<i32> {
    if opts.command.is_empty() {
        bail!("no command specified after `--`");
    }
    install_signal_handlers();

    let lease = match validate_worker_borrowed_lease(ws, &opts.locks)? {
        Ok(l) => l,
        Err(code) => return Ok(code),
    };

    if let Some(pf) = opts.preflight {
        if let Err(err) = run_preflight(pf, opts.preflight_timeout_secs) {
            eprintln!("peerswarm resource: preflight failed in worker mode: {err}");
            return Ok(EXIT_PREFLIGHT_FAILED);
        }
        if let Err(reason) = verify_parent_claim_active(&lease.claim_dir, &lease.fence_id) {
            eprintln!(
                "peerswarm resource: worker mode refused launch after preflight: parent lease '{}' is no longer active ({reason})",
                lease.fence_id
            );
            return Ok(EXIT_WORKER_LEASE_REFUSED);
        }
    }

    let grant_instant = Instant::now();
    // Preserve actual parent coordinator locks without injecting worker-local aliases as global locks.
    let parent_held_csv = lease.held_locks.join(",");
    let borrowed_csv = lease.requested.join(",");

    let mut cmd = Command::new(&opts.command[0]);
    cmd.args(&opts.command[1..]);
    cmd.env("PEERSWARM_HOST_ROLE", "worker");
    cmd.env("PEERSWARM_LOCKS_HELD", &parent_held_csv);
    cmd.env("PEERSWARM_BORROWED_LOCKS", &borrowed_csv);
    cmd.env("PEERSWARM_REMOTE_FENCE_ID", &lease.fence_id);
    cmd.env("PEERSWARM_REMOTE_HOST", &lease.worker_host);
    cmd.env("PEERSWARM_REMOTE_CLAIM_DIR", &lease.claim_dir);
    cmd.env("PEERSWARM_RESOURCE_TICKET", lease.ticket_seq.to_string());
    if let Ok(slots_json) = serde_json::to_string(&lease.parent_alloc_slots) {
        cmd.env("PEERSWARM_PARENT_ALLOC_SLOTS", slots_json);
    }
    cmd.env(
        "PEERSWARM_PARENT_EXCLUSIVE",
        if lease.parent_exclusive { "1" } else { "0" },
    );
    if let Some(rel) = lease.parent_release_by_epoch {
        cmd.env("PEERSWARM_PARENT_RELEASE_BY_EPOCH", format!("{rel:.3}"));
    }
    if let Some(prefix) = &ws.config.resources.compat_env_prefix {
        cmd.env(format!("{prefix}_LOCKS_HELD"), &parent_held_csv);
    }
    // Review #216 (I4): apply default `CARGO_BUILD_JOBS` cap in nested worker `resource exec`
    // using the PARENT's held locks (`lease.held_locks`, e.g. `maxq-build`), NOT the borrowed
    // worker-local alias (`build`). Note: default env cap only (explicit `cargo -j N` still wins).
    if let Some(max_jobs) = effective_default_build_jobs(ws, &lease.held_locks) {
        let existing = std::env::var("CARGO_BUILD_JOBS").ok();
        let eff = clamp_build_jobs(existing.as_deref(), max_jobs);
        cmd.env("CARGO_BUILD_JOBS", eff.to_string());
    }
    let nice_val = opts.nice;
    unsafe {
        cmd.pre_exec(move || {
            libc::setpgid(0, 0);
            if let Some(n) = nice_val {
                set_nice(n);
            }
            Ok(())
        });
    }

    let mut child = cmd
        .spawn()
        .with_context(|| format!("failed spawning '{}'", opts.command[0]))?;

    supervise_child(
        &mut child,
        opts.max_run_secs,
        grant_instant,
        opts.stop_grace_secs,
        Some((&lease.claim_dir, &lease.fence_id)),
    )
}

/// Worker-mode `resource hold`: validates forwarded fenced parent lease, writes `--ready-file`
/// atomically with accurate parent allocation metadata (`borrowed: true`, actual parent slots,
/// exclusivity, and release deadline), and holds until signal / parent exit / parent claim
/// revocation / `--max-run` with ZERO DB access.
pub fn hold_locks_worker(ws: &Workspace, opts: HoldOptions<'_>) -> Result<i32> {
    install_signal_handlers();

    if opts.locks.is_empty() {
        if let Some(pool) = opts.pool {
            eprintln!(
                "peerswarm resource: worker mode cannot pick from global pool '{}'; run coordinator pool selection on {}",
                pool,
                ws.coordinator_host_label()
            );
            return Ok(EXIT_WORKER_LEASE_REFUSED);
        }
        bail!("provide --locks");
    }

    let lease = match validate_worker_borrowed_lease(ws, &opts.locks)? {
        Ok(l) => l,
        Err(code) => return Ok(code),
    };

    let grant = GrantInfo {
        ticket_seq: lease.ticket_seq,
        host: Some(lease.worker_host.clone()),
        resources: lease.held_locks.clone(),
        slots: lease.parent_alloc_slots.clone(),
        exclusive: lease.parent_exclusive,
        is_gate: opts.is_gate,
        pid: std::process::id() as i64,
        owner: opts.owner.to_string(),
        backfilled_ahead_of: None,
        release_by_epoch: lease.parent_release_by_epoch,
        granted_at: now_iso(),
        borrowed: true,
        parent_fence_id: Some(lease.fence_id.clone()),
        parent_host: Some(lease.worker_host.clone()),
        borrowed_resources: lease.requested.clone(),
    };

    if let Some(ready) = opts.ready_file {
        if let Some(parent) = ready.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let tmp = ready.with_extension(format!("tmp.{}", std::process::id()));
        std::fs::write(&tmp, serde_json::to_string_pretty(&grant)?)?;
        std::fs::rename(&tmp, ready)?;
    }

    let grant_instant = Instant::now();
    let initial_ppid = unsafe { libc::getppid() };
    let mut exit_code = 0;

    loop {
        let sig = RECEIVED_SIGNAL.load(Ordering::SeqCst);
        if sig != 0 {
            exit_code = 128 + sig;
            break;
        }
        if initial_ppid > 1 && unsafe { libc::getppid() } != initial_ppid {
            break;
        }
        if verify_parent_claim_active(&lease.claim_dir, &lease.fence_id).is_err() {
            eprintln!(
                "peerswarm resource: worker hold exiting because parent lease '{}' is no longer active",
                lease.fence_id
            );
            exit_code = EXIT_WORKER_LEASE_REFUSED;
            break;
        }
        if let Some(max_s) = opts.max_run_secs {
            if grant_instant.elapsed() >= Duration::from_secs(max_s) {
                exit_code = EXIT_MAX_RUN_OVERRAN;
                break;
            }
        }
        thread::sleep(Duration::from_millis(200));
    }

    if let Some(container) = opts.container {
        stop_container_best_effort(container, None);
    }

    Ok(exit_code)
}

fn stop_container_best_effort(container: &str, ssh_host: Option<&str>) {
    if let Some(host) = ssh_host {
        let _ = Command::new("ssh")
            .args([
                "-o",
                "BatchMode=yes",
                "-o",
                "ConnectTimeout=5",
                host,
                "docker",
                "stop",
                "-t",
                "10",
                container,
            ])
            .output();
    } else {
        let _ = Command::new("docker")
            .args(["stop", "-t", "10", container])
            .output();
    }
}

pub fn manual_release(conn: &mut Connection, seq: i64, force: bool) -> Result<()> {
    let deadline = Instant::now() + RELEASE_BUSY_MAX_WAIT;
    crate::db::retry_sqlite_busy_bounded_with_sleep(
        RELEASE_BUSY_MAX_RETRIES,
        RELEASE_BUSY_MAX_WAIT,
        crate::db::SQLITE_BUSY_RETRY_BASE,
        crate::db::SQLITE_BUSY_RETRY_MAX,
        make_resource_retry_sleep(),
        || {
            let remaining = deadline.saturating_duration_since(Instant::now());
            let mut guard = crate::db::BusyTimeoutGuard::clamp(conn, remaining);
            let tx = guard
                .conn()
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            let row: Option<(String, i64, i64, Option<i64>, String)> = tx
                .query_row(
                    "SELECT state, pid, pid_start_ticks, fenced_job_id, resources_json FROM resource_tickets WHERE seq = ?1",
                    params![seq],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
                )
                .optional()?;
            let Some((state, pid, ticks, fenced_job_id, resources_json)) = row else {
                bail!("resource ticket #{seq} not found");
            };
            if state == "released" {
                tx.commit()?;
                return Ok(());
            }
            if let Some(job_id) = fenced_job_id {
                if !force {
                    bail!(
                        "ticket #{seq} is durably fenced to job #{job_id}; verify cleanup before authorizing a forced release"
                    );
                }
            }
            if is_process_alive(pid, ticks) && !force {
                bail!(
                    "ticket #{seq} is still owned by live PID {pid}; pass --force to forcibly release"
                );
            }
            tx.execute("DELETE FROM resource_allocations WHERE ticket_seq = ?1", params![seq])?;
            tx.execute(
                "UPDATE resource_tickets SET fenced_job_id = NULL, state = 'released', released_at = ?1, release_by_epoch = NULL WHERE seq = ?2",
                params![now_iso(), seq],
            )?;
            log_event(
                &tx,
                "resource.release",
                "operator",
                &format!("Manually released resource ticket #{seq}"),
                Some(&serde_json::json!({
                    "ticket_seq": seq,
                    "forced": force,
                    "fenced_job_id": fenced_job_id,
                    "resources": serde_json::from_str::<serde_json::Value>(&resources_json)
                        .unwrap_or(serde_json::Value::String(resources_json)),
                    "cleanup_verified_by_peerswarm": false,
                })),
            )?;
            tx.commit()?;
            Ok(())
        },
    )
}

fn merge_held_env(var: &str, added: &[String]) -> String {
    let mut list: Vec<String> = std::env::var(var)
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect();
    for a in added {
        if !list.contains(a) {
            list.push(a.clone());
        }
    }
    list.join(",")
}

fn load_active_tickets(conn: &Connection) -> Result<Vec<ResourceTicket>> {
    let mut stmt = conn.prepare(
        "SELECT seq, resources_json, exclusive, is_gate, state, pid, pid_start_ticks,
                owner, command, max_run_secs, stop_grace_secs, release_by_epoch,
                backfilled_ahead_of, enclosing_gate_seq, fenced_job_id,
                job_id, task, branch, sha,
                created_at, granted_at, released_at
         FROM resource_tickets WHERE state IN ('queued', 'held') ORDER BY seq ASC",
    )?;
    let mut out = Vec::new();
    for r in stmt.query_map([], map_ticket)? {
        out.push(r?);
    }
    Ok(out)
}

fn load_tickets_by_state_in_tx(
    tx: &rusqlite::Transaction<'_>,
    state: &str,
) -> Result<Vec<ResourceTicket>> {
    let mut stmt = tx.prepare(
        "SELECT seq, resources_json, exclusive, is_gate, state, pid, pid_start_ticks,
                owner, command, max_run_secs, stop_grace_secs, release_by_epoch,
                backfilled_ahead_of, enclosing_gate_seq, fenced_job_id,
                job_id, task, branch, sha,
                created_at, granted_at, released_at
         FROM resource_tickets WHERE state = ?1 ORDER BY seq ASC",
    )?;
    let mut out = Vec::new();
    for r in stmt.query_map(params![state], map_ticket)? {
        out.push(r?);
    }
    Ok(out)
}

fn load_allocations(conn: &Connection) -> Result<HashMap<i64, HashMap<String, Vec<i64>>>> {
    let mut stmt = conn.prepare(
        "SELECT ticket_seq, resource, slot_index FROM resource_allocations ORDER BY resource, slot_index",
    )?;
    let mut out: HashMap<i64, HashMap<String, Vec<i64>>> = HashMap::new();
    for row in stmt.query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?, r.get::<_, i64>(2)?)))? {
        let (seq, res, slot) = row?;
        out.entry(seq).or_default().entry(res).or_default().push(slot);
    }
    Ok(out)
}

fn load_allocations_in_tx(
    tx: &rusqlite::Transaction<'_>,
) -> Result<HashMap<i64, HashMap<String, Vec<i64>>>> {
    let mut stmt = tx.prepare(
        "SELECT ticket_seq, resource, slot_index FROM resource_allocations ORDER BY resource, slot_index",
    )?;
    let mut out: HashMap<i64, HashMap<String, Vec<i64>>> = HashMap::new();
    for row in stmt.query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?, r.get::<_, i64>(2)?)))? {
        let (seq, res, slot) = row?;
        out.entry(seq).or_default().entry(res).or_default().push(slot);
    }
    Ok(out)
}

fn map_ticket(r: &rusqlite::Row<'_>) -> rusqlite::Result<ResourceTicket> {
    let res_json: String = r.get(1)?;
    let resources: Vec<String> = serde_json::from_str(&res_json).unwrap_or_default();
    Ok(ResourceTicket {
        seq: r.get(0)?,
        resources,
        exclusive: r.get::<_, i64>(2)? != 0,
        is_gate: r.get::<_, i64>(3)? != 0,
        state: r.get(4)?,
        pid: r.get(5)?,
        pid_start_ticks: r.get(6)?,
        owner: r.get(7)?,
        command: r.get(8)?,
        max_run_secs: r.get(9)?,
        stop_grace_secs: r.get(10)?,
        release_by_epoch: r.get(11)?,
        backfilled_ahead_of: r.get(12)?,
        enclosing_gate_seq: r.get(13)?,
        fenced_job_id: r.get(14)?,
        job_id: r.get(15)?,
        task: r.get(16)?,
        branch: r.get(17)?,
        sha: r.get(18)?,
        created_at: r.get(19)?,
        granted_at: r.get(20)?,
        released_at: r.get(21)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_cgroup_systemd_unit() {
        let v2 = "0::/user.slice/user-1000.slice/user@1000.service/app.slice/peerswarm-job-kv-gate-42.service\n";
        assert_eq!(
            parse_cgroup_systemd_unit(v2).as_deref(),
            Some("peerswarm-job-kv-gate-42.service")
        );
        let v1 = "1:name=systemd:/user.slice/peerswarm-job-bench-7.service\n";
        assert_eq!(
            parse_cgroup_systemd_unit(v1).as_deref(),
            Some("peerswarm-job-bench-7.service")
        );
        assert_eq!(parse_cgroup_systemd_unit("0::/init.scope\n"), None);
    }

    #[test]
    fn test_cgroup_systemd_unit_rejects_pid_reuse() {
        let (pid, real_ticks) = current_pid_and_ticks();
        let bogus_ticks = real_ticks.wrapping_add(12345).max(1);
        assert_ne!(bogus_ticks, real_ticks);
        // Mismatched start_ticks (recycled PID) MUST return None without trusting /proc/<pid>/cgroup (Review #56 N1).
        assert_eq!(cgroup_systemd_unit_for_pid(pid, bogus_ticks), None);
    }

    fn make_item85_test_workspace() -> (tempfile::TempDir, Workspace) {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        std::fs::create_dir_all(repo.join("peerswarm.state/work")).unwrap();
        std::fs::write(
            repo.join("peerswarm.toml"),
            r#"
[project]
name = "item85-unit"
master = "agy"

[telemetry]
host_aliases = { local = "raptor", oliver = "maxq" }

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-high"

[resources]
order = ["sparks", "gpu0", "gpu1", "rhea", "kakapo", "maxq", "maxq-build", "seed-legacy", "build", "cpu-gate"]

[resources.definitions.sparks]
capacity = 1

[resources.definitions.gpu0]
capacity = 1

[resources.definitions.gpu1]
capacity = 1

[resources.definitions.rhea]
capacity = 1
ssh_host = "rhea"

[resources.definitions.kakapo]
capacity = 3
ssh_host = "kakapo"

[resources.definitions.maxq]
capacity = 1
ssh_host = "maxq"

[resources.definitions.maxq-build]
capacity = 3
ssh_host = "maxq"
default_build_jobs = 8
pressure_check = true
max_cpu_psi_avg10 = 10.0
max_mem_psi_avg10 = 5.0

[resources.definitions.seed-legacy]
capacity = 2

[resources.definitions.build]
capacity = 5
default_build_jobs = 16

[resources.definitions.cpu-gate]
capacity = 3
"#,
        )
        .unwrap();
        let ws = Workspace::load_from_root(repo).unwrap();
        (tmp, ws)
    }

    #[test]
    fn test_canceled_local_hardware_ticket_is_not_granted() {
        let (_tmp, ws) = make_item85_test_workspace();
        let mut conn = crate::db::open_workspace_db(&ws).unwrap();
        conn.execute(
            "INSERT INTO jobs (id, name, unit_name, workdir, command, log_path,
                exit_file, started_at, exec_mode, cancel_requested)
             VALUES (1, 'fixture', 'stop.service', '.', 'true', 'log', 'exit',
                     CURRENT_TIMESTAMP, 'local', 1)",
            [],
        ).unwrap();
        let (pid, ticks) = current_pid_and_ticks();
        conn.execute(
            r#"INSERT INTO resource_tickets (seq, job_id, resources_json, state,
                pid, pid_start_ticks, created_at)
             VALUES (1, 1, '["gpu0"]', 'queued', ?1, ?2, CURRENT_TIMESTAMP)"#,
            params![pid, ticks],
        ).unwrap();
        assert!(try_grant_ticket(
            &ws, &mut conn, 1, &["gpu0".into()], true, false, Some(30),
            false, 5, &HashSet::new(), None, None,
        ).unwrap().is_none());
        let allocations: i64 = conn.query_row(
            "SELECT COUNT(*) FROM resource_allocations", [], |r| r.get(0),
        ).unwrap();
        assert_eq!(allocations, 0);
        // A terminal CPU-only stop remains an ordinary successful read.
        conn.execute(
            r#"INSERT INTO jobs (id,name,unit_name,workdir,command,log_path,exit_file,
                       started_at,exec_mode,status,locks_json)
                VALUES (2,'cpu','cpu.service','.','true','log','exit',CURRENT_TIMESTAMP,
                        'local','stopped','["build"]')"#,
            [],
        ).unwrap();
        assert_eq!(crate::jobs::stop_job(&ws, &conn, "2").unwrap().status, "stopped");
    }

    #[test]
    fn test_validate_locks_for_remote_host_enforces_host_ownership() {
        let (_tmp, ws) = make_item85_test_workspace();

        // Coordinator-local locks MUST be rejected for remote --host maxq.
        // Review #216 N3: compile locks (`build`, `cpu-gate`) must suggest ONLY build locks
        // (`maxq-build`) — NEVER exclusive/GPU lock `maxq` — and warn omitting `--locks` gives no protection.
        for compile_lock in ["build", "cpu-gate"] {
            let err = validate_locks_for_remote_host(&ws, "maxq", &[compile_lock.to_string()])
                .unwrap_err();
            let msg = format!("{err:#}");
            assert!(msg.contains(compile_lock), "error missing lock name: {msg}");
            assert!(msg.contains("raptor"), "error missing local host name 'raptor': {msg}");
            assert!(msg.contains("maxq-build"), "error must name maxq-build: {msg}");
            assert!(
                msg.contains("do not use exclusive/GPU locks for compiles"),
                "compile refusal must warn against GPU locks: {msg}"
            );
            assert!(
                msg.contains("omitting --locks provides no concurrency protection"),
                "refusal must state omitting --locks gives no protection: {msg}"
            );
        }
        // Serving Spark (`rhea`, cap=1 exclusive only) compile refusal must NOT suggest `rhea` for compiles
        let err_rhea =
            validate_locks_for_remote_host(&ws, "rhea", &["build".to_string()]).unwrap_err();
        let msg_rhea = format!("{err_rhea:#}");
        assert!(
            msg_rhea.contains("No build lock is configured for 'rhea'")
                && msg_rhea.contains("do not use exclusive/GPU lock(s) [rhea] for CPU compiles")
                && msg_rhea.contains("omitting --locks provides no concurrency protection"),
            "unexpected rhea compile refusal: {msg_rhea}"
        );

        for local_hw in ["gpu0", "gpu1", "sparks"] {
            let err =
                validate_locks_for_remote_host(&ws, "maxq", &[local_hw.to_string()]).unwrap_err();
            let msg = format!("{err:#}");
            assert!(msg.contains(local_hw), "error missing lock name: {msg}");
            assert!(msg.contains("raptor"), "error missing local host name 'raptor': {msg}");
            assert!(
                msg.contains("maxq-build") && msg.contains("maxq"),
                "error must list configured maxq locks by role: {msg}"
            );
            assert!(msg.contains("omitting --locks provides no concurrency protection"));
        }

        // Wrong remote host lock MUST be rejected
        let err_wrong =
            validate_locks_for_remote_host(&ws, "maxq", &["kakapo".to_string()]).unwrap_err();
        let msg_wrong = format!("{err_wrong:#}");
        assert!(msg_wrong.contains("kakapo"), "got: {msg_wrong}");
        assert!(msg_wrong.contains("maxq-build"), "got: {msg_wrong}");

        // Mixed valid + invalid locks MUST fail closed
        let err_mixed = validate_locks_for_remote_host(
            &ws,
            "maxq",
            &["maxq-build".to_string(), "build".to_string()],
        )
        .unwrap_err();
        assert!(format!("{err_mixed:#}").contains("build"));

        // Matching remote host locks (and host alias `oliver` -> `maxq`) MUST succeed
        assert!(validate_locks_for_remote_host(&ws, "maxq", &["maxq-build".to_string()]).is_ok());
        assert!(validate_locks_for_remote_host(&ws, "maxq", &["maxq".to_string()]).is_ok());
        assert!(validate_locks_for_remote_host(&ws, "oliver", &["maxq-build".to_string()]).is_ok());

        // Local host aliases (`local`, `raptor`) allow coordinator-local locks
        assert!(validate_locks_for_remote_host(&ws, "local", &["build".to_string()]).is_ok());
        assert!(validate_locks_for_remote_host(&ws, "raptor", &["build".to_string()]).is_ok());

        // Legacy resource without ssh_host still matches when resource name == host name
        assert!(
            validate_locks_for_remote_host(&ws, "seed-legacy", &["seed-legacy".to_string()])
                .is_ok()
        );
        // Reserved local lock names never match even if someone passed `--host build`
        assert!(validate_locks_for_remote_host(&ws, "build", &["build".to_string()]).is_err());

        // Unconfigured host gives actionable message suggesting peerswarm.toml & warning on omitting --locks
        let err_unknown =
            validate_locks_for_remote_host(&ws, "unconfigured-box", &["build".to_string()])
                .unwrap_err();
        let msg_unknown = format!("{err_unknown:#}");
        assert!(msg_unknown.contains("No locks are configured for 'unconfigured-box'"));
        assert!(msg_unknown.contains("omitting --locks provides no concurrency protection"));

        // Review #216 (I1): multi-lock requests combining a pressure_check resource with any other
        // lock MUST fail closed; single pressure lock and non-pressure multi-locks succeed.
        assert!(validate_pressure_lock_combination(&ws, &["maxq-build".into()]).is_ok());
        assert!(
            validate_pressure_lock_combination(&ws, &["sparks".into(), "gpu0".into(), "gpu1".into()])
                .is_ok()
        );
        let err_combo1 =
            validate_pressure_lock_combination(&ws, &["maxq".into(), "maxq-build".into()])
                .unwrap_err();
        assert!(
            format!("{err_combo1:#}").contains("cannot be combined with other locks"),
            "got: {err_combo1:#}"
        );
        let err_combo2 =
            validate_pressure_lock_combination(&ws, &["maxq-build".into(), "build".into()])
                .unwrap_err();
        assert!(format!("{err_combo2:#}").contains("maxq-build"));
    }

    #[test]
    fn test_default_build_jobs_and_psi_parsing() {
        let (_tmp, ws) = make_item85_test_workspace();

        assert_eq!(effective_default_build_jobs(&ws, &["maxq-build".into()]), Some(8));
        assert_eq!(effective_default_build_jobs(&ws, &["build".into()]), Some(16));
        assert_eq!(effective_default_build_jobs(&ws, &["maxq".into()]), None);
        assert_eq!(
            effective_default_build_jobs(&ws, &["build".into(), "maxq-build".into()]),
            Some(8)
        );

        assert_eq!(clamp_build_jobs(None, 8), 8);
        assert_eq!(clamp_build_jobs(Some(""), 8), 8);
        assert_eq!(clamp_build_jobs(Some("0"), 8), 8);
        assert_eq!(clamp_build_jobs(Some("not-a-num"), 8), 8);
        assert_eq!(clamp_build_jobs(Some("4"), 8), 4);
        assert_eq!(clamp_build_jobs(Some("8"), 8), 8);
        assert_eq!(clamp_build_jobs(Some("24"), 8), 8);

        let psi_cpu = "some avg10=12.34 avg60=5.67 avg300=1.23 total=999\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=0\n";
        assert_eq!(parse_psi_some_avg10(psi_cpu), Ok(12.34));
        assert!(parse_psi_some_avg10("full avg10=99.0\n").is_err());
        assert!(parse_psi_some_avg10("").is_err());
        assert!(parse_psi_some_avg10("some avg10=NaN avg60=0.0\n").is_err());
        assert!(parse_psi_some_avg10("some avg10=inf avg60=0.0\n").is_err());
        assert!(parse_psi_some_avg10("some avg10=-1.5 avg60=0.0\n").is_err());
        assert!(parse_psi_some_avg10("some avg10=oops avg60=0.0\n").is_err());

        // Review #216 (I3): BOTH CPU and memory PSI values are required and must be valid finite >= 0
        let remote_ok = "CPU:some avg10=18.50 avg60=2.00 avg300=0.50 total=10\nMEM:some avg10=3.25 avg60=1.00 avg300=0.25 total=5\n";
        let sample = parse_remote_psi_output(remote_ok).unwrap();
        assert_eq!(sample.cpu_avg10, 18.50);
        assert_eq!(sample.mem_avg10, 3.25);

        assert!(parse_remote_psi_output("CPU:\nMEM:some avg10=1.00 total=1\n").is_err());
        assert!(parse_remote_psi_output("CPU:some avg10=1.00 total=1\nMEM:\n").is_err());
        assert!(parse_remote_psi_output("MEM:some avg10=1.00 total=1\n").is_err());
        assert!(parse_remote_psi_output("CPU:some avg10=1.00 total=1\n").is_err());
        assert!(parse_remote_psi_output("CPU:some avg10=NaN total=1\nMEM:some avg10=1.00 total=1\n").is_err());
        assert!(parse_remote_psi_output("CPU:some avg10=1.00 total=1\nMEM:some avg10=-0.1 total=1\n").is_err());
    }

    struct SleepChildGuard {
        child: Option<std::process::Child>,
        pid: i64,
        ticks: i64,
    }

    impl SleepChildGuard {
        fn spawn() -> Self {
            let child = Command::new("sleep")
                .arg("60")
                .spawn()
                .expect("spawn sleep child for resource lock test");
            let pid = child.id() as i64;
            let ticks = crate::proc_util::read_proc_stat(pid)
                .map(|s| s.start_ticks)
                .unwrap_or(0);
            Self {
                child: Some(child),
                pid,
                ticks,
            }
        }

        fn kill_and_wait(&mut self) {
            if let Some(mut c) = self.child.take() {
                let _ = c.kill();
                let _ = c.wait();
            }
        }
    }

    impl Drop for SleepChildGuard {
        fn drop(&mut self) {
            self.kill_and_wait();
        }
    }

    fn open_short_busy_conn(path: &Path, timeout_ms: u64) -> Connection {
        let conn = crate::db::open_db(path).unwrap();
        conn.busy_timeout(Duration::from_millis(timeout_ms)).unwrap();
        conn
    }

    #[test]
    fn test_lease_wait_polling_survives_sqlite_busy_and_preserves_fifo_position() {
        let (_tmp, ws) = make_item85_test_workspace();
        let conn = crate::db::open_workspace_db(&ws).unwrap();

        let mut holder_child = SleepChildGuard::spawn();
        let later_waiter_child = SleepChildGuard::spawn();

        // Ticket #1 holds gpu0 via a live non-ancestor process.
        conn.execute(
            "INSERT INTO resource_tickets (
                seq, resources_json, exclusive, is_gate, state, pid, pid_start_ticks,
                owner, command, created_at, granted_at
             ) VALUES (1, '[\"gpu0\"]', 1, 0, 'held', ?1, ?2, 'holder-1', 'sleep', ?3, ?3)",
            params![holder_child.pid, holder_child.ticks, now_iso()],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (1, 'gpu0', 0)",
            [],
        )
        .unwrap();
        drop(conn);

        // Waiter thread uses a short 25ms busy_timeout so any >25ms write lock triggers SQLITE_BUSY.
        let ws_waiter = Workspace::load_from_root(ws.repo_root.clone()).unwrap();
        let db_path_waiter = ws.db_path.clone();
        let (tx_res, rx_res) = std::sync::mpsc::channel();
        let waiter_handle = thread::spawn(move || {
            let mut wconn = open_short_busy_conn(&db_path_waiter, 25);
            let res = acquire_ticket_with_meta(
                &ws_waiter,
                &mut wconn,
                &["gpu0".to_string()],
                true,
                false,
                10,
                Some(60),
                false,
                5,
                "fifo-waiter",
                "cmd-waiter",
                &TicketMeta::default(),
            );
            let _ = tx_res.send(res);
        });

        // Deterministically wait for the waiter to enqueue FIFO ticket #2.
        let mut locker = crate::db::open_db(&ws.db_path).unwrap();
        let wait_enq_deadline = Instant::now() + Duration::from_secs(5);
        let waiter_seq: i64 = loop {
            let found: Option<i64> = locker
                .query_row(
                    "SELECT seq FROM resource_tickets WHERE owner = 'fifo-waiter' AND state = 'queued'",
                    [],
                    |r| r.get(0),
                )
                .optional()
                .unwrap();
            if let Some(seq) = found {
                break seq;
            }
            assert!(Instant::now() < wait_enq_deadline, "waiter never enqueued");
            thread::sleep(Duration::from_millis(20));
        };
        assert_eq!(waiter_seq, 2);

        // Insert a newer queued ticket #3 behind ticket #2 to prove FIFO order is never lost.
        locker
            .execute(
                "INSERT INTO resource_tickets (
                    seq, resources_json, exclusive, is_gate, state, pid, pid_start_ticks,
                    owner, command, created_at
                 ) VALUES (3, '[\"gpu0\"]', 1, 0, 'queued', ?1, ?2, 'later-waiter', 'later', ?3)",
                params![later_waiter_child.pid, later_waiter_child.ticks, now_iso()],
            )
            .unwrap();

        // Hold an explicit BEGIN IMMEDIATE write lock longer than waiter's 25ms busy_timeout,
        // and kill holder_child while holding the lock so waiter's read precheck detects a
        // reapable dead holder and enters BEGIN IMMEDIATE -> guaranteed SQLITE_BUSY retries!
        let write_tx = locker
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();
        holder_child.kill_and_wait();

        let early = rx_res.recv_timeout(Duration::from_millis(500));
        assert!(
            matches!(early, Err(std::sync::mpsc::RecvTimeoutError::Timeout)),
            "waiter must survive transient SQLITE_BUSY instead of failing early: {early:?}"
        );
        write_tx.commit().unwrap();

        let grant = rx_res
            .recv_timeout(Duration::from_secs(5))
            .expect("waiter should acquire lease promptly after writer commits")
            .expect("acquire_ticket_with_meta must succeed after transient SQLITE_BUSY")
            .expect("waiter must receive GrantInfo");
        waiter_handle.join().unwrap();

        // Exact FIFO ticket #2 preserved, never re-enqueued behind #3!
        assert_eq!(grant.ticket_seq, 2);
        let total_tickets: i64 = locker
            .query_row("SELECT COUNT(*) FROM resource_tickets", [], |r| r.get(0))
            .unwrap();
        assert_eq!(total_tickets, 3, "waiter must never create duplicate tickets on SQLITE_BUSY");
        let later_state: String = locker
            .query_row("SELECT state FROM resource_tickets WHERE seq = 3", [], |r| r.get(0))
            .unwrap();
        assert_eq!(later_state, "queued", "FIFO order must keep ticket #3 queued behind #2");

        release_ticket(&mut locker, grant.ticket_seq).unwrap();
    }

    #[test]
    fn test_ticket_enqueue_and_release_survive_sqlite_busy() {
        let (_tmp, ws) = make_item85_test_workspace();
        let mut locker = crate::db::open_workspace_db(&ws).unwrap();

        // 1. Hold BEGIN IMMEDIATE while a waiter tries to enqueue with 25ms busy_timeout.
        let write_tx = locker
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();
        let ws_enq = Workspace::load_from_root(ws.repo_root.clone()).unwrap();
        let db_path_enq = ws.db_path.clone();
        let (tx_enq, rx_enq) = std::sync::mpsc::channel();
        let enq_handle = thread::spawn(move || {
            let mut conn = open_short_busy_conn(&db_path_enq, 25);
            let res = acquire_ticket_with_meta(
                &ws_enq,
                &mut conn,
                &["gpu0".to_string()],
                true,
                false,
                5,
                Some(60),
                false,
                5,
                "enqueue-under-busy",
                "cmd",
                &TicketMeta::default(),
            );
            let _ = tx_enq.send(res);
        });

        let early_enq = rx_enq.recv_timeout(Duration::from_millis(400));
        assert!(
            matches!(early_enq, Err(std::sync::mpsc::RecvTimeoutError::Timeout)),
            "enqueue must retry SQLITE_BUSY instead of failing early: {early_enq:?}"
        );
        write_tx.commit().unwrap();

        let grant = rx_enq
            .recv_timeout(Duration::from_secs(5))
            .expect("enqueue should succeed once writer commits")
            .expect("acquire_ticket_with_meta must succeed after enqueue SQLITE_BUSY")
            .expect("must grant ticket");
        enq_handle.join().unwrap();
        let seq = grant.ticket_seq;

        // 2. Hold BEGIN IMMEDIATE while release_ticket runs with 25ms busy_timeout.
        let write_tx2 = locker
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();
        let db_path_rel = ws.db_path.clone();
        let (tx_rel, rx_rel) = std::sync::mpsc::channel();
        let rel_handle = thread::spawn(move || {
            let mut conn = open_short_busy_conn(&db_path_rel, 25);
            let _ = tx_rel.send(release_ticket(&mut conn, seq));
        });

        let early_rel = rx_rel.recv_timeout(Duration::from_millis(400));
        assert!(
            matches!(early_rel, Err(std::sync::mpsc::RecvTimeoutError::Timeout)),
            "release_ticket must retry SQLITE_BUSY instead of failing early: {early_rel:?}"
        );
        write_tx2.commit().unwrap();

        rx_rel
            .recv_timeout(Duration::from_secs(5))
            .expect("release_ticket should finish after writer commits")
            .expect("release_ticket must succeed after transient SQLITE_BUSY");
        rel_handle.join().unwrap();

        let state: String = locker
            .query_row("SELECT state FROM resource_tickets WHERE seq = ?1", params![seq], |r| r.get(0))
            .unwrap();
        let allocs: i64 = locker
            .query_row("SELECT COUNT(*) FROM resource_allocations WHERE ticket_seq = ?1", params![seq], |r| r.get(0))
            .unwrap();
        assert_eq!(state, "released");
        assert_eq!(allocs, 0);
    }

    #[test]
    fn test_reap_dead_tickets_fast_path_and_busy_retry() {
        let (_tmp, ws) = make_item85_test_workspace();
        let mut locker = crate::db::open_workspace_db(&ws).unwrap();
        let mut child = SleepChildGuard::spawn();
        locker
            .execute(
                "INSERT INTO resource_tickets (
                    seq, resources_json, exclusive, is_gate, state, pid, pid_start_ticks,
                    owner, command, created_at, granted_at
                 ) VALUES (1, '[\"gpu0\"]', 1, 0, 'held', ?1, ?2, 'live-holder', 'sleep', ?3, ?3)",
                params![child.pid, child.ticks, now_iso()],
            )
            .unwrap();
        locker
            .execute(
                "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (1, 'gpu0', 0)",
                [],
            )
            .unwrap();

        // While all tickets are alive, reap_dead_tickets takes ZERO write lock even when
        // another connection holds BEGIN IMMEDIATE.
        let write_tx = locker
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();
        let mut ro_conn = open_short_busy_conn(&ws.db_path, 25);
        assert_eq!(reap_dead_tickets(&mut ro_conn).unwrap(), 0);

        // Kill holder while BEGIN IMMEDIATE is still held -> reap_dead_tickets retries SQLITE_BUSY
        // and reaps the dead ticket as soon as the writer commits.
        child.kill_and_wait();
        let db_path_reap = ws.db_path.clone();
        let (tx_reap, rx_reap) = std::sync::mpsc::channel();
        let reap_handle = thread::spawn(move || {
            let mut rconn = open_short_busy_conn(&db_path_reap, 25);
            let _ = tx_reap.send(reap_dead_tickets(&mut rconn));
        });

        let early = rx_reap.recv_timeout(Duration::from_millis(350));
        assert!(matches!(early, Err(std::sync::mpsc::RecvTimeoutError::Timeout)));
        write_tx.commit().unwrap();

        let reaped = rx_reap
            .recv_timeout(Duration::from_secs(5))
            .unwrap()
            .expect("reap_dead_tickets must succeed after transient SQLITE_BUSY");
        reap_handle.join().unwrap();
        assert_eq!(reaped, 1);
    }

    #[test]
    fn test_pressure_check_wait_polling_survives_sqlite_busy() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        std::fs::create_dir_all(repo.join("peerswarm.state/work")).unwrap();
        std::fs::write(
            repo.join("peerswarm.toml"),
            r#"
[project]
name = "psi-busy-unit"
master = "agy"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"

[resources]
order = ["local-psi"]

[resources.definitions.local-psi]
capacity = 1
pressure_check = true
max_cpu_psi_avg10 = 100.0
max_mem_psi_avg10 = 100.0
"#,
        )
        .unwrap();
        let ws = Workspace::load_from_root(repo).unwrap();
        let mut locker = crate::db::open_workspace_db(&ws).unwrap();

        let mut holder = SleepChildGuard::spawn();
        locker
            .execute(
                "INSERT INTO resource_tickets (
                    seq, resources_json, exclusive, is_gate, state, pid, pid_start_ticks,
                    owner, command, created_at, granted_at
                 ) VALUES (1, '[\"local-psi\"]', 1, 0, 'held', ?1, ?2, 'psi-holder', 'sleep', ?3, ?3)",
                params![holder.pid, holder.ticks, now_iso()],
            )
            .unwrap();
        locker
            .execute(
                "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (1, 'local-psi', 0)",
                [],
            )
            .unwrap();

        let ws_waiter = Workspace::load_from_root(ws.repo_root.clone()).unwrap();
        let db_path = ws.db_path.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        let h = thread::spawn(move || {
            let mut conn = open_short_busy_conn(&db_path, 25);
            let res = acquire_ticket_with_meta(
                &ws_waiter,
                &mut conn,
                &["local-psi".to_string()],
                true,
                false,
                10,
                Some(60),
                false,
                5,
                "psi-waiter",
                "cmd",
                &TicketMeta::default(),
            );
            let _ = tx.send(res);
        });

        let wait_enq_dl = Instant::now() + Duration::from_secs(5);
        loop {
            let found: Option<i64> = locker
                .query_row(
                    "SELECT seq FROM resource_tickets WHERE owner = 'psi-waiter' AND state = 'queued'",
                    [],
                    |r| r.get(0),
                )
                .optional()
                .unwrap();
            if found.is_some() {
                break;
            }
            assert!(Instant::now() < wait_enq_dl);
            thread::sleep(Duration::from_millis(20));
        }

        // Hold BEGIN IMMEDIATE and kill holder so can_ticket_grant_now's reap_dead_tickets_once
        // hits SQLITE_BUSY past 25ms and must retry without failing or losing ticket #2.
        let write_tx = locker
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();
        holder.kill_and_wait();

        let early = rx.recv_timeout(Duration::from_millis(400));
        assert!(matches!(early, Err(std::sync::mpsc::RecvTimeoutError::Timeout)));
        write_tx.commit().unwrap();

        let grant = rx
            .recv_timeout(Duration::from_secs(5))
            .unwrap()
            .expect("pressure-checked waiter must survive SQLITE_BUSY")
            .expect("pressure-checked waiter must receive GrantInfo");
        h.join().unwrap();
        assert_eq!(grant.ticket_seq, 2);
        release_ticket(&mut locker, grant.ticket_seq).unwrap();
    }

    #[test]
    fn test_acquire_ticket_hard_deadline_expires_cleanly_under_persistent_sqlite_busy() {
        let (_tmp, ws) = make_item85_test_workspace();
        let mut locker = crate::db::open_workspace_db(&ws).unwrap();

        // Subtest A: Enqueue hard deadline expiration under persistent BEGIN IMMEDIATE using a
        // production default 15s busy_timeout connection -> must clamp busy_timeout to remaining
        // `--wait`, exit with EXIT_WAIT_TIMEOUT (75), and restore 15s busy_timeout.
        {
            let _write_tx = locker
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .unwrap();
            let mut conn = crate::db::open_db(&ws.db_path).unwrap();
            assert_eq!(
                crate::db::current_busy_timeout(&conn).unwrap(),
                crate::db::DEFAULT_SQLITE_BUSY_TIMEOUT
            );
            let started = Instant::now();
            let code = acquire_ticket_with_meta(
                &ws,
                &mut conn,
                &["gpu0".to_string()],
                true,
                false,
                1,
                Some(60),
                false,
                5,
                "deadline-enq",
                "cmd",
                &TicketMeta::default(),
            )
            .expect("enqueue BUSY timeout must return Ok(Err(EXIT_WAIT_TIMEOUT))")
            .expect_err("persistent lock past --wait must exit with EXIT_WAIT_TIMEOUT");
            let elapsed = started.elapsed();
            assert_eq!(code, EXIT_WAIT_TIMEOUT);
            assert_eq!(code, 75);
            assert_eq!(
                crate::db::current_busy_timeout(&conn).unwrap(),
                crate::db::DEFAULT_SQLITE_BUSY_TIMEOUT,
                "busy_timeout must be restored to 15s after enqueue timeout"
            );
            assert!(
                elapsed >= Duration::from_millis(850) && elapsed < Duration::from_secs(3),
                "enqueue deadline should expire promptly near 1s (not 15s), took {:?}",
                elapsed
            );
        }

        // Subtest B: Wait-loop hard deadline expiration under persistent BEGIN IMMEDIATE with a
        // production default 15s busy_timeout connection -> must clamp BOTH poll BEGIN IMMEDIATE
        // AND TIMEOUT_CLEANUP_MAX_WAIT (500ms), exit with EXIT_WAIT_TIMEOUT (75), and restore 15s.
        {
            let mut holder = SleepChildGuard::spawn();
            locker
                .execute(
                    "INSERT INTO resource_tickets (
                        seq, resources_json, exclusive, is_gate, state, pid, pid_start_ticks,
                        owner, command, created_at, granted_at
                     ) VALUES (1, '[\"gpu0\"]', 1, 0, 'held', ?1, ?2, 'dl-holder', 'sleep', ?3, ?3)",
                    params![holder.pid, holder.ticks, now_iso()],
                )
                .unwrap();
            locker
                .execute(
                    "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (1, 'gpu0', 0)",
                    [],
                )
                .unwrap();

            let ws_waiter = Workspace::load_from_root(ws.repo_root.clone()).unwrap();
            let db_path = ws.db_path.clone();
            let (tx, rx) = std::sync::mpsc::channel();
            let started = Instant::now();
            let h = thread::spawn(move || {
                let mut conn = crate::db::open_db(&db_path).unwrap();
                let res = acquire_ticket_with_meta(
                    &ws_waiter,
                    &mut conn,
                    &["gpu0".to_string()],
                    true,
                    false,
                    1,
                    Some(60),
                    false,
                    5,
                    "deadline-wait",
                    "cmd",
                    &TicketMeta::default(),
                );
                let restored_timeout = crate::db::current_busy_timeout(&conn).unwrap();
                let _ = tx.send((res, restored_timeout, Instant::now()));
            });

            let wait_enq_dl = Instant::now() + Duration::from_secs(5);
            loop {
                let found: Option<i64> = locker
                    .query_row(
                        "SELECT seq FROM resource_tickets WHERE owner = 'deadline-wait' AND state = 'queued'",
                        [],
                        |r| r.get(0),
                    )
                    .optional()
                    .unwrap();
                if found.is_some() {
                    break;
                }
                assert!(Instant::now() < wait_enq_dl);
                thread::sleep(Duration::from_millis(10));
            }

            // Hold BEGIN IMMEDIATE and kill holder until the waiter's 1s deadline expires.
            let write_tx = locker
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .unwrap();
            holder.kill_and_wait();

            let (res, restored_timeout, finished_at) = rx
                .recv_timeout(Duration::from_secs(5))
                .expect("waiter must expire cleanly and never stall 15s or infinite-loop");
            h.join().unwrap();
            let code = res
                .expect("wait-loop BUSY timeout must return Ok(Err(EXIT_WAIT_TIMEOUT))")
                .expect_err("persistent lock past --wait must exit with EXIT_WAIT_TIMEOUT");
            assert_eq!(code, EXIT_WAIT_TIMEOUT);
            assert_eq!(code, 75);
            assert_eq!(
                restored_timeout,
                crate::db::DEFAULT_SQLITE_BUSY_TIMEOUT,
                "busy_timeout must be restored to 15s after wait-loop timeout"
            );
            let elapsed = finished_at.saturating_duration_since(started);
            assert!(
                elapsed >= Duration::from_millis(850) && elapsed < Duration::from_secs(3),
                "wait-loop deadline + 500ms cleanup should finish well under 3s (not 15s), took {:?}",
                elapsed
            );

            // Subtest C: Direct check that release_ticket_with_budget genuinely respects
            // TIMEOUT_CLEANUP_MAX_WAIT (500ms) on a default 15s busy_timeout connection.
            let mut rel_conn = crate::db::open_db(&ws.db_path).unwrap();
            let rel_started = Instant::now();
            let rel_err = release_ticket_with_budget(
                &mut rel_conn,
                2,
                TIMEOUT_CLEANUP_MAX_RETRIES,
                TIMEOUT_CLEANUP_MAX_WAIT,
            )
            .expect_err("cleanup release under persistent write lock must time out");
            assert!(crate::db::is_sqlite_busy_or_locked(&rel_err));
            assert!(
                rel_started.elapsed() < Duration::from_millis(1500),
                "TIMEOUT_CLEANUP_MAX_WAIT (500ms) must not block for 15s; took {:?}",
                rel_started.elapsed()
            );
            assert_eq!(
                crate::db::current_busy_timeout(&rel_conn).unwrap(),
                crate::db::DEFAULT_SQLITE_BUSY_TIMEOUT,
                "release_ticket_with_budget must restore 15s busy_timeout on exit"
            );
            write_tx.commit().unwrap();
        }
    }

    #[test]
    fn test_live_competing_waiter_never_grants_ahead_of_busy_backed_off_fifo_ticket() {
        let (_tmp, ws) = make_item85_test_workspace();
        let conn = crate::db::open_workspace_db(&ws).unwrap();
        let mut holder_child = SleepChildGuard::spawn();

        // Ticket #1 holds gpu0 via a live non-ancestor process.
        conn.execute(
            "INSERT INTO resource_tickets (
                seq, resources_json, exclusive, is_gate, state, pid, pid_start_ticks,
                owner, command, created_at, granted_at
             ) VALUES (1, '[\"gpu0\"]', 1, 0, 'held', ?1, ?2, 'holder-1', 'sleep', ?3, ?3)",
            params![holder_child.pid, holder_child.ticks, now_iso()],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (1, 'gpu0', 0)",
            [],
        )
        .unwrap();
        drop(conn);

        let mut locker = crate::db::open_db(&ws.db_path).unwrap();

        // Spawn live Waiter #2 first and wait until it is queued at seq #2.
        let ws2 = Workspace::load_from_root(ws.repo_root.clone()).unwrap();
        let db2 = ws.db_path.clone();
        let (tx2, rx2) = std::sync::mpsc::channel();
        let h2 = thread::spawn(move || {
            let mut wconn = open_short_busy_conn(&db2, 25);
            let res = acquire_ticket_with_meta(
                &ws2,
                &mut wconn,
                &["gpu0".to_string()],
                true,
                false,
                10,
                Some(60),
                false,
                5,
                "live-fifo-2",
                "cmd-2",
                &TicketMeta::default(),
            );
            let _ = tx2.send(res);
        });

        let enq_dl = Instant::now() + Duration::from_secs(5);
        loop {
            let seq2: Option<i64> = locker
                .query_row(
                    "SELECT seq FROM resource_tickets WHERE owner = 'live-fifo-2' AND state = 'queued'",
                    [],
                    |r| r.get(0),
                )
                .optional()
                .unwrap();
            if let Some(s) = seq2 {
                assert_eq!(s, 2);
                break;
            }
            assert!(Instant::now() < enq_dl, "waiter #2 never enqueued");
            thread::sleep(Duration::from_millis(10));
        }

        // Spawn live competing Waiter #3 actively polling behind #2 (no backfill eligible).
        let ws3 = Workspace::load_from_root(ws.repo_root.clone()).unwrap();
        let db3 = ws.db_path.clone();
        let (tx3, rx3) = std::sync::mpsc::channel();
        let h3 = thread::spawn(move || {
            let mut wconn = open_short_busy_conn(&db3, 25);
            let res = acquire_ticket_with_meta(
                &ws3,
                &mut wconn,
                &["gpu0".to_string()],
                true,
                false,
                10,
                None,
                true,
                5,
                "live-fifo-3",
                "cmd-3",
                &TicketMeta::default(),
            );
            let _ = tx3.send(res);
        });

        let enq_dl3 = Instant::now() + Duration::from_secs(5);
        loop {
            let seq3: Option<i64> = locker
                .query_row(
                    "SELECT seq FROM resource_tickets WHERE owner = 'live-fifo-3' AND state = 'queued'",
                    [],
                    |r| r.get(0),
                )
                .optional()
                .unwrap();
            if let Some(s) = seq3 {
                assert_eq!(s, 3);
                break;
            }
            assert!(Instant::now() < enq_dl3, "waiter #3 never enqueued");
            thread::sleep(Duration::from_millis(10));
        }

        // Hold BEGIN IMMEDIATE longer than 25ms and kill holder #1 so BOTH #2 and #3 actively
        // detect the dead holder, enter BEGIN IMMEDIATE, and hit SQLITE_BUSY backoff.
        let write_tx = locker
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();
        holder_child.kill_and_wait();

        assert!(
            matches!(rx2.recv_timeout(Duration::from_millis(500)), Err(std::sync::mpsc::RecvTimeoutError::Timeout)),
            "waiter #2 must survive BUSY backoff"
        );
        assert!(
            matches!(rx3.try_recv(), Err(std::sync::mpsc::TryRecvError::Empty)),
            "waiter #3 must not finish while DB is locked"
        );
        write_tx.commit().unwrap();

        // Waiter #2 MUST win first once the lock clears, and live competing Waiter #3 MUST NOT
        // be granted ahead of #2 while #2 holds the lease!
        let grant2 = rx2
            .recv_timeout(Duration::from_secs(5))
            .expect("waiter #2 must acquire lease first once lock clears")
            .expect("waiter #2 must succeed")
            .expect("waiter #2 must get GrantInfo");
        h2.join().unwrap();
        assert_eq!(grant2.ticket_seq, 2);

        // Confirm live Waiter #3 is STILL queued while #2 holds gpu0.
        assert!(
            matches!(rx3.recv_timeout(Duration::from_millis(400)), Err(std::sync::mpsc::RecvTimeoutError::Timeout)),
            "live competing waiter #3 must never grant ahead of #2"
        );
        let state3: String = locker
            .query_row("SELECT state FROM resource_tickets WHERE seq = 3", [], |r| r.get(0))
            .unwrap();
        assert_eq!(state3, "queued");

        // Now release #2 and confirm Waiter #3 wins second!
        release_ticket(&mut locker, grant2.ticket_seq).unwrap();
        let grant3 = rx3
            .recv_timeout(Duration::from_secs(5))
            .expect("waiter #3 must acquire lease once #2 releases")
            .expect("waiter #3 must succeed")
            .expect("waiter #3 must get GrantInfo");
        h3.join().unwrap();
        assert_eq!(grant3.ticket_seq, 3);
        release_ticket(&mut locker, grant3.ticket_seq).unwrap();
    }

    #[test]
    fn test_idle_wait_polling_does_not_bump_data_version_or_take_write_locks() {
        let (_tmp, ws) = make_item85_test_workspace();
        let observer = crate::db::open_workspace_db(&ws).unwrap();
        let mut holder = SleepChildGuard::spawn();

        // Ticket #1 holds gpu0 via a live non-ancestor process.
        observer
            .execute(
                "INSERT INTO resource_tickets (
                    seq, resources_json, exclusive, is_gate, state, pid, pid_start_ticks,
                    owner, command, created_at, granted_at
                 ) VALUES (1, '[\"gpu0\"]', 1, 0, 'held', ?1, ?2, 'idle-holder', 'sleep', ?3, ?3)",
                params![holder.pid, holder.ticks, now_iso()],
            )
            .unwrap();
        observer
            .execute(
                "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (1, 'gpu0', 0)",
                [],
            )
            .unwrap();

        // Spawn live waiter #2 that polls every 250ms while #1 holds gpu0.
        let ws_wait = Workspace::load_from_root(ws.repo_root.clone()).unwrap();
        let db_wait = ws.db_path.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        let h = thread::spawn(move || {
            let mut wconn = crate::db::open_db(&db_wait).unwrap();
            let res = acquire_ticket_with_meta(
                &ws_wait,
                &mut wconn,
                &["gpu0".to_string()],
                true,
                false,
                10,
                Some(60),
                false,
                5,
                "idle-poll-waiter",
                "cmd",
                &TicketMeta::default(),
            );
            let _ = tx.send(res);
        });

        // Wait until ticket #2 is enqueued in SQLite.
        let enq_dl = Instant::now() + Duration::from_secs(5);
        loop {
            let found: Option<i64> = observer
                .query_row(
                    "SELECT seq FROM resource_tickets WHERE owner = 'idle-poll-waiter' AND state = 'queued'",
                    [],
                    |r| r.get(0),
                )
                .optional()
                .unwrap();
            if found.is_some() {
                break;
            }
            assert!(Instant::now() < enq_dl, "idle waiter never enqueued");
            thread::sleep(Duration::from_millis(10));
        }

        // Snapshot PRAGMA data_version after enqueue and let the waiter run across >=3 idle
        // 250ms poll ticks -> data_version must remain completely unchanged!
        let dv_before: i64 = observer
            .query_row("PRAGMA data_version", [], |r| r.get(0))
            .unwrap();
        thread::sleep(Duration::from_millis(900));
        let dv_after_idle: i64 = observer
            .query_row("PRAGMA data_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(
            dv_after_idle, dv_before,
            "PRAGMA data_version must not change across multiple idle poll ticks"
        );

        // Also prove zero write locks are taken on idle poll checks while another connection
        // holds an active BEGIN IMMEDIATE write lock (busy_timeout = 0ms!).
        let mut locker = crate::db::open_db(&ws.db_path).unwrap();
        let write_tx = locker
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();
        let mut zero_busy_conn = open_short_busy_conn(&ws.db_path, 0);
        for _ in 0..5 {
            assert!(!can_ticket_grant_now(
                &ws,
                &mut zero_busy_conn,
                2,
                &["gpu0".to_string()],
                true,
                false,
                Some(60),
                false,
                5,
                &HashSet::new(),
            )
            .expect("idle can_ticket_grant_now must not take a write lock"));
            assert!(try_grant_ticket(
                &ws,
                &mut zero_busy_conn,
                2,
                &["gpu0".to_string()],
                true,
                false,
                Some(60),
                false,
                5,
                &HashSet::new(),
                None,
                None,
            )
            .expect("idle try_grant_ticket must not take a write lock")
            .is_none());
        }
        drop(write_tx);
        let dv_after_locked: i64 = observer
            .query_row("PRAGMA data_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(dv_after_locked, dv_before);

        // Clean up by releasing holder #1 so waiter #2 completes cleanly.
        holder.kill_and_wait();
        let grant = rx
            .recv_timeout(Duration::from_secs(5))
            .expect("waiter should acquire after holder dies")
            .expect("acquire must succeed")
            .expect("must get GrantInfo");
        h.join().unwrap();
        assert_eq!(grant.ticket_seq, 2);
        release_ticket(&mut locker, grant.ticket_seq).unwrap();
    }

    #[test]
    fn test_grant_never_commits_after_wait_deadline_expires() {
        let (_tmp, ws) = make_item85_test_workspace();
        let locker = crate::db::open_workspace_db(&ws).unwrap();
        let (pid, ticks) = current_pid_and_ticks();
        locker
            .execute(
                "INSERT INTO resource_tickets (
                    seq, resources_json, exclusive, is_gate, state, pid, pid_start_ticks,
                    owner, command, created_at
                 ) VALUES (1, '[\"gpu0\"]', 1, 0, 'queued', ?1, ?2, 'late-grant', 'cmd', ?3)",
                params![pid, ticks, now_iso()],
            )
            .unwrap();

        // Slot is physically free, but grant_deadline is already in the past -> try_grant_ticket
        // MUST NOT commit a grant!
        let expired = Instant::now() - Duration::from_millis(1);
        let mut conn = crate::db::open_db(&ws.db_path).unwrap();
        let grant = try_grant_ticket(
            &ws,
            &mut conn,
            1,
            &["gpu0".to_string()],
            true,
            false,
            Some(60),
            false,
            5,
            &HashSet::new(),
            None,
            Some(expired),
        )
        .unwrap();
        assert!(grant.is_none(), "grant must never commit once deadline has expired");
        let state: String = locker
            .query_row("SELECT state FROM resource_tickets WHERE seq = 1", [], |r| r.get(0))
            .unwrap();
        let allocs: i64 = locker
            .query_row("SELECT COUNT(*) FROM resource_allocations", [], |r| r.get(0))
            .unwrap();
        assert_eq!(state, "queued");
        assert_eq!(allocs, 0);
    }

    #[test]
    fn test_single_shot_wait_zero_survives_brief_busy_stall() {
        let (_tmp, ws) = make_item85_test_workspace();
        let mut locker = crate::db::open_workspace_db(&ws).unwrap();

        let write_tx = locker
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();
        let ws_worker = Workspace::load_from_root(ws.repo_root.clone()).unwrap();
        let db_path = ws.db_path.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        let h = thread::spawn(move || {
            let mut conn = crate::db::open_db(&db_path).unwrap();
            let res = acquire_ticket_with_meta(
                &ws_worker,
                &mut conn,
                &["gpu0".to_string()],
                true,
                false,
                0,
                Some(60),
                false,
                5,
                "single-shot-waiter",
                "cmd",
                &TicketMeta::default(),
            );
            let restored = crate::db::current_busy_timeout(&conn).unwrap();
            let _ = tx.send((res, restored));
        });

        // Hold the write lock for 250ms (past the old 100ms cap, well within the 2s cap).
        let early = rx.recv_timeout(Duration::from_millis(250));
        assert!(
            matches!(early, Err(std::sync::mpsc::RecvTimeoutError::Timeout)),
            "--wait 0 must tolerate a brief 250ms DB stall instead of failing at 100ms: {early:?}"
        );
        write_tx.commit().unwrap();

        let (res, restored) = rx
            .recv_timeout(Duration::from_secs(5))
            .expect("--wait 0 acquire should finish promptly after writer commits");
        h.join().unwrap();
        let grant = res
            .expect("--wait 0 acquire must not error after brief DB stall")
            .expect("--wait 0 acquire must receive GrantInfo after brief DB stall");
        assert_eq!(restored, crate::db::DEFAULT_SQLITE_BUSY_TIMEOUT);
        release_ticket(&mut locker, grant.ticket_seq).unwrap();
    }

    // These fixtures codify the current single-fence contract, not the proposed
    // PR2 reason ledger. They do not query processes or run resource commands.
    fn swarm576_pr2_fixture() -> (tempfile::TempDir, Connection) {
        let tmp = tempfile::tempdir().unwrap();
        let conn = crate::db::open_db(&tmp.path().join("contract.db")).unwrap();
        for (seq, owner_job, resource) in [(1, 101, "gpu0"), (2, 202, "gpu1")] {
            conn.execute(
                "INSERT INTO resource_tickets (seq, resources_json, exclusive, state, pid,
                    pid_start_ticks, owner, command, job_id, fenced_job_id, release_by_epoch,
                    created_at, granted_at)
                 VALUES (?1, ?2, 1, 'held', 1, 1, 'fixture', 'fixture', ?3, ?3, 123.0,
                    '2026-12-10T14:00:00Z', '2026-12-10T14:00:00Z')",
                params![seq, serde_json::to_string(&[resource]).unwrap(), owner_job],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO resource_allocations (ticket_seq, resource, slot_index)
                 VALUES (?1, ?2, 0)",
                params![seq, resource],
            )
            .unwrap();
        }
        (tmp, conn)
    }

    fn swarm576_pr2_ticket_state(
        conn: &Connection,
        seq: i64,
    ) -> (String, Option<i64>, Option<f64>, i64) {
        conn.query_row(
            "SELECT state, fenced_job_id, release_by_epoch,
                (SELECT COUNT(*) FROM resource_allocations WHERE ticket_seq = ?1)
             FROM resource_tickets WHERE seq = ?1",
            [seq],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .unwrap()
    }

    #[test]
    fn swarm576_pr2_contract_existing_fence_survives_release_and_wrong_owner() {
        let (_tmp, mut conn) = swarm576_pr2_fixture();
        let unrelated = swarm576_pr2_ticket_state(&conn, 2);

        // A normal release of a fenced ticket only clears its promised deadline.
        release_ticket_once(&mut conn, 1).unwrap();
        let retained = ("held".to_string(), Some(101), None, 1);
        assert_eq!(swarm576_pr2_ticket_state(&conn, 1), retained);
        assert!(conn.is_autocommit());

        // A different owner is not allowed to clear this existing fence.
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate).unwrap();
        assert!(unfence_and_release_ticket_raw(&tx, 1, 202).is_err());
        assert_eq!(swarm576_pr2_ticket_state(&tx, 1), retained);
        assert_eq!(swarm576_pr2_ticket_state(&tx, 2), unrelated);
        tx.rollback().unwrap();
        assert!(conn.is_autocommit());
        assert_eq!(swarm576_pr2_ticket_state(&conn, 1), retained);
        assert_eq!(swarm576_pr2_ticket_state(&conn, 2), unrelated);
    }

    #[test]
    fn swarm576_pr2_contract_unfence_is_part_of_callers_transaction() {
        let (_tmp, mut conn) = swarm576_pr2_fixture();
        let before = swarm576_pr2_ticket_state(&conn, 1);
        let unrelated = swarm576_pr2_ticket_state(&conn, 2);
        let released = ("released".to_string(), None, None, 0);
        {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate).unwrap();
            // The fixture represents the existing caller's already-authorized
            // remote lifecycle completion; no lifecycle probe is performed.
            unfence_and_release_ticket_raw(&tx, 1, 101).unwrap();
            assert_eq!(swarm576_pr2_ticket_state(&tx, 1), released);
            assert_eq!(swarm576_pr2_ticket_state(&tx, 2), unrelated);
            // Simulate an abandoned transaction before the caller can finish
            // its other writes. Both ticket state and slot must roll back.
        }
        assert!(conn.is_autocommit());
        assert_eq!(swarm576_pr2_ticket_state(&conn, 1), before);
        assert_eq!(swarm576_pr2_ticket_state(&conn, 2), unrelated);

        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate).unwrap();
        unfence_and_release_ticket_raw(&tx, 1, 101).unwrap();
        tx.commit().unwrap();
        assert!(conn.is_autocommit());
        assert_eq!(swarm576_pr2_ticket_state(&conn, 1), released);
        assert_eq!(swarm576_pr2_ticket_state(&conn, 2), unrelated);
    }

    #[test]
    fn swarm576_pr2_contract_busy_scope_keeps_fence_and_restores_timeout() {
        let (tmp, mut locker) = swarm576_pr2_fixture();
        let mut contender = crate::db::open_db(&tmp.path().join("contract.db")).unwrap();
        let before = swarm576_pr2_ticket_state(&contender, 1);
        let prior = Duration::from_millis(37);
        contender.busy_timeout(prior).unwrap();
        let tx = locker.transaction_with_behavior(TransactionBehavior::Immediate).unwrap();
        {
            let mut guard = crate::db::BusyTimeoutGuard::clamp(&mut contender, Duration::ZERO);
            assert_eq!(crate::db::current_busy_timeout(guard.conn()).unwrap(), Duration::ZERO);
            // One deterministic admission attempt under a competing DB writer;
            // no sleeping, retry loop, liveness check or external operation.
            let err = release_ticket_once(guard.conn(), 1).unwrap_err();
            assert!(crate::db::is_sqlite_busy_or_locked(&err));
            assert!(guard.conn().is_autocommit());
        }
        assert_eq!(crate::db::current_busy_timeout(&contender).unwrap(), prior);
        tx.rollback().unwrap();
        assert_eq!(swarm576_pr2_ticket_state(&contender, 1), before);
        assert!(contender.is_autocommit());
    }

    fn make_swarm626_workspace() -> (tempfile::TempDir, Workspace) {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        std::fs::create_dir_all(repo.join("peerswarm.state/work")).unwrap();
        std::fs::write(
            repo.join("peerswarm.toml"),
            r#"
[project]
name = "swarm626-unit"
master = "agy"

[telemetry]
host_aliases = { local = "raptor" }

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"

[resources]
order = ["sparks", "gpu0", "gpu1", "kakapo", "build", "export-mem"]

[resources.definitions.sparks]
capacity = 1

[resources.definitions.gpu0]
capacity = 1

[resources.definitions.gpu1]
capacity = 1

[resources.definitions.kakapo]
capacity = 3
ssh_host = "kakapo"

[resources.definitions.build]
capacity = 5

[resources.definitions.export-mem]
capacity = 1
"#,
        )
        .unwrap();
        let ws = Workspace::load_from_root(repo).unwrap();
        (tmp, ws)
    }

    fn make_ticket(
        seq: i64,
        resources: &[&str],
        exclusive: bool,
        state: &str,
        owner: &str,
        max_run_secs: Option<i64>,
        stop_grace_secs: i64,
        release_by_epoch: Option<f64>,
    ) -> ResourceTicket {
        ResourceTicket {
            seq,
            resources: resources.iter().map(|s| (*s).to_string()).collect(),
            exclusive,
            is_gate: false,
            state: state.to_string(),
            pid: 1,
            pid_start_ticks: 1,
            owner: owner.to_string(),
            command: "test-cmd".to_string(),
            max_run_secs,
            stop_grace_secs,
            release_by_epoch,
            backfilled_ahead_of: None,
            enclosing_gate_seq: None,
            fenced_job_id: None,
            job_id: None,
            task: None,
            branch: None,
            sha: None,
            created_at: "2026-12-11T12:00:00Z".to_string(),
            granted_at: (state == "held").then(|| "2026-12-11T12:00:00Z".to_string()),
            released_at: None,
        }
    }

    fn alloc_slots(
        allocs: &mut HashMap<i64, HashMap<String, Vec<i64>>>,
        seq: i64,
        res: &str,
        slots: Vec<i64>,
    ) {
        allocs
            .entry(seq)
            .or_default()
            .insert(res.to_string(), slots);
    }

    #[test]
    fn swarm626_multiresource_backfill_kakapo_and_gpu0_and_starvation_bounds() {
        let (_tmp, ws) = make_swarm626_workspace();
        let now = 1_800_000_000.0;

        // (a) Incident 1: sparks held (rel_in=3600s), H (#2, #3) queued on sparks+kakapo,
        //     T (#4) requests kakapo --exclusive --max-run 1800 -> backfills immediately!
        let h_sparks = make_ticket(1, &["sparks"], false, "held", "claude", Some(3600), 80, Some(now + 3600.0));
        let q_dist1 = make_ticket(2, &["sparks", "kakapo"], false, "queued", "wip-distribute", Some(600), 80, None);
        let q_dist2 = make_ticket(3, &["sparks", "kakapo"], false, "queued", "wip-distribute", Some(600), 80, None);
        let q_kakapo_excl = make_ticket(4, &["kakapo"], true, "queued", "codex", Some(1800), 80, None);
        let mut allocs = HashMap::new();
        alloc_slots(&mut allocs, 1, "sparks", vec![0]);

        let (slots, bf, rel) = evaluate_grant_eligibility_at(
            &ws,
            4,
            &["kakapo".into()],
            true,
            false,
            Some(1800),
            false,
            80,
            &HashSet::new(),
            &[h_sparks.clone()],
            &[q_dist1.clone(), q_dist2.clone(), q_kakapo_excl],
            &allocs,
            now,
        )
        .expect("(a) kakapo --exclusive --max-run 1800 must backfill ahead of sparks+kakapo");
        assert_eq!(slots.get("kakapo"), Some(&vec![0, 1, 2]));
        assert_eq!(bf, Some(2));
        assert_eq!(rel, Some(now + 1885.0));

        // (b) Incident 2: sparks held (rel_in=3600s), H (#2) queued on sparks+gpu0,
        //     T (#3) requests gpu0 --max-run 1800 -> backfills immediately on idle gpu0!
        let q_sparks_gpu0 = make_ticket(2, &["sparks", "gpu0"], false, "queued", "agy", Some(2400), 80, None);
        let q_gpu0 = make_ticket(3, &["gpu0"], false, "queued", "claude", Some(1800), 80, None);
        let (slots_g, bf_g, _) = evaluate_grant_eligibility_at(
            &ws,
            3,
            &["gpu0".into()],
            false,
            false,
            Some(1800),
            false,
            80,
            &HashSet::new(),
            &[h_sparks.clone()],
            &[q_sparks_gpu0.clone(), q_gpu0.clone()],
            &allocs,
            now,
        )
        .expect("(b) gpu0 --max-run 1800 must backfill ahead of sparks+gpu0");
        assert_eq!(slots_g.get("gpu0"), Some(&vec![0]));
        assert_eq!(bf_g, Some(2));

        // (c) Starvation-freedom negative: sparks held only rel_in=600s, H queued sparks+gpu0,
        //     T (gpu0 --max-run 1800) exceeds rel_in -> MUST NOT jump ahead of H!
        let h_short_sparks = make_ticket(1, &["sparks"], false, "held", "claude", Some(600), 80, Some(now + 600.0));
        assert!(
            evaluate_grant_eligibility_at(
                &ws,
                3,
                &["gpu0".into()],
                false,
                false,
                Some(1800),
                false,
                80,
                &HashSet::new(),
                &[h_short_sparks],
                &[q_sparks_gpu0.clone(), q_gpu0.clone()],
                &allocs,
                now,
            )
            .is_none(),
            "(c) max_run exceeding bottleneck rel_in must NOT backfill"
        );

        // Exact boundary check: stop_grace=80 + 5 = 85; max_run=1800 -> rel_by=now+1885.
        let h_exact = make_ticket(1, &["sparks"], false, "held", "claude", Some(1800), 80, Some(now + 1885.0));
        assert!(
            evaluate_grant_eligibility_at(
                &ws, 3, &["gpu0".into()], false, false, Some(1800), false, 80,
                &HashSet::new(), &[h_exact], &[q_sparks_gpu0.clone(), q_gpu0.clone()], &allocs, now,
            )
            .is_some(),
            "exact boundary my_rel == earliest_start must fit"
        );
        let h_one_short = make_ticket(1, &["sparks"], false, "held", "claude", Some(1800), 80, Some(now + 1884.0));
        assert!(
            evaluate_grant_eligibility_at(
                &ws, 3, &["gpu0".into()], false, false, Some(1800), false, 80,
                &HashSet::new(), &[h_one_short], &[q_sparks_gpu0.clone(), q_gpu0.clone()], &allocs, now,
            )
            .is_none(),
            "1s past earliest_start must NOT backfill"
        );

        // (d) --no-backfill negative: T with no_backfill=true MUST NOT backfill!
        assert!(
            evaluate_grant_eligibility_at(
                &ws,
                3,
                &["gpu0".into()],
                false,
                false,
                Some(60),
                true,
                80,
                &HashSet::new(),
                &[h_sparks.clone()],
                &[q_sparks_gpu0.clone(), q_gpu0.clone()],
                &allocs,
                now,
            )
            .is_none(),
            "(d) --no-backfill must never backfill into a contended slot"
        );
        // Gates also must not backfill.
        assert!(
            evaluate_grant_eligibility_at(
                &ws,
                3,
                &["gpu0".into()],
                false,
                true,
                Some(60),
                false,
                80,
                &HashSet::new(),
                &[h_sparks],
                &[q_sparks_gpu0, q_gpu0],
                &allocs,
                now,
            )
            .is_none(),
            "gate must never backfill into a contended slot"
        );
    }

    #[test]
    fn swarm626_counting_pool_surplus_grants_without_max_run_and_protects_reserved_slots() {
        let (_tmp, ws) = make_swarm626_workspace();
        let now = 1_800_000_000.0;

        // (e) Incident 3: build (cap=5) + export-mem (cap=1):
        //     #1 holds build+export-mem (rel_in=7h); #2, #3 queued on build+export-mem.
        //     build has 4 free slots; #2+#3 need 2 slots -> 2 surplus slots available!
        let h1 = make_ticket(
            1,
            &["build", "export-mem"],
            false,
            "held",
            "claude",
            Some(25200),
            80,
            Some(now + 25200.0),
        );
        let q2 = make_ticket(2, &["build", "export-mem"], false, "queued", "agy", Some(21600), 80, None);
        let q3 = make_ticket(3, &["build", "export-mem"], false, "queued", "agy", Some(21600), 80, None);
        let q4 = make_ticket(4, &["build"], false, "queued", "agy", None, 80, None);

        let mut held = vec![h1];
        let mut allocs = HashMap::new();
        alloc_slots(&mut allocs, 1, "build", vec![0]);
        alloc_slots(&mut allocs, 1, "export-mem", vec![0]);

        // Unbounded T (#4) granted on surplus slot 1 (leaves 3 free >= 2 reserved)!
        let (slots4, bf4, rel4) = evaluate_grant_eligibility_at(
            &ws, 4, &["build".into()], false, false, None, false, 80,
            &HashSet::new(), &held, &[q2.clone(), q3.clone(), q4], &allocs, now,
        )
        .expect("surplus build slot must grant immediately even without --max-run");
        assert_eq!(slots4.get("build"), Some(&vec![1]));
        assert_eq!(bf4, None, "surplus grant does not borrow from earlier waiters");
        assert_eq!(rel4, None);

        // Commit #4 as held, then unbounded #5 also fits on surplus slot 2 (leaves 2 free == 2 reserved)!
        held.push(make_ticket(4, &["build"], false, "held", "agy", None, 80, None));
        alloc_slots(&mut allocs, 4, "build", vec![1]);
        let q5 = make_ticket(5, &["build"], false, "queued", "agy", None, 80, None);
        let (slots5, bf5, _) = evaluate_grant_eligibility_at(
            &ws, 5, &["build".into()], false, false, None, false, 80,
            &HashSet::new(), &held, &[q2.clone(), q3.clone(), q5], &allocs, now,
        )
        .expect("second surplus build slot must still grant without --max-run");
        assert_eq!(slots5.get("build"), Some(&vec![2]));
        assert_eq!(bf5, None);

        // Commit #5 as held -> now 3/5 held (2 free == 2 reserved for #2+#3).
        // Unbounded #6 MUST BE BLOCKED so #2 and #3's slots stay reserved!
        held.push(make_ticket(5, &["build"], false, "held", "agy", None, 80, None));
        alloc_slots(&mut allocs, 5, "build", vec![2]);
        let q6 = make_ticket(6, &["build"], false, "queued", "agy", None, 80, None);
        assert!(
            evaluate_grant_eligibility_at(
                &ws, 6, &["build".into()], false, false, None, false, 80,
                &HashSet::new(), &held, &[q2.clone(), q3.clone(), q6], &allocs, now,
            )
            .is_none(),
            "unbounded build request MUST block once only reserved slots remain"
        );

        // Yet a bounded #7 (--max-run 1800) CAN still backfill into slot 3 because export-mem
        // won't free for 7h!
        let q7 = make_ticket(7, &["build"], false, "queued", "codex", Some(1800), 80, None);
        let (slots7, bf7, _) = evaluate_grant_eligibility_at(
            &ws, 7, &["build".into()], false, false, Some(1800), false, 80,
            &HashSet::new(), &held, &[q2.clone(), q3.clone(), q7], &allocs, now,
        )
        .expect("bounded build request must backfill into reserved slot while export-mem is held 7h");
        assert_eq!(slots7.get("build"), Some(&vec![3]));
        assert_eq!(bf7, Some(2));

        // Exclusive earlier waiter on a counting pool leaves ZERO surplus slots.
        let q_excl = make_ticket(2, &["sparks", "kakapo"], true, "queued", "codex", Some(600), 80, None);
        let q_shared = make_ticket(3, &["kakapo"], false, "queued", "agy", None, 80, None);
        let mut allocs_k = HashMap::new();
        let h_sparks = make_ticket(1, &["sparks"], false, "held", "claude", Some(3600), 80, Some(now + 3600.0));
        alloc_slots(&mut allocs_k, 1, "sparks", vec![0]);
        assert!(
            evaluate_grant_eligibility_at(
                &ws, 3, &["kakapo".into()], false, false, None, false, 80,
                &HashSet::new(), &[h_sparks], &[q_excl, q_shared], &allocs_k, now,
            )
            .is_none(),
            "exclusive earlier waiter reserves all counting-pool slots (no unbounded surplus)"
        );
    }

    #[test]
    fn swarm626_multi_bottleneck_max_enclosed_child_and_backfillable_waiter_soundness() {
        let (_tmp, ws) = make_swarm626_workspace();
        let now = 1_800_000_000.0;

        // 1. Multi-bottleneck MAX across resources:
        //    sparks held bounded (3600s), gpu1 held UNBOUNDED (None) or short (60s),
        //    H (#3) wants sparks+gpu0+gpu1 -> H cannot start before sparks (3600s)!
        //    Also include an enclosed zero-slot child (#4) on sparks with release_by=None ->
        //    MUST NOT poison W(#3)!
        let h_sparks = make_ticket(1, &["sparks"], false, "held", "claude", Some(3600), 80, Some(now + 3600.0));
        let h_gpu1_unbounded = make_ticket(2, &["gpu1"], false, "held", "codex", None, 80, None);
        let mut h_child = make_ticket(4, &["sparks"], false, "held", "child", None, 80, None);
        h_child.enclosing_gate_seq = Some(1);
        let q_multi = make_ticket(3, &["sparks", "gpu0", "gpu1"], false, "queued", "agy", Some(1200), 80, None);
        let q_gpu0 = make_ticket(5, &["gpu0"], false, "queued", "claude", Some(1800), 80, None);

        let mut allocs = HashMap::new();
        alloc_slots(&mut allocs, 1, "sparks", vec![0]);
        alloc_slots(&mut allocs, 2, "gpu1", vec![0]);
        // Note: h_child (#4) intentionally has ZERO rows in `allocs` (enclosed child!).

        let w = compute_blocking_deadlines(
            &ws,
            &[h_sparks.clone(), h_gpu1_unbounded.clone(), h_child.clone()],
            &[q_multi.clone(), q_gpu0.clone()],
            &allocs,
            5,
            now,
        );
        assert_eq!(w.get(&3), Some(&Some(now + 3600.0)));
        assert!(
            evaluate_grant_eligibility_at(
                &ws, 5, &["gpu0".into()], false, false, Some(1800), false, 80,
                &HashSet::new(),
                &[h_sparks, h_gpu1_unbounded.clone(), h_child],
                &[q_multi.clone(), q_gpu0.clone()],
                &allocs,
                now,
            )
            .is_some(),
            "bounded sparks bottleneck (3600s) dominates unbounded gpu1 + enclosed child on sparks"
        );

        // 1b. Starvation-freedom once bounded sparks exits leaving ONLY unbounded gpu1:
        //     W(#3) MUST drop to None so no new backfill can jump ahead of #3!
        let mut allocs_only_unbounded = HashMap::new();
        alloc_slots(&mut allocs_only_unbounded, 2, "gpu1", vec![0]);
        let w_unbounded_only = compute_blocking_deadlines(
            &ws,
            &[h_gpu1_unbounded.clone()],
            &[q_multi.clone(), q_gpu0.clone()],
            &allocs_only_unbounded,
            5,
            now,
        );
        assert_eq!(w_unbounded_only.get(&3), Some(&None));
        assert!(
            evaluate_grant_eligibility_at(
                &ws, 5, &["gpu0".into()], false, false, Some(1800), false, 80,
                &HashSet::new(),
                &[h_gpu1_unbounded],
                &[q_multi, q_gpu0],
                &allocs_only_unbounded,
                now,
            )
            .is_none(),
            "once bounded sparks exits, unbounded-only gpu1 yields W=None (no starvation)"
        );

        // 1c. Counting pool with mixed bounded + unbounded holders (kakapo cap=3):
        //     slots 0,1 held bounded (3600s), slot 2 held unbounded (None).
        //     - Non-exclusive H (needs 1 kakapo + gpu0): unbounded slot 2 could free at any moment,
        //       so W(H) MUST be None (refuse backfill on gpu0).
        //     - Exclusive H (needs all 3 kakapo + gpu0): MUST wait for bounded slots 0,1 regardless
        //       of slot 2, so W(H) = now + 3600 (safe backfill on gpu0).
        let hk0 = make_ticket(10, &["kakapo"], false, "held", "claude", Some(3600), 80, Some(now + 3600.0));
        let hk1 = make_ticket(11, &["kakapo"], false, "held", "codex", Some(3600), 80, Some(now + 3600.0));
        let hk2_unb = make_ticket(12, &["kakapo"], false, "held", "agy", None, 80, None);
        let mut allocs_k = HashMap::new();
        alloc_slots(&mut allocs_k, 10, "kakapo", vec![0]);
        alloc_slots(&mut allocs_k, 11, "kakapo", vec![1]);
        alloc_slots(&mut allocs_k, 12, "kakapo", vec![2]);
        let qk_shared = make_ticket(13, &["kakapo", "gpu0"], false, "queued", "agy", Some(1200), 80, None);
        let qk_excl = make_ticket(13, &["kakapo", "gpu0"], true, "queued", "agy", Some(1200), 80, None);
        let qk_bf = make_ticket(14, &["gpu0"], false, "queued", "claude", Some(1800), 80, None);
        assert_eq!(
            compute_blocking_deadlines(
                &ws,
                &[hk0.clone(), hk1.clone(), hk2_unb.clone()],
                &[qk_shared, qk_bf.clone()],
                &allocs_k,
                14,
                now,
            )
            .get(&13),
            Some(&None),
            "non-exclusive waiter behind mixed bounded+unbounded counting pool must NOT allow backfill"
        );
        assert_eq!(
            compute_blocking_deadlines(
                &ws,
                &[hk0, hk1, hk2_unb],
                &[qk_excl, qk_bf],
                &allocs_k,
                14,
                now,
            )
            .get(&13),
            Some(&Some(now + 3600.0)),
            "exclusive waiter spanning bounded+unbounded slots is bounded by the bounded holders"
        );

        // 2. Backfillable queued waiter protection:
        //    #1 holds gpu1 (3600s); sparks & gpu0 are FREE.
        //    #2 queued on sparks+gpu1 (W=#2 = now+3600).
        //    #3 queued on sparks+gpu0 with max_run=600 (CAN backfill ahead of #2 RIGHT NOW!).
        //    #4 (gpu0, max_run=1800) MUST NOT steal gpu0 from #3!
        let h_gpu1 = make_ticket(1, &["gpu1"], false, "held", "claude", Some(3600), 80, Some(now + 3600.0));
        let mut allocs2 = HashMap::new();
        alloc_slots(&mut allocs2, 1, "gpu1", vec![0]);
        let q2 = make_ticket(2, &["sparks", "gpu1"], false, "queued", "agy", Some(1200), 80, None);
        let q3_short = make_ticket(3, &["sparks", "gpu0"], false, "queued", "codex", Some(600), 80, None);
        let q4 = make_ticket(4, &["gpu0"], false, "queued", "claude", Some(1800), 80, None);
        assert!(
            evaluate_grant_eligibility_at(
                &ws, 4, &["gpu0".into()], false, false, Some(1800), false, 80,
                &HashSet::new(), &[h_gpu1.clone()], &[q2.clone(), q3_short, q4.clone()], &allocs2, now,
            )
            .is_none(),
            "must NOT steal gpu0 from queued #3 that can itself backfill right now"
        );

        // Whereas if #3 has max_run=7200 (CANNOT backfill ahead of #2), #4 CAN safely backfill!
        let q3_long = make_ticket(3, &["sparks", "gpu0"], false, "queued", "codex", Some(7200), 80, None);
        assert!(
            evaluate_grant_eligibility_at(
                &ws, 4, &["gpu0".into()], false, false, Some(1800), false, 80,
                &HashSet::new(), &[h_gpu1], &[q2, q3_long, q4], &allocs2, now,
            )
            .is_some(),
            "when #3 cannot backfill ahead of #2 (7200s > 3600s), #4 may safely backfill on gpu0"
        );

        // 3. Counting-pool non-blocking prev protection:
        //    #1 holds export-mem (3600s); build (cap=5) and gpu0 are FREE.
        //    #2 queued on build+export-mem (W=#2 = now+3600).
        //    #3 queued on build+gpu0 (does NOT wait on #2 because build has 5 free slots!).
        //    #4 (gpu0, max_run=1800) MUST NOT falsely think #3 is blocked by #2!
        let h_em = make_ticket(1, &["export-mem"], false, "held", "claude", Some(3600), 80, Some(now + 3600.0));
        let mut allocs3 = HashMap::new();
        alloc_slots(&mut allocs3, 1, "export-mem", vec![0]);
        let q_em = make_ticket(2, &["build", "export-mem"], false, "queued", "agy", Some(1200), 80, None);
        let q_bg = make_ticket(3, &["build", "gpu0"], false, "queued", "codex", None, 80, None);
        let q_g = make_ticket(4, &["gpu0"], false, "queued", "claude", Some(1800), 80, None);
        assert!(
            evaluate_grant_eligibility_at(
                &ws, 4, &["gpu0".into()], false, false, Some(1800), false, 80,
                &HashSet::new(), &[h_em], &[q_em, q_bg, q_g], &allocs3, now,
            )
            .is_none(),
            "must NOT steal gpu0 from #3 when build has surplus slots so #3 is runnable now"
        );
    }

    #[test]
    fn swarm626_hol_blocked_observability_in_resource_status() {
        let (_tmp, ws) = make_swarm626_workspace();
        let mut conn = crate::db::open_workspace_db(&ws).unwrap();
        let live_child = SleepChildGuard::spawn();
        let rel_ep = now_epoch() + 3600.0;

        // #1 holds sparks (bounded 3600s) + #2 holds build+export-mem (unbounded).
        conn.execute(
            "INSERT INTO resource_tickets (
                seq, resources_json, exclusive, is_gate, state, pid, pid_start_ticks,
                owner, command, max_run_secs, stop_grace_secs, release_by_epoch, created_at, granted_at
             ) VALUES (1, '[\"sparks\"]', 0, 0, 'held', ?1, ?2, 'claude', 'run', 3600, 80, ?3, ?4, ?4)",
            params![live_child.pid, live_child.ticks, rel_ep, now_iso()],
        ).unwrap();
        conn.execute(
            "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (1, 'sparks', 0)",
            [],
        ).unwrap();

        conn.execute(
            "INSERT INTO resource_tickets (
                seq, resources_json, exclusive, is_gate, state, pid, pid_start_ticks,
                owner, command, created_at, granted_at
             ) VALUES (2, '[\"build\",\"export-mem\"]', 0, 0, 'held', ?1, ?2, 'claude', 'export', ?3, ?3)",
            params![live_child.pid, live_child.ticks, now_iso()],
        ).unwrap();
        conn.execute(
            "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (2, 'build', 0)",
            [],
        ).unwrap();
        conn.execute(
            "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (2, 'export-mem', 0)",
            [],
        ).unwrap();

        // Queued multi-resource heads + followers:
        // #3: sparks+kakapo (HOL-blocks idle kakapo 0/3)
        // #4: kakapo exclusive (queued behind #3)
        // #5: sparks+gpu0 (HOL-blocks idle gpu0 0/1)
        // #6: build+export-mem (HOL-blocks build 1/5)
        // #7: gpu1 single-resource queued (NOT multi-resource -> must NOT flag HOL-blocked)
        for (seq, res_json, excl, owner) in [
            (3, r#"["sparks","kakapo"]"#, 0, "wip-distribute"),
            (4, r#"["kakapo"]"#, 1, "codex"),
            (5, r#"["sparks","gpu0"]"#, 0, "agy"),
            (6, r#"["build","export-mem"]"#, 0, "agy"),
            (7, r#"["gpu1"]"#, 0, "claude"),
        ] {
            conn.execute(
                "INSERT INTO resource_tickets (
                    seq, resources_json, exclusive, is_gate, state, pid, pid_start_ticks,
                    owner, command, created_at
                 ) VALUES (?1, ?2, ?3, 0, 'queued', ?4, ?5, ?6, 'cmd', ?7)",
                params![seq, res_json, excl, live_child.pid, live_child.ticks, owner, now_iso()],
            ).unwrap();
        }

        let rep = resource_status(&ws, &mut conn).unwrap();
        let by_name: HashMap<&str, &ResourceStatusEntry> =
            rep.resources.iter().map(|r| (r.name.as_str(), r)).collect();

        // kakapo (0/3): HOL-blocked by #3 waiting on sparks, 1 queued behind, finite earliest_start
        let kakapo_hol = by_name["kakapo"].hol_blocked.as_ref().expect("kakapo must report HOL-blocked");
        assert_eq!(kakapo_hol.head_seq, 3);
        assert_eq!(kakapo_hol.waiting_on, vec!["sparks".to_string()]);
        assert_eq!(kakapo_hol.blocked_behind, 1);
        assert!(kakapo_hol.earliest_start_epoch.is_some());

        // gpu0 (0/1): HOL-blocked by #5 waiting on sparks, 0 queued behind
        let gpu0_hol = by_name["gpu0"].hol_blocked.as_ref().expect("gpu0 must report HOL-blocked");
        assert_eq!(gpu0_hol.head_seq, 5);
        assert_eq!(gpu0_hol.waiting_on, vec!["sparks".to_string()]);
        assert_eq!(gpu0_hol.blocked_behind, 0);
        assert!(gpu0_hol.earliest_start_epoch.is_some());

        // build (1/5): HOL-blocked by #6 waiting on export-mem (unbounded -> earliest_start None)
        let build_hol = by_name["build"].hol_blocked.as_ref().expect("build must report HOL-blocked");
        assert_eq!(build_hol.head_seq, 6);
        assert_eq!(build_hol.waiting_on, vec!["export-mem".to_string()]);
        assert_eq!(build_hol.earliest_start_epoch, None);

        // Full or single-resource queues must NOT report HOL-blocked!
        assert!(by_name["sparks"].hol_blocked.is_none());
        assert!(by_name["export-mem"].hol_blocked.is_none());
        assert!(by_name["gpu1"].hol_blocked.is_none());
    }
}
