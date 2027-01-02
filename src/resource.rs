use crate::config::{parse_pool_count_token, ParsedResourceRequest, ResourcePoolDef, Workspace};
use crate::db::log_event;
use crate::models::{now_epoch, now_iso, ResourceTicket};
use crate::proc_util::{
    ancestor_pids, current_pid_and_ticks, extract_docker_container_id, is_process_alive,
    live_procs_in_pgid, pgid_has_live_processes, set_nice, signal_process_group,
};
use anyhow::{bail, Context, Result};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::os::fd::AsRawFd;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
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
/// Maximum wait after sending SIGKILL to `-pgid` to confirm direct child and process group are gone.
const SIGKILL_CONFIRM_TIMEOUT: Duration = Duration::from_secs(15);
/// Interval between repeated SIGKILL pulses while confirming a reluctant process group exited.
const SIGKILL_REPULSE_INTERVAL: Duration = Duration::from_millis(250);
/// Maximum post-stop wait to stop/confirm job containers and locked GPUs after overrun.
const POST_STOP_VERIFY_MAX_WAIT: Duration = Duration::from_secs(20);
/// Tighter post-signal verify budget for `resource hold` after caller signals release within grace,
/// keeping well inside `peerswarm_resource.py`'s 15s `_stop_proc` timeout so fencing commits cleanly.
const HOLD_SIGNAL_VERIFY_MAX_WAIT: Duration = Duration::from_secs(10);
/// Cap for `docker stop -t` grace inside teardown confirmation.
const DOCKER_STOP_GRACE_MAX_SECS: u64 = 10;
/// Cap on stdout/stderr bytes captured from bounded teardown verification commands.
const TEARDOWN_CMD_MAX_BYTES: usize = 256 * 1024;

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
            if let Some((pool_name, _)) = parse_pool_count_token(r) {
                return ws.allocatable_pool(pool_name).is_some_and(|pool| {
                    pool.members.iter().any(|m| {
                        ws.config
                            .resources
                            .definitions
                            .get(m.as_str())
                            .and_then(|d| d.pressure_check)
                            .unwrap_or(false)
                    })
                });
            }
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
        if parse_pool_count_token(res).is_some() {
            bail!(
                "refused counted pool lock '{}' for remote --host {}: counted pool requests ('<pool>:<N>') are coordinator-local only; pin the remote host lock explicitly",
                res,
                target_host
            );
        }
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

/// Head-of-line (HOL) blocking / slot-reservation summary for an idle or partially-free resource
/// whose FIFO head is a multi-resource ticket waiting on one or more other busy/contended
/// resources (#626, #876).
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct HolBlockerInfo {
    pub head_seq: i64,
    pub head_owner: String,
    pub waiting_on: Vec<String>,
    pub blocked_behind: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub earliest_start_epoch: Option<i64>,
    /// Slots of this resource reserved for queued multi-resource waiters (bounded by co-resource
    /// concurrency, e.g. N waiters sharing `export-mem` reserve 1 `build` slot) (#876).
    #[serde(default)]
    pub reserved_slots: usize,
    /// Remaining free slots immediately usable by non-exclusive single-resource requests without
    /// delaying any queued waiter (`0` means pure requests behind the head are HOL-blocked) (#876).
    #[serde(default)]
    pub bypass_free_slots: usize,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct ResourceDrain {
    pub resource: String,
    pub reason: String,
    pub drained_by: String,
    pub drained_at: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct PoolModeOutcome {
    pub pools_active: bool,
    #[serde(default)]
    pub refreshed: bool,
    pub drains_applied: Vec<ResourceDrain>,
    pub reaped: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct DrainResult {
    pub resource: String,
    /// `"draining"` while existing allocations remain held, `"drained"` once 0 remain.
    pub state: String,
    pub held_slots: usize,
    pub reason: String,
    pub drained_by: String,
    pub drained_at: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct PoolStatusSummary {
    pub name: String,
    pub members: Vec<String>,
    pub eligible_members: Vec<String>,
    pub free_members: Vec<String>,
    pub drained_members: Vec<String>,
    pub dead_fenced_members: Vec<String>,
    pub queued: Vec<QueueSummary>,
    pub feasible_queued_demand: usize,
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
    /// Drain state: `Some("draining")` while allocations remain held, `Some("drained")` once 0 remain.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drain_state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drain_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drained_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drained_at: Option<String>,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fence_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub granted_resources: Option<Vec<String>>,
    pub holder: LeaseHolderAttribution,
}

#[derive(Debug, Clone, Serialize)]
pub struct QueueSummary {
    pub no_backfill: bool,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub infeasible_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pool_prefer: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub pool_allow: BTreeMap<String, Vec<String>>,
    pub holder: LeaseHolderAttribution,
}

#[derive(Debug, Clone, Serialize)]
pub struct ResourceStatusReport {
    pub reaped: usize,
    #[serde(default)]
    pub pools_active: bool,
    pub resources: Vec<ResourceStatusEntry>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pools: Vec<PoolStatusSummary>,
}

#[derive(Debug, Clone, Serialize)]
pub struct GrantInfo {
    pub ticket_seq: i64,
    pub host: Option<String>,
    pub resources: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub granted_locks: Vec<String>,
    /// Exact lock tokens exported into `PEERSWARM_LOCKS_HELD` / `${compat_env_prefix}_LOCKS_HELD`
    /// (concrete `granted_locks`, except legacy bare `sparks` emits literal `"sparks"`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub locks_held: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub pool_grants: BTreeMap<String, Vec<String>>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub legacy_bare_aliases: Vec<String>,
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
    pub prefer: Option<&'a str>,
    pub pool_allow: Vec<String>,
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
    pub wait_fenced: bool,
    pub allow_drained: bool,
    pub command: Vec<String>,
}

#[derive(Debug)]
pub struct HoldOptions<'a> {
    pub locks: Vec<String>,
    pub pool: Option<&'a str>,
    pub prefer: Option<&'a str>,
    pub pool_allow: Vec<String>,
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
    pub wait_fenced: bool,
    pub allow_drained: bool,
}

pub const DROP_TEARDOWN_VERIFY_DEFAULT_WAIT: Duration = Duration::from_secs(30);
const TEARDOWN_IN_PROGRESS_FENCE: &str = "teardown in progress";
const SUPERVISOR_DIED_DURING_TEARDOWN_FENCE: &str = "supervisor died during teardown";

pub(crate) fn is_ticket_fenced(fenced_job_id: Option<i64>, fence_reason: Option<&str>) -> bool {
    fenced_job_id.is_some() || fence_reason.is_some_and(|r| !r.trim().is_empty())
}

pub(crate) fn is_provisional_teardown_fence(
    fenced_job_id: Option<i64>,
    fence_reason: Option<&str>,
) -> bool {
    fenced_job_id.is_none() && fence_reason.map(str::trim) == Some(TEARDOWN_IN_PROGRESS_FENCE)
}

pub(crate) fn resource_requires_fail_closed_teardown(res: &str) -> bool {
    if let Some((pool_name, _)) = parse_pool_count_token(res) {
        return matches!(pool_name, "sparks" | "gpu");
    }
    matches!(res, "sparks" | "export-mem") || res.starts_with("gpu") || res.ends_with("-gpu")
}

fn pool_requires_fail_closed_teardown(
    ws: &Workspace,
    pool_name: &str,
    pool: &ResourcePoolDef,
) -> bool {
    let any_member_fail_closed = pool.members.iter().any(|m| {
        ws.config
            .resources
            .definitions
            .get(m)
            .and_then(|d| d.fail_closed_teardown)
            == Some(true)
            || resource_requires_fail_closed_teardown(m)
    });
    let all_members_explicitly_false = !pool.members.is_empty()
        && pool.members.iter().all(|m| {
            ws.config
                .resources
                .definitions
                .get(m)
                .and_then(|d| d.fail_closed_teardown)
                == Some(false)
        });
    if all_members_explicitly_false {
        return false;
    }
    any_member_fail_closed || matches!(pool_name, "sparks" | "gpu")
}

/// Config-driven fail-closed teardown policy (`claude C`):
/// - Explicit `ResourceDef.fail_closed_teardown = Some(b)` always wins.
/// - When unset (`None`, including unchanged Step 3a `peerswarm.toml` and `export-mem`), falls
///   back to the legacy name rule (`sparks`/`export-mem`/`gpu*`/`*-gpu`) OR membership in a
///   fail-closed allocatable pool.
pub(crate) fn workspace_resource_requires_fail_closed_teardown(
    ws: &Workspace,
    res: &str,
) -> bool {
    if let Some((pool_name, _)) = parse_pool_count_token(res) {
        return ws
            .allocatable_pool(pool_name)
            .map(|p| pool_requires_fail_closed_teardown(ws, pool_name, p))
            .unwrap_or_else(|| matches!(pool_name, "sparks" | "gpu"));
    }
    if let Some(def) = ws.config.resources.definitions.get(res) {
        if let Some(explicit) = def.fail_closed_teardown {
            return explicit;
        }
    }
    if resource_requires_fail_closed_teardown(res) {
        return true;
    }
    if let Some((pool_name, pool, _)) = ws.pool_owning_resource(res) {
        return pool_requires_fail_closed_teardown(ws, pool_name, pool);
    }
    false
}

/// Result of loading `schema_meta['pools_fail_closed_json']` (`claude #4650 B2`, `#4651 M4`):
/// any SQLite read error or corrupt JSON fails closed (`FailClosedAll`) so callers never
/// silently downgrade unknown fail-closed state to `false`.
#[derive(Debug, Clone)]
pub(crate) enum DbFailClosedPolicy {
    Explicit(HashSet<String>),
    FailClosedAll,
}

impl DbFailClosedPolicy {
    pub(crate) fn matches(&self, res: &str) -> bool {
        match self {
            Self::Explicit(set) => {
                if set.contains(res) {
                    return true;
                }
                if let Some((pool_name, _)) = parse_pool_count_token(res) {
                    return set.contains(pool_name);
                }
                false
            }
            Self::FailClosedAll => true,
        }
    }

    #[cfg(test)]
    pub(crate) fn as_explicit(&self) -> Option<&HashSet<String>> {
        match self {
            Self::Explicit(set) => Some(set),
            Self::FailClosedAll => None,
        }
    }
}

/// Strictly load the DB-persisted fail-closed resource set (`schema_meta['pools_fail_closed_json']`),
/// returning `Err` on SQLite read error or malformed JSON (`claude #4651 M4`).
pub(crate) fn try_load_db_fail_closed_resources(conn: &Connection) -> Result<HashSet<String>> {
    let raw: Option<String> = conn
        .query_row(
            "SELECT value FROM schema_meta WHERE key = 'pools_fail_closed_json'",
            [],
            |r| r.get(0),
        )
        .optional()
        .context("failed reading schema_meta['pools_fail_closed_json']")?;
    let Some(raw) = raw else {
        return Ok(HashSet::new());
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(HashSet::new());
    }
    let list: Vec<String> = serde_json::from_str(trimmed)
        .context("corrupt JSON in schema_meta['pools_fail_closed_json']")?;
    Ok(list
        .into_iter()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect())
}

/// Load `schema_meta['pools_fail_closed_json']` with fail-closed degradation: any SQLite error or
/// corrupt JSON returns [`DbFailClosedPolicy::FailClosedAll`] (`claude #4650 B2`, `#4651 M4`).
pub(crate) fn load_db_fail_closed_policy(conn: &Connection) -> DbFailClosedPolicy {
    match try_load_db_fail_closed_resources(conn) {
        Ok(set) => DbFailClosedPolicy::Explicit(set),
        Err(_) => DbFailClosedPolicy::FailClosedAll,
    }
}

/// Union of config-driven fail-closed teardown policy and SQLite's `pools_fail_closed_json`
/// (`claude #4650 B2`, `#4651 M4`).
pub(crate) fn resource_requires_fail_closed_teardown_with_policy(
    ws: &Workspace,
    db_fail_closed: &DbFailClosedPolicy,
    res: &str,
) -> bool {
    if workspace_resource_requires_fail_closed_teardown(ws, res) {
        return true;
    }
    db_fail_closed.matches(res)
}

/// Dead-fenced classification (`claude #5/#E`):
/// A held ticket is dead-fenced iff:
/// - `fence_reason` is non-empty and != `"teardown in progress"`, OR
/// - the ticket is fenced (e.g. `fenced_job_id` or provisional teardown fence) AND its supervisor
///   process is dead.
/// Healthy remote jobs (`fenced_job_id IS NOT NULL`, `fence_reason IS NULL`, live supervisor) AND
/// active teardowns (`fence_reason == "teardown in progress"`, live supervisor) are ordinary BUSY
/// holders, NEVER dead-fenced.
pub(crate) fn is_held_ticket_dead_fenced(t: &ResourceTicket) -> bool {
    if t.state != "held" {
        return false;
    }
    let hard_fence_reason = t.fence_reason.as_deref().is_some_and(|r| {
        let trimmed = r.trim();
        !trimmed.is_empty() && trimmed != TEARDOWN_IN_PROGRESS_FENCE
    });
    if hard_fence_reason {
        return true;
    }
    if is_ticket_fenced(t.fenced_job_id, t.fence_reason.as_deref()) {
        return !is_process_alive(t.pid, t.pid_start_ticks);
    }
    false
}

/// Count dead-fenced allocated slots per resource (`claude #4650 B1`):
/// - For counting locks (e.g. `build` cap=5 with 1 dead-fenced slot), callers compare remaining
///   non-fenced capacity `cap.saturating_sub(fenced_slots)` against `needed_slots` so 1 fenced
///   slot does not make the remaining free slots infeasible.
/// - For allocatable pool members (`E(P)`), any `fenced_slots > 0` renders that member ineligible.
pub(crate) fn dead_fenced_resources(
    held: &[ResourceTicket],
    allocs: &HashMap<i64, HashMap<String, Vec<i64>>>,
) -> HashMap<String, usize> {
    let mut out: HashMap<String, usize> = HashMap::new();
    for h in held {
        if !is_held_ticket_dead_fenced(h) {
            continue;
        }
        if let Some(res_map) = allocs.get(&h.seq) {
            for (res, slots) in res_map {
                if !slots.is_empty() {
                    *out.entry(res.clone()).or_insert(0) += slots.len();
                }
            }
        }
    }
    out
}

pub fn load_drains(conn: &Connection) -> Result<BTreeMap<String, ResourceDrain>> {
    let mut stmt = conn.prepare(
        "SELECT resource, reason, drained_by, drained_at FROM resource_drains ORDER BY resource ASC",
    )?;
    let mut out = BTreeMap::new();
    for row in stmt.query_map([], |r| {
        Ok(ResourceDrain {
            resource: r.get(0)?,
            reason: r.get(1)?,
            drained_by: r.get(2)?,
            drained_at: r.get(3)?,
        })
    })? {
        let d = row?;
        out.insert(d.resource.clone(), d);
    }
    Ok(out)
}

fn load_drains_in_tx(tx: &rusqlite::Transaction<'_>) -> Result<BTreeMap<String, ResourceDrain>> {
    load_drains(tx)
}

pub fn db_pools_active(conn: &Connection) -> Result<bool> {
    let val: Option<String> = conn
        .query_row(
            "SELECT value FROM schema_meta WHERE key = 'pools_active'",
            [],
            |r| r.get(0),
        )
        .optional()?;
    Ok(val.as_deref().map(str::trim) == Some("1"))
}

fn db_pools_active_in_tx(tx: &rusqlite::Transaction<'_>) -> Result<bool> {
    db_pools_active(tx)
}

pub fn parse_drain_spec(raw: &str) -> Result<(String, String)> {
    let Some((res_raw, reason_raw)) = raw.split_once(':') else {
        bail!(
            "invalid --drain spec {:?}: expected '<resource>:<reason>'",
            raw
        );
    };
    let resource = res_raw.trim().to_string();
    let reason = reason_raw.trim().to_string();
    if resource.is_empty() {
        bail!("invalid --drain spec {:?}: resource name cannot be empty", raw);
    }
    if reason.is_empty() {
        bail!(
            "invalid --drain spec {:?}: drain reason cannot be empty",
            raw
        );
    }
    Ok((resource, reason))
}

fn validate_drainable_resource(ws: &Workspace, resource: &str) -> Result<String> {
    let clean = resource.trim().to_string();
    if clean.is_empty() || clean.contains(':') {
        bail!("invalid resource name {:?} for drain/undrain", resource);
    }
    if ws.allocatable_pool(&clean).is_some() {
        bail!(
            "cannot drain pool '{}' as a whole; drain concrete member(s) individually",
            clean
        );
    }
    if !ws.config.resources.definitions.is_empty()
        && !ws.config.resources.definitions.contains_key(&clean)
        && !ws.config.resources.order.contains(&clean)
    {
        bail!(
            "unknown resource '{}' (check [resources.definitions] in peerswarm.toml)",
            clean
        );
    }
    Ok(clean)
}

fn collect_pool_domain_members_for_meta(ws: &Workspace) -> Vec<String> {
    let mut domain = BTreeSet::new();
    for (pool_name, pool) in ws.allocatable_pools() {
        domain.insert(pool_name.clone());
        for m in &pool.members {
            domain.insert(m.clone());
        }
        for comps in pool.member_companions.values() {
            for c in comps {
                domain.insert(c.clone());
            }
        }
        for lm in &pool.legacy_bare_members {
            domain.insert(lm.clone());
        }
    }
    domain.into_iter().collect()
}

fn collect_fail_closed_resources_for_meta(ws: &Workspace) -> Vec<String> {
    let mut candidates = BTreeSet::new();
    for k in ws.config.resources.definitions.keys() {
        candidates.insert(k.clone());
    }
    for k in &ws.config.resources.order {
        candidates.insert(k.clone());
    }
    for (_, pool) in ws.allocatable_pools() {
        for m in &pool.members {
            candidates.insert(m.clone());
        }
        for comps in pool.member_companions.values() {
            for c in comps {
                candidates.insert(c.clone());
            }
        }
    }
    let mut out: Vec<String> = candidates
        .into_iter()
        .filter(|r| workspace_resource_requires_fail_closed_teardown(ws, r))
        .collect();
    out.sort();
    out.dedup();
    out
}

fn load_meta_string_set_in_tx(tx: &rusqlite::Transaction<'_>, key: &str) -> Result<BTreeSet<String>> {
    let raw: Option<String> = tx
        .query_row(
            "SELECT value FROM schema_meta WHERE key = ?1",
            params![key],
            |r| r.get(0),
        )
        .optional()?;
    let mut out = BTreeSet::new();
    if let Some(raw) = raw {
        if let Ok(list) = serde_json::from_str::<Vec<String>>(&raw) {
            for item in list {
                let tr = item.trim();
                if !tr.is_empty() {
                    out.insert(tr.to_string());
                }
            }
        }
    }
    Ok(out)
}

fn collect_pool_topology_for_meta(ws: &Workspace) -> BTreeMap<String, Vec<String>> {
    let mut topo = BTreeMap::new();
    for (pool_name, pool) in ws.allocatable_pools() {
        let mut set = BTreeSet::new();
        for m in &pool.members {
            set.insert(m.clone());
        }
        for comps in pool.member_companions.values() {
            for c in comps {
                set.insert(c.clone());
            }
        }
        for lm in &pool.legacy_bare_members {
            set.insert(lm.clone());
        }
        topo.insert(pool_name.clone(), set.into_iter().collect());
    }
    topo
}

fn load_pool_topology_in_tx(
    tx: &rusqlite::Transaction<'_>,
) -> Result<Option<BTreeMap<String, Vec<String>>>> {
    let raw: Option<String> = tx
        .query_row(
            "SELECT value FROM schema_meta WHERE key = 'pools_topology_json'",
            [],
            |r| r.get(0),
        )
        .optional()?;
    let Some(raw) = raw.filter(|s| !s.trim().is_empty()) else {
        return Ok(None);
    };
    let parsed: BTreeMap<String, Vec<String>> =
        serde_json::from_str(&raw).context("corrupt JSON in schema_meta['pools_topology_json']")?;
    Ok(Some(parsed))
}

fn load_allocated_resources_in_tx(tx: &rusqlite::Transaction<'_>) -> Result<HashSet<String>> {
    let mut stmt = tx.prepare("SELECT DISTINCT resource FROM resource_allocations")?;
    let mut out = HashSet::new();
    for row in stmt.query_map([], |r| r.get::<_, String>(0))? {
        out.insert(row?);
    }
    Ok(out)
}

fn ticket_touches_domain(tokens: &[String], domain: &BTreeSet<String>) -> bool {
    tokens.iter().any(|tok| {
        if domain.contains(tok) {
            return true;
        }
        if let Some((pool_name, _)) = parse_pool_count_token(tok) {
            return domain.contains(pool_name);
        }
        false
    })
}

/// Atomically flip `schema_meta['pools_active']` to `'1'` (or refresh pool metadata when already
/// `'1'`, `claude #4650 M4`) in a single `BEGIN IMMEDIATE` transaction
/// (`claude B`, `codex #4634`, `claude #42442 Note 1`, `claude #4650 B2/I1/I2/M4`, `#4651 I2/M3`).
pub fn pool_mode_enable(
    ws: &Workspace,
    conn: &mut Connection,
    drains: &[(String, String)],
    actor: &str,
) -> Result<PoolModeOutcome> {
    pool_mode_enable_or_sync(ws, conn, drains, actor, false)
}

/// Atomically refresh `pools_members_json`, `pools_topology_json`, and `pools_fail_closed_json`
/// after editing pool membership in `peerswarm.toml` (e.g. adding `kakapo`/`cassowary` on RoCE).
/// Refuses if pool mode is currently disabled (`pools_active != '1'`, `claude #4651 I2`) so a
/// sync command can never accidentally re-enable pools after a rollback.
pub fn pool_mode_sync(
    ws: &Workspace,
    conn: &mut Connection,
    drains: &[(String, String)],
    actor: &str,
) -> Result<PoolModeOutcome> {
    pool_mode_enable_or_sync(ws, conn, drains, actor, true)
}

fn pool_mode_enable_or_sync(
    ws: &Workspace,
    conn: &mut Connection,
    drains: &[(String, String)],
    actor: &str,
    require_already_active: bool,
) -> Result<PoolModeOutcome> {
    if !ws.config_pools_active() {
        bail!(
            "cannot {} pool mode: no [resources.pools.*] with `allocatable = true` in peerswarm.toml",
            if require_already_active { "sync" } else { "enable" }
        );
    }
    let mut validated_drains: Vec<(String, String)> = Vec::with_capacity(drains.len());
    for (res, reason) in drains {
        let clean_res = validate_drainable_resource(ws, res)?;
        let clean_reason = reason.trim().to_string();
        if clean_reason.is_empty() {
            bail!("drain reason for '{}' cannot be empty", clean_res);
        }
        validated_drains.push((clean_res, clean_reason));
    }
    let actor_clean = if actor.trim().is_empty() {
        "operator"
    } else {
        actor.trim()
    };

    let (reap_out, applied, was_active) = {
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let reap_out = reap_dead_in_tx(ws, &tx)?;
        let was_active = db_pools_active_in_tx(&tx)?;
        if require_already_active && !was_active {
            bail!(
                "cannot sync pool metadata: pool mode is currently disabled (pools_active=0); run 'peerswarm resource pool-mode enable' to activate pool mode"
            );
        }
        let domain_members = collect_pool_domain_members_for_meta(ws);
        let new_domain_set: BTreeSet<String> = domain_members.iter().cloned().collect();
        let new_topology = collect_pool_topology_for_meta(ws);

        // 1. Verify 0 active (`queued`/`held`) legacy `"sparks"` tickets or allocations.
        let mut legacy_sparks_seqs: Vec<i64> = Vec::new();
        {
            let mut stmt = tx.prepare(
                "SELECT DISTINCT t.seq
                   FROM resource_tickets t
                   LEFT JOIN resource_allocations a ON a.ticket_seq = t.seq
                  WHERE t.state IN ('queued', 'held')
                    AND (a.resource = 'sparks'
                         OR (CASE WHEN json_valid(t.resources_json)
                                  THEN EXISTS (SELECT 1 FROM json_each(t.resources_json) WHERE value = 'sparks')
                                  ELSE 0 END))
                  ORDER BY t.seq ASC",
            )?;
            for row in stmt.query_map([], |r| r.get::<_, i64>(0))? {
                legacy_sparks_seqs.push(row?);
            }
        }
        if !legacy_sparks_seqs.is_empty() {
            let list = legacy_sparks_seqs
                .iter()
                .map(|s| format!("#{s}"))
                .collect::<Vec<_>>()
                .join(", ");
            bail!(
                "cannot enable pool mode: {} active legacy 'sparks' ticket(s) still held or queued ({list}); wait for them to finish before enabling pool mode",
                legacy_sparks_seqs.len()
            );
        }

        let queued_tickets = load_tickets_by_state_in_tx(&tx, "queued")?;

        if !was_active {
            // 2. Claude #42442 Note 1 + #4650 I2 + #4651 M3: verify 0 `queued` tickets (on ANY lock)
            //    from pre-v30 processes: `created_at <= v30_migrated_at` (same-second safe!) OR
            //    (when still on the same boot: `pid_start_ticks <= 0 || pid_start_ticks <= v30_migrated_ticks`).
            //    If the host rebooted since v30 migration (`boot_id` changed), all pre-migration
            //    processes are dead so boot-relative ticks are no longer compared across boots.
            //    Pre-v30 `held` tickets (e.g. long encodes on maxq/kakapo/cassowary) remain allowed.
            let v30_migrated_at: Option<String> = tx
                .query_row(
                    "SELECT value FROM schema_meta WHERE key = 'v30_migrated_at'",
                    [],
                    |r| r.get(0),
                )
                .optional()?
                .map(|s: String| s.trim().to_string())
                .filter(|s| !s.is_empty());
            let v30_migrated_ticks: Option<i64> = tx
                .query_row(
                    "SELECT value FROM schema_meta WHERE key = 'v30_migrated_ticks'",
                    [],
                    |r| r.get::<_, String>(0),
                )
                .optional()?
                .and_then(|s| s.trim().parse::<i64>().ok());
            let v30_migrated_boot_id: Option<String> = tx
                .query_row(
                    "SELECT value FROM schema_meta WHERE key = 'v30_migrated_boot_id'",
                    [],
                    |r| r.get(0),
                )
                .optional()?
                .map(|s: String| s.trim().to_string())
                .filter(|s| !s.is_empty());
            let same_boot = match (
                v30_migrated_boot_id.as_deref(),
                crate::proc_util::current_boot_id().as_deref(),
            ) {
                (Some(mig_boot), Some(cur_boot)) => mig_boot == cur_boot,
                _ => true,
            };

            let mut pre_v30_queued: Vec<String> = Vec::new();
            for t in &queued_tickets {
                let ts_conflict = v30_migrated_at
                    .as_deref()
                    .is_some_and(|mig| t.created_at.as_str() <= mig);
                let ticks_conflict = if same_boot {
                    match v30_migrated_ticks {
                        Some(mig_ticks) => t.pid_start_ticks <= 0 || t.pid_start_ticks <= mig_ticks,
                        None => t.pid_start_ticks <= 0,
                    }
                } else {
                    false
                };
                if ts_conflict || ticks_conflict {
                    pre_v30_queued.push(format!(
                        "#{}({:?}, created {}, pid_start_ticks={})",
                        t.seq, t.resources, t.created_at, t.pid_start_ticks
                    ));
                }
            }
            if !pre_v30_queued.is_empty() {
                bail!(
                    "cannot enable pool mode: {} pre-v30 queued ticket(s) (created_at <= {:?} or pid_start_ticks <= {:?}) still exist: {}; let them grant or release them first (pre-v30 held tickets are allowed)",
                    pre_v30_queued.len(),
                    v30_migrated_at.as_deref().unwrap_or(""),
                    v30_migrated_ticks,
                    pre_v30_queued.join(", ")
                );
            }

            // 3. Claude #4650 I1: refuse ANY `queued` ticket touching ANY pool member/companion,
            //    `"sparks"`, or `<pool>:N` so queued `gpu0`/`gpu1`/`moa` waiters do not get killed
            //    with `pool mode mismatch` on their next poll tick.
            let mut enable_domain = new_domain_set.clone();
            enable_domain.insert("sparks".to_string());
            let mut queued_pool_conflicts: Vec<String> = Vec::new();
            for t in &queued_tickets {
                if ticket_touches_domain(&t.resources, &enable_domain)
                    || t.resources.iter().any(|r| parse_pool_count_token(r).is_some())
                {
                    queued_pool_conflicts.push(format!("#{}({:?})", t.seq, t.resources));
                }
            }
            if !queued_pool_conflicts.is_empty() {
                bail!(
                    "cannot enable pool mode: {} queued ticket(s) touch pool member(s) ({}); wait for queued pool-member waiters to grant or release them before enabling pool mode (already-held non-sparks jobs may stay running)",
                    queued_pool_conflicts.len(),
                    queued_pool_conflicts.join(", ")
                );
            }
        } else {
            // M4 + #4651 I2 live refresh (`pools_active` already `'1'`):
            // - Refuse any queued ticket touching newly added/removed pool members/companions.
            // - Also refuse any queued `<pool>:N` ticket targeting a pool whose membership changed
            //   (so a queued `sparks:N` cannot acquire a removed member or race a membership edit).
            let old_domain_set = load_meta_string_set_in_tx(&tx, "pools_members_json")?;
            let changed_members: BTreeSet<String> = new_domain_set
                .symmetric_difference(&old_domain_set)
                .cloned()
                .collect();
            let mut changed_pools: BTreeSet<String> = BTreeSet::new();
            if let Some(old_topology) = load_pool_topology_in_tx(&tx)? {
                let all_pool_names: BTreeSet<&String> = old_topology
                    .keys()
                    .chain(new_topology.keys())
                    .collect();
                for pn in all_pool_names {
                    if old_topology.get(pn) != new_topology.get(pn) {
                        changed_pools.insert(pn.clone());
                    }
                }
            } else if !changed_members.is_empty() {
                // Legacy fallback when `pools_topology_json` was not yet persisted:
                // mark any pool touching `changed_members` (or all configured pools if a member
                // was removed from an unknown pool).
                let removed_any = old_domain_set.difference(&new_domain_set).next().is_some();
                for (pn, members) in &new_topology {
                    if removed_any
                        || changed_members.contains(pn)
                        || members.iter().any(|m| changed_members.contains(m))
                    {
                        changed_pools.insert(pn.clone());
                    }
                }
            }
            if !changed_members.is_empty() || !changed_pools.is_empty() {
                let mut queued_changed: Vec<String> = Vec::new();
                for t in &queued_tickets {
                    let touches_changed_member =
                        ticket_touches_domain(&t.resources, &changed_members);
                    let touches_changed_pool_count = t.resources.iter().any(|r| {
                        parse_pool_count_token(r)
                            .is_some_and(|(pn, _)| changed_pools.contains(pn))
                    });
                    if touches_changed_member || touches_changed_pool_count {
                        queued_changed.push(format!("#{}({:?})", t.seq, t.resources));
                    }
                }
                if !queued_changed.is_empty() {
                    bail!(
                        "cannot refresh pool metadata: {} queued ticket(s) touch modified pool(s) or added/removed member(s) ({}); wait for them to grant or release them first",
                        queued_changed.len(),
                        queued_changed.join(", ")
                    );
                }
            }
        }

        // 4. Apply initial/updated drains atomically in the SAME transaction.
        let now = now_iso();
        let mut applied = Vec::with_capacity(validated_drains.len());
        for (res, reason) in &validated_drains {
            tx.execute(
                "INSERT INTO resource_drains (resource, reason, drained_by, drained_at)
                 VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT(resource) DO UPDATE SET
                   reason = excluded.reason,
                   drained_by = excluded.drained_by,
                   drained_at = excluded.drained_at",
                params![res, reason, actor_clean, now],
            )?;
            applied.push(ResourceDrain {
                resource: res.clone(),
                reason: reason.clone(),
                drained_by: actor_clean.to_string(),
                drained_at: now.clone(),
            });
        }

        // 5. Record pool domain members, per-pool topology, AND fail-closed resource set
        //    (`claude #4650 B2/M4`, `#4651 I2`): retain any previously stored fail-closed
        //    resource that STILL has active allocations so removing a held member (e.g. `moa`)
        //    keeps it fail-closed until released!
        let domain_json = serde_json::to_string(&domain_members)?;
        let topology_json = serde_json::to_string(&new_topology)?;
        let prev_fail_closed = try_load_db_fail_closed_resources(&tx)?;
        let currently_held = load_allocated_resources_in_tx(&tx)?;
        let mut fail_closed_set: BTreeSet<String> = collect_fail_closed_resources_for_meta(ws)
            .into_iter()
            .collect();
        for res in prev_fail_closed {
            if currently_held.contains(&res) {
                fail_closed_set.insert(res);
            }
        }
        let fail_closed_members: Vec<String> = fail_closed_set.into_iter().collect();
        let fail_closed_json = serde_json::to_string(&fail_closed_members)?;
        tx.execute(
            "INSERT OR REPLACE INTO schema_meta (key, value) VALUES ('pools_members_json', ?1)",
            params![domain_json],
        )?;
        tx.execute(
            "INSERT OR REPLACE INTO schema_meta (key, value) VALUES ('pools_topology_json', ?1)",
            params![topology_json],
        )?;
        tx.execute(
            "INSERT OR REPLACE INTO schema_meta (key, value) VALUES ('pools_fail_closed_json', ?1)",
            params![fail_closed_json],
        )?;
        tx.execute(
            "INSERT OR REPLACE INTO schema_meta (key, value) VALUES ('pools_active', '1')",
            [],
        )?;
        let msg = if was_active {
            format!(
                "Refreshed unified resource pool metadata (members={}, fail_closed={}, drains_applied={})",
                domain_members.len(),
                fail_closed_members.len(),
                applied.len()
            )
        } else {
            format!(
                "Enabled unified resource pool mode (applied {} initial drain(s))",
                applied.len()
            )
        };
        log_event(
            &tx,
            "resource.pool_mode",
            actor_clean,
            &msg,
            Some(&serde_json::json!({
                "pools_active": true,
                "refreshed": was_active,
                "pools_members": domain_members,
                "pools_fail_closed": fail_closed_members,
                "drains": applied,
            })),
        )?;
        tx.commit()?;
        (reap_out, applied, was_active)
    };
    emit_orphaned_teardown_fence_alerts(ws, conn, &reap_out.orphaned_fences);
    Ok(PoolModeOutcome {
        pools_active: true,
        refreshed: was_active,
        drains_applied: applied,
        reaped: reap_out.reaped,
    })
}

/// Atomically flip `schema_meta['pools_active']` back to `'0'` in a single `BEGIN IMMEDIATE`
/// transaction (`claude B/H`, `codex #4634`, `claude #4650 B2/I1`):
/// - Verifies 0 active (`queued`/`held`) tickets using `<pool>:<N>` counts OR concrete `sparks`
///   legacy-bare pool members (`ostrich`, `dodo`, `emu`, `kiwi`, plus any configured
///   `legacy_bare_members`).
/// - Verifies 0 `queued` tickets touch ANY pool member/companion (from loaded config OR
///   `schema_meta['pools_members_json']`), `"sparks"`, or `<pool>:N` so queued `gpu0`/`gpu1`/`moa`
///   waiters are never silently killed with `pool mode mismatch` on rollback.
/// - Clears `schema_meta['pools_fail_closed_json']` to `'[]'` atomically.
pub fn pool_mode_disable(
    ws: &Workspace,
    conn: &mut Connection,
    actor: &str,
) -> Result<PoolModeOutcome> {
    let actor_clean = if actor.trim().is_empty() {
        "operator"
    } else {
        actor.trim()
    };
    let mut forbidden_members: BTreeSet<String> = ["ostrich", "dodo", "emu", "kiwi"]
        .into_iter()
        .map(str::to_string)
        .collect();
    for (_, pool) in ws.allocatable_pools() {
        for lm in &pool.legacy_bare_members {
            forbidden_members.insert(lm.clone());
        }
    }

    let reap_out = {
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let reap_out = reap_dead_in_tx(ws, &tx)?;

        let mut disable_domain: BTreeSet<String> = collect_pool_domain_members_for_meta(ws)
            .into_iter()
            .collect();
        disable_domain.extend(load_meta_string_set_in_tx(&tx, "pools_members_json")?);
        disable_domain.insert("sparks".to_string());
        disable_domain.extend(forbidden_members.iter().cloned());

        let active = load_active_tickets_in_tx(&tx)?;
        let allocs = load_allocations_in_tx(&tx)?;
        let mut active_conflicts: Vec<String> = Vec::new();
        let mut queued_pool_conflicts: Vec<String> = Vec::new();
        for t in &active {
            let has_pool_count = t.resources.iter().any(|r| parse_pool_count_token(r).is_some());
            let has_concrete_spark = t.resources.iter().any(|r| forbidden_members.contains(r))
                || t.granted_resources
                    .as_ref()
                    .is_some_and(|g| g.iter().any(|r| forbidden_members.contains(r)))
                || allocs
                    .get(&t.seq)
                    .is_some_and(|m| m.keys().any(|r| forbidden_members.contains(r)));
            if has_pool_count || has_concrete_spark {
                active_conflicts.push(format!("#{}({}:{:?})", t.seq, t.state, t.resources));
            } else if t.state == "queued" && ticket_touches_domain(&t.resources, &disable_domain) {
                queued_pool_conflicts.push(format!("#{}({:?})", t.seq, t.resources));
            }
        }
        if !active_conflicts.is_empty() {
            bail!(
                "cannot disable pool mode: {} active pool-count or concrete Spark member ticket(s) still held/queued ({}); wait for them to finish before disabling pool mode",
                active_conflicts.len(),
                active_conflicts.join(", ")
            );
        }
        if !queued_pool_conflicts.is_empty() {
            bail!(
                "cannot disable pool mode: {} queued ticket(s) touch pool member(s) ({}); wait for queued pool-member waiters to grant or release them before disabling pool mode",
                queued_pool_conflicts.len(),
                queued_pool_conflicts.join(", ")
            );
        }

        // Retain any previously stored fail-closed resource that STILL has active allocations so
        // a held Spark (e.g. `moa`/`rhea`) stays fail-closed across rollback until released;
        // once 0 fail-closed resources remain held, this stores `[]`.
        let prev_fail_closed = try_load_db_fail_closed_resources(&tx)?;
        let currently_held = load_allocated_resources_in_tx(&tx)?;
        let mut retained_fc: Vec<String> = prev_fail_closed
            .into_iter()
            .filter(|r| currently_held.contains(r))
            .collect();
        retained_fc.sort();
        let retained_fc_json = serde_json::to_string(&retained_fc)?;
        tx.execute(
            "INSERT OR REPLACE INTO schema_meta (key, value) VALUES ('pools_fail_closed_json', ?1)",
            params![retained_fc_json],
        )?;
        tx.execute(
            "INSERT OR REPLACE INTO schema_meta (key, value) VALUES ('pools_active', '0')",
            [],
        )?;
        log_event(
            &tx,
            "resource.pool_mode",
            actor_clean,
            "Disabled unified resource pool mode (returned to legacy mode)",
            Some(&serde_json::json!({ "pools_active": false })),
        )?;
        tx.commit()?;
        reap_out
    };
    emit_orphaned_teardown_fence_alerts(ws, conn, &reap_out.orphaned_fences);
    Ok(PoolModeOutcome {
        pools_active: false,
        refreshed: false,
        drains_applied: Vec::new(),
        reaped: reap_out.reaped,
    })
}

pub fn drain_resource(
    ws: &Workspace,
    conn: &mut Connection,
    resource: &str,
    reason: &str,
    by: &str,
) -> Result<DrainResult> {
    let clean_res = validate_drainable_resource(ws, resource)?;
    let clean_reason = reason.trim().to_string();
    if clean_reason.is_empty() {
        bail!("drain reason cannot be empty");
    }
    let actor = if by.trim().is_empty() {
        "operator"
    } else {
        by.trim()
    };
    let now = now_iso();
    let (reap_out, held_slots) = {
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let reap_out = reap_dead_in_tx(ws, &tx)?;
        tx.execute(
            "INSERT INTO resource_drains (resource, reason, drained_by, drained_at)
             VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(resource) DO UPDATE SET
               reason = excluded.reason,
               drained_by = excluded.drained_by,
               drained_at = excluded.drained_at",
            params![clean_res, clean_reason, actor, now],
        )?;
        let held_slots: i64 = tx.query_row(
            "SELECT COUNT(*) FROM resource_allocations WHERE resource = ?1",
            params![clean_res],
            |r| r.get(0),
        )?;
        let state = if held_slots > 0 { "draining" } else { "drained" };
        log_event(
            &tx,
            "resource.drain",
            actor,
            &format!("Marked resource '{clean_res}' {state}: {clean_reason}"),
            Some(&serde_json::json!({
                "resource": clean_res,
                "state": state,
                "held_slots": held_slots,
                "reason": clean_reason,
            })),
        )?;
        tx.commit()?;
        (reap_out, held_slots.max(0) as usize)
    };
    emit_orphaned_teardown_fence_alerts(ws, conn, &reap_out.orphaned_fences);
    let state = if held_slots > 0 {
        "draining"
    } else {
        "drained"
    };
    Ok(DrainResult {
        resource: clean_res,
        state: state.to_string(),
        held_slots,
        reason: clean_reason,
        drained_by: actor.to_string(),
        drained_at: now,
    })
}

pub fn undrain_resource(
    ws: &Workspace,
    conn: &mut Connection,
    resource: &str,
    by: &str,
) -> Result<bool> {
    let clean_res = resource.trim().to_string();
    if clean_res.is_empty() {
        bail!("resource name cannot be empty");
    }
    let actor = if by.trim().is_empty() {
        "operator"
    } else {
        by.trim()
    };
    let (reap_out, removed) = {
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let reap_out = reap_dead_in_tx(ws, &tx)?;
        let changed = tx.execute(
            "DELETE FROM resource_drains WHERE resource = ?1",
            params![clean_res],
        )?;
        if changed > 0 {
            log_event(
                &tx,
                "resource.undrain",
                actor,
                &format!("Undrained resource '{clean_res}'"),
                Some(&serde_json::json!({ "resource": clean_res })),
            )?;
        }
        tx.commit()?;
        (reap_out, changed > 0)
    };
    emit_orphaned_teardown_fence_alerts(ws, conn, &reap_out.orphaned_fences);
    Ok(removed)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PoolModeFenceStatus {
    /// Mode matches and zero cross-mode rows exist; safe to enqueue/grant.
    Ready,
    /// Loaded config enables allocatable pools (`cfg_active == true`) while DB is still in legacy
    /// mode (`pools_active == '0'`, Step 3b config edit in flight before `pool-mode enable`).
    /// Enqueue callers wait (without inserting a ticket!) until `pools_active` flips to `'1'` or
    /// `--wait` expires (exit 75); grant callers fail closed (`claude #4651 I1`).
    WaitForEnable,
}

/// Two-directional mode fence (`claude B`, `codex #4634`, `claude #4651 I1`), enforced inside
/// `BEGIN IMMEDIATE` on BOTH enqueue AND grant (for non-nested tickets):
/// - Stale old-config client (`cfg_active == false`) while `pools_active == '1'` ALWAYS fails
///   closed immediately (`Err`).
/// - New-config client (`cfg_active == true`) while `pools_active == '0'` returns
///   `Ok(PoolModeFenceStatus::WaitForEnable)` so enqueue callers can wait smoothly for
///   `pool-mode enable` without inserting a conflicting ticket, while grant callers fail closed.
/// - Verifies 0 cross-mode rows exist in `resource_allocations` / active `resource_tickets`.
fn check_pool_mode_fence_in_tx(
    ws: &Workspace,
    tx: &rusqlite::Transaction<'_>,
    canonical_tokens: &[String],
    legacy_aliases: &[String],
) -> Result<PoolModeFenceStatus> {
    let db_active = db_pools_active_in_tx(tx)?;
    let cfg_active = ws.config_pools_active();

    let mut affected_domain: HashSet<String> = HashSet::new();
    affected_domain.insert("sparks".to_string());
    for (pool_name, pool) in ws.allocatable_pools() {
        affected_domain.insert(pool_name.clone());
        for m in &pool.members {
            affected_domain.insert(m.clone());
        }
        for comps in pool.member_companions.values() {
            for c in comps {
                affected_domain.insert(c.clone());
            }
        }
        for lm in &pool.legacy_bare_members {
            affected_domain.insert(lm.clone());
        }
    }
    if let Some(meta_members_raw) = tx
        .query_row(
            "SELECT value FROM schema_meta WHERE key = 'pools_members_json'",
            [],
            |r| r.get::<_, String>(0),
        )
        .optional()?
    {
        if let Ok(list) = serde_json::from_str::<Vec<String>>(&meta_members_raw) {
            for m in list {
                affected_domain.insert(m);
            }
        }
    }

    let touches_pool_domain = !legacy_aliases.is_empty()
        || canonical_tokens.iter().any(|tok| {
            parse_pool_count_token(tok).is_some() || affected_domain.contains(tok)
        });
    if !touches_pool_domain {
        return Ok(PoolModeFenceStatus::Ready);
    }

    if db_active != cfg_active {
        if db_active && !cfg_active {
            bail!(
                "pool mode mismatch: database has pools_active=1 (pool mode enabled) but loaded peerswarm.toml has no allocatable pools (stale pre-cutover config); reload config and retry"
            );
        } else {
            return Ok(PoolModeFenceStatus::WaitForEnable);
        }
    }

    // Zero cross-mode rows check inside BEGIN IMMEDIATE.
    if db_active {
        let legacy_alloc: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM resource_allocations WHERE resource = 'sparks')",
            [],
            |r| r.get(0),
        )?;
        let legacy_ticket: bool = tx.query_row(
            "SELECT EXISTS(
                SELECT 1 FROM resource_tickets
                 WHERE state IN ('queued', 'held')
                   AND CASE WHEN json_valid(resources_json)
                            THEN EXISTS (SELECT 1 FROM json_each(resources_json) WHERE value = 'sparks')
                            ELSE 0 END
             )",
            [],
            |r| r.get(0),
        )?;
        if legacy_alloc || legacy_ticket {
            bail!(
                "pool mode cross-mode guard failed: database has pools_active=1 but active legacy 'sparks' rows still exist"
            );
        }
    } else {
        let pool_ticket: bool = tx.query_row(
            "SELECT EXISTS(
                SELECT 1 FROM resource_tickets
                 WHERE state IN ('queued', 'held')
                   AND CASE WHEN json_valid(resources_json)
                            THEN EXISTS (SELECT 1 FROM json_each(resources_json) WHERE value LIKE '%:%')
                            ELSE 0 END
             )",
            [],
            |r| r.get(0),
        )?;
        if pool_ticket {
            bail!(
                "pool mode cross-mode guard failed: database has pools_active=0 (legacy mode) but active counted '<pool>:<N>' tickets exist"
            );
        }
        if canonical_tokens.iter().any(|t| t == "sparks") {
            let mut stmt = tx.prepare(
                "SELECT DISTINCT resource FROM resource_allocations
                  WHERE resource IN ('ostrich', 'dodo', 'emu', 'kiwi')",
            )?;
            let stray_sparks: Vec<String> = stmt
                .query_map([], |r| r.get::<_, String>(0))?
                .filter_map(|r| r.ok())
                .filter(|r| !ws.config.resources.definitions.contains_key(r))
                .collect();
            if !stray_sparks.is_empty() {
                bail!(
                    "pool mode cross-mode guard failed: database has pools_active=0 (legacy mode) but undeclared concrete Spark pool member allocations ({:?}) exist",
                    stray_sparks
                );
            }
        }
    }
    Ok(PoolModeFenceStatus::Ready)
}

fn require_pool_mode_ready_in_tx(
    ws: &Workspace,
    tx: &rusqlite::Transaction<'_>,
    canonical_tokens: &[String],
    legacy_aliases: &[String],
) -> Result<()> {
    match check_pool_mode_fence_in_tx(ws, tx, canonical_tokens, legacy_aliases)? {
        PoolModeFenceStatus::Ready => Ok(()),
        PoolModeFenceStatus::WaitForEnable => {
            bail!(
                "pool mode mismatch: database has pools_active=0 (legacy mode) but loaded peerswarm.toml enables allocatable pools; run 'peerswarm resource pool-mode enable' or revert peerswarm.toml"
            );
        }
    }
}

fn pool_member_is_eligible(
    member: &str,
    pool: &ResourcePoolDef,
    drains: &BTreeMap<String, ResourceDrain>,
    dead_fenced: &HashMap<String, usize>,
) -> bool {
    if drains.contains_key(member) || dead_fenced.get(member).copied().unwrap_or(0) > 0 {
        return false;
    }
    if let Some(comps) = pool.member_companions.get(member) {
        for c in comps {
            if drains.contains_key(c) || dead_fenced.get(c).copied().unwrap_or(0) > 0 {
                return false;
            }
        }
    }
    true
}

fn pool_eligible_members(
    pool: &ResourcePoolDef,
    drains: &BTreeMap<String, ResourceDrain>,
    dead_fenced: &HashMap<String, usize>,
) -> Vec<String> {
    pool.members
        .iter()
        .filter(|m| pool_member_is_eligible(m, pool, drains, dead_fenced))
        .cloned()
        .collect()
}

fn pool_member_is_completely_free(
    ws: &Workspace,
    member: &str,
    pool: &ResourcePoolDef,
    used_by_res: &HashMap<&str, usize>,
) -> bool {
    let cap = ws.resource_capacity(member);
    let used = *used_by_res.get(member).unwrap_or(&0);
    if pool.exclusive_members || cap == 1 {
        if used > 0 {
            return false;
        }
    } else if used >= cap {
        return false;
    }
    if let Some(comps) = pool.member_companions.get(member) {
        for c in comps {
            if *used_by_res.get(c.as_str()).unwrap_or(&0) > 0 {
                return false;
            }
        }
    }
    true
}

fn pool_free_members(
    ws: &Workspace,
    pool: &ResourcePoolDef,
    allocs: &HashMap<i64, HashMap<String, Vec<i64>>>,
    drains: &BTreeMap<String, ResourceDrain>,
    dead_fenced: &HashMap<String, usize>,
) -> Vec<String> {
    let mut used_by_res: HashMap<&str, usize> = HashMap::new();
    for res_map in allocs.values() {
        for (res, slots) in res_map {
            *used_by_res.entry(res.as_str()).or_insert(0) += slots.len();
        }
    }
    pool.members
        .iter()
        .filter(|m| {
            pool_member_is_eligible(m, pool, drains, dead_fenced)
                && pool_member_is_completely_free(ws, m, pool, &used_by_res)
        })
        .cloned()
        .collect()
}

fn ticket_pinned_members_in_pool(concrete: &[String], pool: &ResourcePoolDef) -> BTreeSet<String> {
    let mut pinned = BTreeSet::new();
    for m in &pool.members {
        if concrete.iter().any(|c| c == m)
            || pool
                .member_companions
                .get(m)
                .is_some_and(|comps| comps.iter().any(|comp| concrete.contains(comp)))
        {
            pinned.insert(m.clone());
        }
    }
    pinned
}

fn ticket_has_pool_count(tokens: &[String]) -> bool {
    tokens.iter().any(|t| parse_pool_count_token(t).is_some())
}

/// Parse comma-separated `--prefer <m1,m2,...>` values, trimming whitespace, deduplicating while
/// preserving first occurrence, and rejecting empty tokens cleanly.
pub(crate) fn parse_pool_prefer_arg(raw: &str) -> Result<Vec<String>> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for part in raw.split(',') {
        let member = part.trim();
        if member.is_empty() {
            bail!(
                "malformed --prefer '{}': empty member name (expected comma-separated member names)",
                raw
            );
        }
        if seen.insert(member.to_string()) {
            out.push(member.to_string());
        }
    }
    if out.is_empty() {
        bail!(
            "malformed --prefer '{}': must list at least one member name",
            raw
        );
    }
    Ok(out)
}

/// Parse repeatable `--pool-allow <pool>=<m1,m2,...>` specs strictly, rejecting malformed syntax,
/// empty pools/members, empty tokens, and duplicate `<pool>=...` entries.
pub(crate) fn parse_pool_allow_args(specs: &[String]) -> Result<BTreeMap<String, Vec<String>>> {
    let mut out: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for raw in specs {
        let Some((pool_raw, members_raw)) = raw.split_once('=') else {
            bail!(
                "malformed --pool-allow '{}': expected '<pool>=<m1,m2,...>'",
                raw
            );
        };
        let pool_name = pool_raw.trim();
        if pool_name.is_empty() {
            bail!(
                "malformed --pool-allow '{}': empty pool name (expected '<pool>=<m1,m2,...>')",
                raw
            );
        }
        if members_raw.contains('=') {
            bail!(
                "malformed --pool-allow '{}': unexpected '=' in member list (expected '<pool>=<m1,m2,...>')",
                raw
            );
        }
        if out.contains_key(pool_name) {
            bail!(
                "duplicate --pool-allow for pool '{}' (combine members into a single '{}=<m1,m2,...>' flag)",
                pool_name,
                pool_name
            );
        }
        let mut members = Vec::new();
        let mut seen = HashSet::new();
        for part in members_raw.split(',') {
            let member = part.trim();
            if member.is_empty() {
                bail!(
                    "malformed --pool-allow '{}': empty member name (expected '<pool>=<m1,m2,...>')",
                    raw
                );
            }
            if seen.insert(member.to_string()) {
                members.push(member.to_string());
            }
        }
        if members.is_empty() {
            bail!(
                "malformed --pool-allow '{}': must list at least one member for pool '{}'",
                raw,
                pool_name
            );
        }
        out.insert(pool_name.to_string(), members);
    }
    Ok(out)
}

fn validate_pool_prefer_for_request(
    ws: &Workspace,
    parsed: &ParsedResourceRequest,
    prefer: &[String],
    pool_allow: &BTreeMap<String, Vec<String>>,
) -> Result<()> {
    if prefer.is_empty() {
        return Ok(());
    }
    if !parsed.has_pool_counts() {
        bail!(
            "--prefer requires at least one counted pool request (e.g. --locks sparks:1), got {:?}",
            parsed.canonical_tokens
        );
    }
    let req_pools: Vec<&str> = parsed.pool_counts.keys().map(String::as_str).collect();
    for m in prefer {
        let containing_pools: Vec<&str> = req_pools
            .iter()
            .copied()
            .filter(|pn| {
                ws.allocatable_pool(pn)
                    .is_some_and(|p| p.members.iter().any(|pm| pm == m))
            })
            .collect();
        if containing_pools.is_empty() {
            bail!(
                "unknown preferred member '{}' for requested pool(s) [{}]",
                m,
                req_pools.join(", ")
            );
        }
        let allowed_in_any = containing_pools.iter().any(|pn| {
            pool_allow
                .get(*pn)
                .is_none_or(|allow| allow.iter().any(|a| a == m))
        });
        if !allowed_in_any {
            let pn = containing_pools[0];
            let allow = &pool_allow[pn];
            bail!(
                "preferred member '{}' is outside --pool-allow {}={} (requested pool(s): [{}])",
                m,
                pn,
                allow.join(","),
                req_pools.join(", ")
            );
        }
    }
    Ok(())
}

fn validate_pool_allow_for_request(
    ws: &Workspace,
    parsed: &ParsedResourceRequest,
    pool_allow: &BTreeMap<String, Vec<String>>,
) -> Result<()> {
    for (pool_name, members) in pool_allow {
        let Some(pool) = ws.config.resources.pools.get(pool_name) else {
            bail!(
                "unknown pool '{}' in --pool-allow (check [resources.pools] in peerswarm.toml)",
                pool_name
            );
        };
        if !pool.allocatable {
            bail!(
                "pool '{}' in --pool-allow is not allocatable (set allocatable = true in peerswarm.toml)",
                pool_name
            );
        }
        if !parsed.pool_counts.contains_key(pool_name) {
            bail!(
                "--pool-allow for pool '{}' requires a counted pool request '{}:<N>', got {:?}",
                pool_name,
                pool_name,
                parsed.canonical_tokens
            );
        }
        for m in members {
            if !pool.members.iter().any(|pm| pm == m) {
                bail!(
                    "unknown member '{}' for pool '{}' in --pool-allow (valid members: {:?})",
                    m,
                    pool_name,
                    pool.members
                );
            }
        }
        let pinned = ticket_pinned_members_in_pool(&parsed.concrete, pool);
        for p in &pinned {
            if !members.iter().any(|a| a == p) {
                bail!(
                    "pinned member '{}' in pool '{}' is excluded by --pool-allow {}={}",
                    p,
                    pool_name,
                    pool_name,
                    members.join(",")
                );
            }
        }
    }
    Ok(())
}

/// Reject structurally impossible `--pool-allow` subsets (`|allow| < pinned + count`) before
/// `--wait-fenced` queueing, because undraining/unfencing can never expand a ticket's allowlist.
fn validate_pool_allow_structural_capacity(
    ws: &Workspace,
    parsed: &ParsedResourceRequest,
    pool_allow: &BTreeMap<String, Vec<String>>,
) -> Result<()> {
    for (pool_name, &count) in &parsed.pool_counts {
        let Some(allow) = pool_allow.get(pool_name) else {
            continue;
        };
        let Some(pool) = ws.allocatable_pool(pool_name) else {
            continue;
        };
        let pinned = ticket_pinned_members_in_pool(&parsed.concrete, pool);
        let need_total = pinned.len().saturating_add(count);
        if allow.len() < need_total {
            bail!(
                "refused infeasible pool request {:?}: pool '{}' needs {} ({} pinned + {} counted), but --pool-allow {}={} only allows {}",
                parsed.canonical_tokens,
                pool_name,
                need_total,
                pinned.len(),
                count,
                pool_name,
                allow.join(","),
                allow.len()
            );
        }
    }
    Ok(())
}

/// Evaluate whether a ticket's request `tokens` is currently feasible given `drains`,
/// per-resource `dead_fenced` slot counts (`claude #4`, `codex #3`, `claude #4650 B1`), and
/// optional per-pool member allowlists (`--pool-allow`).
/// Returns `Ok(())` when feasible or `Err(reason)` when infeasible (infeasible queued tickets are
/// skipped on evaluation, reserve 0 capacity, and display `[INFEASIBLE: ...]` in `resource status`).
pub(crate) fn check_ticket_feasibility(
    ws: &Workspace,
    tokens: &[String],
    exclusive: bool,
    allow_drained: bool,
    drains: &BTreeMap<String, ResourceDrain>,
    dead_fenced: &HashMap<String, usize>,
    pool_allow: &BTreeMap<String, Vec<String>>,
) -> std::result::Result<(), String> {
    let (concrete, pool_counts) = ws.parse_ticket_tokens(tokens);

    for res in &concrete {
        let cap = ws.resource_capacity(res);
        let fenced_slots = dead_fenced.get(res).copied().unwrap_or(0);
        let needed_slots = concrete_slots_needed_for_ticket(ws, res, exclusive, &pool_counts);
        if cap.saturating_sub(fenced_slots) < needed_slots {
            if cap <= 1 {
                return Err(format!("{res} dead-fenced"));
            }
            return Err(format!(
                "{res} dead-fenced ({fenced_slots}/{cap} slot(s) fenced; need {needed_slots})"
            ));
        }
        if !allow_drained {
            if let Some(d) = drains.get(res) {
                return Err(format!("{res} drained ({})", d.reason));
            }
        }
        if let Some((pool_name, pool)) = ws.pool_for_member(res) {
            if pool_counts.contains_key(pool_name) || exclusive {
                if let Some(comps) = pool.member_companions.get(res) {
                    for c in comps {
                        if dead_fenced.get(c).copied().unwrap_or(0) > 0 {
                            return Err(format!("companion {c} of {res} dead-fenced"));
                        }
                        if !allow_drained {
                            if let Some(d) = drains.get(c) {
                                return Err(format!("companion {c} of {res} drained ({})", d.reason));
                            }
                        }
                    }
                }
            }
        }
    }

    for (pool_name, &count) in &pool_counts {
        let Some(pool) = ws.allocatable_pool(pool_name) else {
            return Err(format!("pool '{pool_name}' is not allocatable"));
        };
        let eligible = pool_eligible_members(pool, drains, dead_fenced);
        let eligible_set: HashSet<&str> = eligible.iter().map(String::as_str).collect();
        let allowed_list = pool_allow.get(pool_name);
        let allowed_set: Option<HashSet<&str>> =
            allowed_list.map(|v| v.iter().map(String::as_str).collect());
        let pinned = ticket_pinned_members_in_pool(&concrete, pool);

        for p in &pinned {
            if allowed_set.as_ref().is_some_and(|a| !a.contains(p.as_str())) {
                return Err(format!(
                    "pinned member '{p}' in pool '{pool_name}' is excluded by pool-allow"
                ));
            }
            if !eligible_set.contains(p.as_str()) {
                let why = if drains.contains_key(p) {
                    "drained"
                } else if dead_fenced.get(p).copied().unwrap_or(0) > 0 {
                    "dead-fenced"
                } else {
                    "companion unavailable"
                };
                return Err(format!("pinned member '{p}' in pool '{pool_name}' is {why}"));
            }
        }
        let eligible_allowed: Vec<&str> = eligible
            .iter()
            .map(String::as_str)
            .filter(|m| allowed_set.as_ref().is_none_or(|a| a.contains(m)))
            .collect();
        let avail_unpinned = eligible_allowed
            .iter()
            .filter(|m| !pinned.contains(**m))
            .count();
        if avail_unpinned < count {
            let need_total = pinned.len().saturating_add(count);
            let mut unavail_notes: Vec<String> = Vec::new();
            for m in &pool.members {
                if allowed_set.as_ref().is_some_and(|a| !a.contains(m.as_str())) {
                    continue;
                }
                if !eligible_set.contains(m.as_str()) {
                    if drains.contains_key(m) {
                        unavail_notes.push(format!("{m} drained"));
                    } else if dead_fenced.get(m).copied().unwrap_or(0) > 0 {
                        unavail_notes.push(format!("{m} dead-fenced"));
                    } else {
                        unavail_notes.push(format!("{m} companion unavailable"));
                    }
                }
            }
            let detail = if unavail_notes.is_empty() {
                String::new()
            } else {
                format!(" ({})", unavail_notes.join(", "))
            };
            if let Some(allow) = allowed_list {
                return Err(format!(
                    "pool '{pool_name}' needs {need_total} ({} pinned + {count} counted) from allowed [{}], only {} eligible{detail}",
                    pinned.len(),
                    allow.join(","),
                    eligible_allowed.len()
                ));
            }
            return Err(format!(
                "pool '{pool_name}' needs {need_total} ({} pinned + {count} counted), only {} eligible{detail}",
                pinned.len(),
                eligible.len()
            ));
        }
    }
    Ok(())
}

/// Build `pool_grants` and exported pool env vars (`export_env`, `export_locks_env`) from concrete
/// granted locks. NEVER sets `CUDA_VISIBLE_DEVICES`.
fn build_grant_pool_metadata(
    ws: &Workspace,
    granted_locks: &[String],
    legacy_bare_aliases: &[String],
) -> (BTreeMap<String, Vec<String>>, BTreeMap<String, String>) {
    let granted_set: HashSet<&str> = granted_locks.iter().map(String::as_str).collect();
    let mut pool_grants: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut env: BTreeMap<String, String> = BTreeMap::new();

    for (pool_name, pool) in ws.allocatable_pools() {
        let mut members: Vec<String> = Vec::new();
        if legacy_bare_aliases.iter().any(|a| a == pool_name) && !pool.legacy_bare_members.is_empty()
        {
            for lm in &pool.legacy_bare_members {
                if granted_set.contains(lm.as_str()) && !members.contains(lm) {
                    members.push(lm.clone());
                }
            }
        }
        for m in &pool.members {
            if granted_set.contains(m.as_str()) && !members.contains(m) {
                members.push(m.clone());
            }
        }
        if members.is_empty() {
            continue;
        }
        if let Some(ref var_name) = pool.export_env {
            let vals: Vec<String> = members
                .iter()
                .map(|m| {
                    ws.config
                        .resources
                        .definitions
                        .get(m)
                        .and_then(|d| {
                            d.device_id
                                .as_deref()
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                                .or_else(|| {
                                    d.ssh_host
                                        .as_deref()
                                        .map(str::trim)
                                        .filter(|s| !s.is_empty())
                                })
                        })
                        .unwrap_or(m.as_str())
                        .to_string()
                })
                .collect();
            env.insert(var_name.clone(), vals.join(","));
        }
        if let Some(ref locks_var) = pool.export_locks_env {
            env.insert(locks_var.clone(), members.join(","));
        }
        pool_grants.insert(pool_name.clone(), members);
    }
    (pool_grants, env)
}

/// Compute lock tokens exported into `PEERSWARM_LOCKS_HELD` / `${compat_env_prefix}_LOCKS_HELD`:
/// - For legacy bare `sparks` (`legacy_bare_aliases` contains `"sparks"`): emits literal `"sparks"`
///   in place of its 4 expanded `legacy_bare_members` alongside any other granted concrete locks.
/// - For concrete or `<pool>:<N>` grants (`legacy_bare_aliases` empty): emits concrete `granted_locks`
///   directly; partial Spark grants NEVER emit `"sparks"`.
pub(crate) fn locks_held_export_tokens(
    ws: &Workspace,
    granted_locks: &[String],
    legacy_bare_aliases: &[String],
) -> Vec<String> {
    if legacy_bare_aliases.is_empty() {
        return granted_locks.to_vec();
    }
    let mut expanded_by_alias: HashSet<&str> = HashSet::new();
    for alias in legacy_bare_aliases {
        if let Some(pool) = ws.allocatable_pool(alias) {
            for lm in &pool.legacy_bare_members {
                expanded_by_alias.insert(lm.as_str());
            }
        } else if alias == "sparks" {
            for lm in ["ostrich", "dodo", "emu", "kiwi"] {
                expanded_by_alias.insert(lm);
            }
        }
    }
    let mut out: Vec<String> = Vec::new();
    for alias in legacy_bare_aliases {
        if !out.contains(alias) {
            out.push(alias.clone());
        }
    }
    for lock in granted_locks {
        if !expanded_by_alias.contains(lock.as_str()) && !out.contains(lock) {
            out.push(lock.clone());
        }
    }
    out
}

#[derive(Debug, Clone)]
struct FenceAlertRecord {
    seq: i64,
    job_id: Option<i64>,
    owner: String,
    resources: Vec<String>,
    reason: String,
}

#[derive(Debug, Default)]
struct ReapTxOutcome {
    reaped: usize,
    orphaned_fences: Vec<FenceAlertRecord>,
}

fn ticket_needs_reap(
    pid: i64,
    ticks: i64,
    state: &str,
    fenced_job_id: Option<i64>,
    fence_reason: Option<&str>,
    release_by_epoch: Option<f64>,
) -> bool {
    if is_process_alive(pid, ticks) {
        return false;
    }
    if state == "held" && is_provisional_teardown_fence(fenced_job_id, fence_reason) {
        return true;
    }
    if state == "held" && is_ticket_fenced(fenced_job_id, fence_reason) {
        return release_by_epoch.is_some();
    }
    true
}

fn has_reapable_dead_ticket_rows(conn: &Connection) -> Result<bool> {
    let mut stmt = conn.prepare(
        "SELECT pid, pid_start_ticks, state, fenced_job_id, fence_reason, release_by_epoch
         FROM resource_tickets WHERE state IN ('queued', 'held')",
    )?;
    let rows = stmt.query_map([], |r| {
        Ok((
            r.get::<_, i64>(0)?,
            r.get::<_, i64>(1)?,
            r.get::<_, String>(2)?,
            r.get::<_, Option<i64>>(3)?,
            r.get::<_, Option<String>>(4)?,
            r.get::<_, Option<f64>>(5)?,
        ))
    })?;
    for row in rows {
        let (pid, ticks, state, fenced_job_id, fence_reason, release_by_epoch) = row?;
        if ticket_needs_reap(
            pid,
            ticks,
            &state,
            fenced_job_id,
            fence_reason.as_deref(),
            release_by_epoch,
        ) {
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
            t.fence_reason.as_deref(),
            t.release_by_epoch,
        )
    })
}

fn reap_dead_tickets_once(ws: &Workspace, conn: &mut Connection) -> Result<ReapTxOutcome> {
    // Fast read-only path: when every active ticket belongs to a live process (the 99.9% steady
    // state), avoid taking a BEGIN IMMEDIATE write lock on dashboard snapshots and collector ticks.
    if !has_reapable_dead_ticket_rows(conn)? {
        return Ok(ReapTxOutcome::default());
    }
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let outcome = reap_dead_in_tx(ws, &tx)?;
    tx.commit()?;
    Ok(outcome)
}

/// Remove tickets and allocations belonging to dead or PID-recycled processes.
///
/// If a supervisor dies mid-teardown while holding a provisional `'teardown in progress'` fence:
/// - CPU-only locks (`build`, `cpu-gate`, `maxq-build`, etc.) are released cleanly so cancellations
///   never wedge CPU slots.
/// - Hardware locks (`gpu*`, `sparks`, `export-mem`, or `fail_closed_teardown = true`) stay fenced,
///   atomically upgrade `fence_reason` to `'supervisor died during teardown'`, log
///   `resource.cleanup_pending`, and emit one high-priority system alert after commit.
pub fn reap_dead_tickets(ws: &Workspace, conn: &mut Connection) -> Result<usize> {
    let deadline = Instant::now() + REAP_BUSY_MAX_WAIT;
    let outcome = crate::db::retry_sqlite_busy_bounded_with_sleep(
        REAP_BUSY_MAX_RETRIES,
        REAP_BUSY_MAX_WAIT,
        crate::db::SQLITE_BUSY_RETRY_BASE,
        crate::db::SQLITE_BUSY_RETRY_MAX,
        make_resource_retry_sleep(),
        || {
            let remaining = deadline.saturating_duration_since(Instant::now());
            let mut guard = crate::db::BusyTimeoutGuard::clamp(conn, remaining);
            reap_dead_tickets_once(ws, guard.conn())
        },
    )?;
    emit_orphaned_teardown_fence_alerts(ws, conn, &outcome.orphaned_fences);
    Ok(outcome.reaped)
}

fn load_ticket_resources_in_tx(
    tx: &rusqlite::Transaction<'_>,
    seq: i64,
    resources_json: &str,
    granted_resources_json: Option<&str>,
) -> Result<Vec<String>> {
    let mut alloc_resources: Vec<String> = Vec::new();
    let mut stmt = tx.prepare(
        "SELECT DISTINCT resource FROM resource_allocations WHERE ticket_seq = ?1 ORDER BY resource",
    )?;
    let alloc_rows = stmt.query_map(params![seq], |r| r.get::<_, String>(0))?;
    for row in alloc_rows {
        let res = row?;
        if !alloc_resources.contains(&res) {
            alloc_resources.push(res);
        }
    }
    if !alloc_resources.is_empty() {
        return Ok(alloc_resources);
    }
    if let Some(granted_raw) = granted_resources_json {
        let granted: Vec<String> = serde_json::from_str::<Vec<String>>(granted_raw).unwrap_or_default();
        if !granted.is_empty() {
            return Ok(granted);
        }
    }
    Ok(serde_json::from_str::<Vec<String>>(resources_json).unwrap_or_default())
}

fn reap_dead_in_tx(ws: &Workspace, tx: &rusqlite::Transaction<'_>) -> Result<ReapTxOutcome> {
    let live_rows: Vec<(
        i64,
        i64,
        i64,
        String,
        Option<i64>,
        Option<String>,
        Option<i64>,
        String,
        String,
        Option<String>,
        Option<String>,
    )> = {
        let mut stmt = tx.prepare(
            "SELECT t.seq, t.pid, t.pid_start_ticks, t.state, t.fenced_job_id, t.fence_reason,
                    t.job_id, t.owner, t.resources_json, t.granted_resources_json,
                    pr.dropping_resources_json
               FROM resource_tickets t
               LEFT JOIN resource_partial_releases pr ON pr.ticket_seq = t.seq
              WHERE t.state IN ('queued', 'held')",
        )?;
        let mapped = stmt.query_map([], |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
                r.get(6)?,
                r.get(7)?,
                r.get(8)?,
                r.get(9)?,
                r.get(10)?,
            ))
        })?;
        mapped.collect::<rusqlite::Result<Vec<_>>>()?
    };
    let now = now_iso();
    let db_fail_closed = load_db_fail_closed_policy(tx);
    let mut outcome = ReapTxOutcome::default();
    for (
        seq,
        pid,
        ticks,
        state,
        fenced_job_id,
        fence_reason,
        job_id,
        owner,
        resources_json,
        granted_resources_json,
        partial_dropping_json,
    ) in live_rows
    {
        if !is_process_alive(pid, ticks) {
            let has_partial_release = partial_dropping_json.is_some();
            if state == "held"
                && (is_provisional_teardown_fence(fenced_job_id, fence_reason.as_deref())
                    || has_partial_release)
            {
                let mut resources = load_ticket_resources_in_tx(
                    tx,
                    seq,
                    &resources_json,
                    granted_resources_json.as_deref(),
                )?;
                let mut corrupt_partial_json = false;
                if let Some(ref drop_raw) = partial_dropping_json {
                    match serde_json::from_str::<Vec<String>>(drop_raw) {
                        Ok(dropping) => {
                            for d in dropping {
                                if !resources.contains(&d) {
                                    resources.push(d);
                                }
                            }
                        }
                        Err(_) => {
                            corrupt_partial_json = true;
                        }
                    }
                }
                if corrupt_partial_json
                    || resources.iter().any(|r| {
                        resource_requires_fail_closed_teardown_with_policy(ws, &db_fail_closed, r)
                    })
                {
                    let already_hard_fenced =
                        is_ticket_fenced(fenced_job_id, fence_reason.as_deref())
                            && !is_provisional_teardown_fence(
                                fenced_job_id,
                                fence_reason.as_deref(),
                            );
                    if already_hard_fenced {
                        tx.execute(
                            "UPDATE resource_tickets SET release_by_epoch = NULL WHERE seq = ?1 AND release_by_epoch IS NOT NULL",
                            params![seq],
                        )?;
                        if has_partial_release {
                            tx.execute(
                                "DELETE FROM resource_partial_releases WHERE ticket_seq = ?1",
                                params![seq],
                            )?;
                        }
                        continue;
                    }
                    let changed = tx.execute(
                        "UPDATE resource_tickets
                            SET fenced_job_id = COALESCE(fenced_job_id, ?1),
                                fence_reason = ?2,
                                release_by_epoch = NULL
                          WHERE seq = ?3
                            AND state = 'held'
                            AND fenced_job_id IS NULL
                            AND (TRIM(COALESCE(fence_reason, '')) = '' OR TRIM(COALESCE(fence_reason, '')) = ?4)",
                        params![
                            job_id,
                            SUPERVISOR_DIED_DURING_TEARDOWN_FENCE,
                            seq,
                            TEARDOWN_IN_PROGRESS_FENCE,
                        ],
                    )?;
                    if has_partial_release {
                        tx.execute(
                            "DELETE FROM resource_partial_releases WHERE ticket_seq = ?1",
                            params![seq],
                        )?;
                    }
                    if changed > 0 {
                        log_cleanup_pending_event(
                            tx,
                            seq,
                            job_id,
                            job_id,
                            &resources,
                            SUPERVISOR_DIED_DURING_TEARDOWN_FENCE,
                        )?;
                        outcome.orphaned_fences.push(FenceAlertRecord {
                            seq,
                            job_id,
                            owner,
                            resources,
                            reason: SUPERVISOR_DIED_DURING_TEARDOWN_FENCE.to_string(),
                        });
                    }
                    continue;
                }
                // CPU-only lock with a dead teardown/drop supervisor: fall through and release
                // cleanly (clearing reservation, `fence_reason`, and allocations) so cancellations
                // never wedge CPU pools.
            } else if state == "held" && is_ticket_fenced(fenced_job_id, fence_reason.as_deref()) {
                // Durably fenced ticket: NEVER reap allocations solely because the local
                // owner PID died. Clear `release_by_epoch` so bounded backfill never assumes
                // a release deadline while termination/cleanup is unconfirmed.
                tx.execute(
                    "UPDATE resource_tickets SET release_by_epoch = NULL WHERE seq = ?1 AND release_by_epoch IS NOT NULL",
                    params![seq],
                )?;
                continue;
            }
            if has_partial_release {
                tx.execute(
                    "DELETE FROM resource_partial_releases WHERE ticket_seq = ?1",
                    params![seq],
                )?;
            }
            reparent_nested_children_raw(tx, seq)?;
            tx.execute("DELETE FROM resource_allocations WHERE ticket_seq = ?1", params![seq])?;
            tx.execute(
                "UPDATE resource_tickets
                    SET state = 'released',
                        released_at = ?1,
                        fence_reason = NULL,
                        release_by_epoch = NULL
                  WHERE seq = ?2",
                params![now, seq],
            )?;
            outcome.reaped += 1;
        }
    }
    Ok(outcome)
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
    let reaped = reap_dead_tickets(ws, conn)?;

    let active_tickets = load_active_tickets(conn)?;
    let allocs = load_allocations(conn)?;
    let drains = load_drains(conn)?;
    let pending_drops = load_partial_release_dropping(conn)?;
    let pools_active = db_pools_active(conn).unwrap_or(false);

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
    for res_map in allocs.values() {
        for r in res_map.keys() {
            if !names.contains(r) {
                names.push(r.clone());
            }
        }
    }
    for t in &active_tickets {
        for r in &t.resources {
            if parse_pool_count_token(r).is_some() {
                continue;
            }
            if !names.contains(r) {
                names.push(r.clone());
            }
        }
        if let Some(ref gr) = t.granted_resources {
            for r in gr {
                if !names.contains(r) {
                    names.push(r.clone());
                }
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
    let dead_fenced = dead_fenced_resources(&held_tickets, &allocs);
    let hol_by_res = compute_hol_blockers_core(
        ws,
        &held_tickets,
        &queued_tickets,
        &allocs,
        &drains,
        &pending_drops,
        now_epoch(),
    );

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
            if t.state == "held" {
                let has_alloc = allocs
                    .get(&t.seq)
                    .is_some_and(|m| m.contains_key(&name));
                let has_granted = t
                    .granted_resources
                    .as_ref()
                    .is_some_and(|g| g.contains(&name));
                let fallback_match = allocs.get(&t.seq).map(HashMap::is_empty).unwrap_or(true)
                    && t.granted_resources.as_ref().map(Vec::is_empty).unwrap_or(true)
                    && t.resources.contains(&name);
                if !has_alloc && !has_granted && !fallback_match {
                    continue;
                }
                let (owner_peer, job_id, job_host, holder) = resolve_holder(t);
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
                    fence_reason: t.fence_reason.clone(),
                    granted_resources: t.granted_resources.clone(),
                    holder,
                });
            } else if t.state == "queued" {
                if !t.resources.contains(&name) {
                    continue;
                }
                let (owner_peer, job_id, job_host, holder) = resolve_holder(t);
                let infeasible_reason = t.pool_allow_corrupt_reason.clone().or_else(|| {
                    check_ticket_feasibility(
                        ws,
                        &t.resources,
                        t.exclusive,
                        false,
                        &drains,
                        &dead_fenced,
                        &t.pool_allow,
                    )
                    .err()
                });
                queued.push(QueueSummary {
                    no_backfill: t.no_backfill,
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
                    infeasible_reason,
                    pool_prefer: t.pool_prefer.clone(),
                    pool_allow: t.pool_allow.clone(),
                    holder,
                });
            }
        }

        let (drain_state, drain_reason, drained_by, drained_at) = match drains.get(&name) {
            Some(d) => (
                Some(if held_slots > 0 { "draining" } else { "drained" }.to_string()),
                Some(d.reason.clone()),
                Some(d.drained_by.clone()),
                Some(d.drained_at.clone()),
            ),
            None => (None, None, None, None),
        };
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
            drain_state,
            drain_reason,
            drained_by,
            drained_at,
        });
    }

    let mut pools: Vec<PoolStatusSummary> = Vec::new();
    for (pool_name, pool) in ws.allocatable_pools() {
        let eligible_members = pool_eligible_members(pool, &drains, &dead_fenced);
        let free_members = pool_free_members(ws, pool, &allocs, &drains, &dead_fenced);
        let mut drained_members = Vec::new();
        let mut dead_fenced_members = Vec::new();
        for m in &pool.members {
            let m_drained = drains.contains_key(m)
                || pool
                    .member_companions
                    .get(m)
                    .is_some_and(|cs| cs.iter().any(|c| drains.contains_key(c)));
            let m_dead = dead_fenced.get(m).copied().unwrap_or(0) > 0
                || pool
                    .member_companions
                    .get(m)
                    .is_some_and(|cs| {
                        cs.iter()
                            .any(|c| dead_fenced.get(c).copied().unwrap_or(0) > 0)
                    });
            if m_drained {
                drained_members.push(m.clone());
            }
            if m_dead {
                dead_fenced_members.push(m.clone());
            }
        }
        let mut pool_queued = Vec::new();
        let mut feasible_queued_demand: usize = 0;
        for t in &queued_tickets {
            let (_, p_counts) = ws.parse_ticket_tokens(&t.resources);
            let Some(&cnt) = p_counts.get(pool_name) else {
                continue;
            };
            let (owner_peer, job_id, job_host, holder) = resolve_holder(t);
            let infeasible_reason = t.pool_allow_corrupt_reason.clone().or_else(|| {
                check_ticket_feasibility(
                    ws,
                    &t.resources,
                    t.exclusive,
                    false,
                    &drains,
                    &dead_fenced,
                    &t.pool_allow,
                )
                .err()
            });
            if infeasible_reason.is_none() {
                feasible_queued_demand = feasible_queued_demand.saturating_add(cnt);
            }
            pool_queued.push(QueueSummary {
                no_backfill: t.no_backfill,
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
                infeasible_reason,
                pool_prefer: t.pool_prefer.clone(),
                pool_allow: t.pool_allow.clone(),
                holder,
            });
        }
        pools.push(PoolStatusSummary {
            name: pool_name.clone(),
            members: pool.members.clone(),
            eligible_members,
            free_members,
            drained_members,
            dead_fenced_members,
            queued: pool_queued,
            feasible_queued_demand,
        });
    }

    Ok(ResourceStatusReport {
        reaped,
        pools_active,
        resources: entries,
        pools,
    })
}

pub fn pick_from_pool(
    ws: &Workspace,
    conn: &mut Connection,
    pool_name: &str,
    prefer: Option<&str>,
    extra_fallback: &[String],
    probe_ssh: bool,
) -> Result<String> {
    let _ = reap_dead_tickets(ws, conn)?;
    let prefer_list = match prefer {
        Some(raw) => parse_pool_prefer_arg(raw)?,
        None => Vec::new(),
    };
    let pref_rank = |member: &str| -> usize {
        prefer_list
            .iter()
            .position(|p| p == member)
            .unwrap_or(usize::MAX)
    };
    let pool = ws
        .config
        .resources
        .pools
        .get(pool_name)
        .ok_or_else(|| anyhow::anyhow!("unknown resource pool '{}'", pool_name))?;

    let active = load_active_tickets(conn)?;
    let allocs = load_allocations(conn)?;
    let drains = load_drains(conn)?;
    let held_tickets: Vec<ResourceTicket> = active
        .iter()
        .filter(|t| t.state == "held")
        .cloned()
        .collect();
    let dead_fenced = dead_fenced_resources(&held_tickets, &allocs);

    let held_count = |res: &str| -> usize {
        active
            .iter()
            .filter(|t| t.state == "held")
            .filter_map(|t| allocs.get(&t.seq).and_then(|m| m.get(res)))
            .map(Vec::len)
            .sum()
    };

    let mut candidates: Vec<(usize, usize, usize, String)> = Vec::new();
    for (idx, member) in pool.members.iter().enumerate() {
        let cap = ws.resource_capacity(member);
        if drains.contains_key(member) || dead_fenced.get(member).copied().unwrap_or(0) >= cap {
            continue;
        }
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
        if held < cap {
            candidates.push((held, pref_rank(member), idx, member.clone()));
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
        let cap = ws.resource_capacity(fb);
        if drains.contains_key(fb) || dead_fenced.get(fb).copied().unwrap_or(0) >= cap {
            continue;
        }
        let held = held_count(fb);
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
    if let Some(first) = pool.members.iter().find(|m| {
        !drains.contains_key(*m)
            && dead_fenced.get(*m).copied().unwrap_or(0) < ws.resource_capacity(m)
    }) {
        let mut all_members: Vec<(usize, usize, usize, String)> = pool
            .members
            .iter()
            .enumerate()
            .filter(|(_, m)| {
                !drains.contains_key(*m)
                    && dead_fenced.get(*m).copied().unwrap_or(0) < ws.resource_capacity(m)
            })
            .map(|(i, m)| (held_count(m), pref_rank(m), i, m.clone()))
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
    Enclosed {
        gate_seq: i64,
        inherited_concrete: Vec<String>,
        extra_legacy_aliases: Vec<String>,
    },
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
    let display_res = t.granted_resources.as_ref().unwrap_or(&t.resources);
    format!("ticket #{} on {:?} held by {holder} (PID {})", t.seq, display_res, t.pid)
}

fn outer_ticket_concrete_resources(
    t: &ResourceTicket,
    allocs: &HashMap<i64, HashMap<String, Vec<i64>>>,
) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    if let Some(ref gr) = t.granted_resources {
        for r in gr {
            if !out.contains(r) {
                out.push(r.clone());
            }
        }
    }
    if let Some(res_map) = allocs.get(&t.seq) {
        for r in res_map.keys() {
            if !out.contains(r) {
                out.push(r.clone());
            }
        }
    }
    if out.is_empty() {
        for r in &t.resources {
            if parse_pool_count_token(r).is_none() && !out.contains(r) {
                out.push(r.clone());
            }
        }
    }
    out
}

fn resolve_backing_ticket_and_allocations<'a>(
    t: &'a ResourceTicket,
    held_tickets: &'a [ResourceTicket],
    allocs: &'a HashMap<i64, HashMap<String, Vec<i64>>>,
) -> Option<(&'a ResourceTicket, &'a HashMap<String, Vec<i64>>)> {
    let mut cur = t;
    let mut visited = HashSet::new();
    loop {
        if !visited.insert(cur.seq) {
            return None;
        }
        if let Some(m) = allocs.get(&cur.seq).filter(|m| !m.is_empty()) {
            return Some((cur, m));
        }
        let next_seq = cur.enclosing_gate_seq?;
        cur = held_tickets.iter().find(|h| h.seq == next_seq)?;
    }
}

type PendingDropsMap = HashMap<i64, std::result::Result<HashSet<String>, String>>;

fn load_partial_release_dropping(conn: &Connection) -> Result<PendingDropsMap> {
    let mut stmt =
        conn.prepare("SELECT ticket_seq, dropping_resources_json FROM resource_partial_releases")?;
    let mut out = HashMap::new();
    for row in stmt.query_map([], |r| {
        Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))
    })? {
        let (seq, raw) = row?;
        let parsed = serde_json::from_str::<Vec<String>>(&raw)
            .map(|v| v.into_iter().collect::<HashSet<String>>())
            .map_err(|e| format!("corrupt dropping_resources_json on ticket #{seq}: {e}"));
        out.insert(seq, parsed);
    }
    Ok(out)
}

fn load_partial_release_dropping_in_tx(
    tx: &rusqlite::Transaction<'_>,
) -> Result<PendingDropsMap> {
    let mut stmt =
        tx.prepare("SELECT ticket_seq, dropping_resources_json FROM resource_partial_releases")?;
    let mut out = HashMap::new();
    for row in stmt.query_map([], |r| {
        Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))
    })? {
        let (seq, raw) = row?;
        let parsed = serde_json::from_str::<Vec<String>>(&raw)
            .map(|v| v.into_iter().collect::<HashSet<String>>())
            .map_err(|e| format!("corrupt dropping_resources_json on ticket #{seq}: {e}"));
        out.insert(seq, parsed);
    }
    Ok(out)
}

/// Strip resources currently undergoing unlocked teardown (`resource_partial_releases`) from
/// allocations passed solely to `#876` handoff credit so no younger ticket can borrow/bypass
/// against a resource being partially released. Corrupt reservation rows fail closed by omitting
/// all keys for that ticket from handoff credit. Slot occupancy and `dead_fenced` continue to use
/// full `allocs` until Phase 2 commits.
fn strip_pending_drops_for_handoff<'a>(
    allocs: &'a HashMap<i64, HashMap<String, Vec<i64>>>,
    pending_drops: &PendingDropsMap,
) -> std::borrow::Cow<'a, HashMap<i64, HashMap<String, Vec<i64>>>> {
    if pending_drops.is_empty() {
        return std::borrow::Cow::Borrowed(allocs);
    }
    let mut out = HashMap::with_capacity(allocs.len());
    for (&tseq, res_map) in allocs {
        match pending_drops.get(&tseq) {
            None => {
                out.insert(tseq, res_map.clone());
            }
            Some(Ok(dropping)) => {
                let filtered: HashMap<String, Vec<i64>> = res_map
                    .iter()
                    .filter(|(r, _)| !dropping.contains(r.as_str()))
                    .map(|(r, s)| (r.clone(), s.clone()))
                    .collect();
                if !filtered.is_empty() {
                    out.insert(tseq, filtered);
                }
            }
            Some(Err(_)) => {
                // Corrupt reservation row: fail closed with zero handoff credit.
            }
        }
    }
    std::borrow::Cow::Owned(out)
}

/// Verify inside `BEGIN IMMEDIATE` (both Phase 1 and Phase 2 of `drop_ticket_locks_with_teardown`)
/// that dropping `dropped_locks` while retaining `remaining_locks` cannot break `#876` handoff
/// credit already consumed by active allocations on any kept resource.
fn check_partial_drop_handoff_credit_in_tx(
    ws: &Workspace,
    tx: &rusqlite::Transaction<'_>,
    seq: i64,
    now_allocs: &BTreeMap<String, Vec<i64>>,
    dropped_locks: &[String],
    remaining_locks: &[String],
) -> Result<()> {
    let held = load_tickets_by_state_in_tx(tx, "held")?;
    let queued = load_tickets_by_state_in_tx(tx, "queued")?;
    if queued.is_empty() {
        return Ok(());
    }
    let held_has_pool_count: HashSet<i64> = held
        .iter()
        .filter(|h| ticket_has_pool_count(&h.resources))
        .map(|h| h.seq)
        .collect();
    if held_has_pool_count.contains(&seq) {
        return Ok(());
    }
    let allocs = load_allocations_in_tx(tx)?;
    let drains = load_drains_in_tx(tx)?;
    let mut other_pending = load_partial_release_dropping_in_tx(tx)?;
    other_pending.remove(&seq);
    let dead_fenced = dead_fenced_resources(&held, &allocs);
    let drop_set: HashSet<&str> = dropped_locks.iter().map(String::as_str).collect();

    let mut before_map = strip_pending_drops_for_handoff(&allocs, &other_pending).into_owned();
    let seq_before: HashMap<String, Vec<i64>> = now_allocs
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    let seq_after: HashMap<String, Vec<i64>> = seq_before
        .iter()
        .filter(|(k, _)| !drop_set.contains(k.as_str()))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    before_map.insert(seq, seq_before);
    let mut after_map = before_map.clone();
    if seq_after.is_empty() {
        after_map.remove(&seq);
    } else {
        after_map.insert(seq, seq_after);
    }

    let before_refs: Vec<&HashMap<String, Vec<i64>>> = before_map
        .iter()
        .filter(|(tseq, _)| !held_has_pool_count.contains(tseq))
        .map(|(_, m)| m)
        .collect();
    let after_refs: Vec<&HashMap<String, Vec<i64>>> = after_map
        .iter()
        .filter(|(tseq, _)| !held_has_pool_count.contains(tseq))
        .map(|(_, m)| m)
        .collect();

    let mut used_by_res: HashMap<&str, usize> = HashMap::new();
    for res_map in allocs.values() {
        for (res, slots) in res_map {
            *used_by_res.entry(res.as_str()).or_insert(0) += slots.len();
        }
    }

    let feasible_queued: Vec<&ResourceTicket> = queued
        .iter()
        .filter(|t| {
            t.enclosing_gate_seq != Some(seq)
                && t.pool_allow_corrupt_reason.is_none()
                && check_ticket_feasibility(
                    ws,
                    &t.resources,
                    t.exclusive,
                    false,
                    &drains,
                    &dead_fenced,
                    &t.pool_allow,
                )
                .is_ok()
        })
        .collect();
    if feasible_queued.is_empty() {
        return Ok(());
    }

    for kept in remaining_locks {
        let waiters_on_kept: Vec<&ResourceTicket> = feasible_queued
            .iter()
            .copied()
            .filter(|t| {
                let (o_concrete, _) = ws.parse_ticket_tokens(&t.resources);
                if o_concrete.iter().any(|r| r == kept) {
                    return true;
                }
                t.exclusive
                    && o_concrete.iter().any(|r| {
                        ws.pool_for_member(r).is_some_and(|(_, pool)| {
                            pool.member_companions
                                .get(r)
                                .is_some_and(|comps| comps.iter().any(|c| c == kept))
                        })
                    })
            })
            .collect();
        // Exclude pure single-resource waiters strictly younger than every multi-resource waiter
        // on `kept`: they do not hold a reserved handoff slot ahead of an older multi-resource
        // waiter, so e.g. `[q10(build+export-mem), q11(build)]` with `free(build) == 1` still
        // permits dropping `export-mem` so `q10` immediately inherits slot 4.
        let Some(max_multi_seq) = waiters_on_kept
            .iter()
            .filter(|t| t.resources.len() > 1)
            .map(|t| t.seq)
            .max()
        else {
            continue;
        };
        let handoff_waiters: Vec<&ResourceTicket> = waiters_on_kept
            .into_iter()
            .filter(|t| t.resources.len() > 1 || t.seq < max_multi_seq)
            .collect();
        if handoff_waiters.is_empty() {
            continue;
        }
        let cap = ws.resource_capacity(kept);
        let used = used_by_res.get(kept.as_str()).copied().unwrap_or(0);
        let free = cap.saturating_sub(used);
        // Check every FIFO prefix up through the first exclusive waiter so a younger exclusive
        // multi-resource waiter cannot saturate both totals at `cap` and hide an earlier prefix
        // losing its #876 handoff credit (Review #6148 [IMPORTANT 1]).
        let mut violated: Option<(usize, usize, usize, i64)> = None;
        for end in 1..=handoff_waiters.len() {
            let prefix = &handoff_waiters[..end];
            let r_before =
                effective_reserved_slots_on_res(ws, kept, cap, prefix, &before_refs);
            let r_after =
                effective_reserved_slots_on_res(ws, kept, cap, prefix, &after_refs);
            if r_after > r_before && r_after > free {
                violated = Some((r_before, r_after, end, prefix[end - 1].seq));
                break;
            }
            if prefix[end - 1].exclusive {
                // Every longer prefix contains this exclusive waiter and saturates at `cap`.
                break;
            }
        }
        if let Some((r_before, r_after, prefix_len, upto_seq)) = violated {
            bail!(
                "refusing partial release of [{}] from ticket #{seq}: dropping [{}] while retaining [{}] would invalidate active #876 handoff credit on '{kept}' for FIFO prefix of length {prefix_len} through ticket #{upto_seq} (reserved slots would rise from {r_before} to {r_after} with only {free} free); release together or wait for a free '{kept}' slot",
                dropped_locks.join(", "),
                dropped_locks.join(", "),
                remaining_locks.join(", "),
            );
        }
    }
    Ok(())
}

fn expand_borrowed_tokens_for_overlap(
    ws: &Workspace,
    tokens: &[String],
    legacy_spark_members: &[&str],
) -> std::result::Result<HashSet<String>, String> {
    let parsed = ws.parse_ticket_tokens(tokens);
    if !parsed.1.is_empty() {
        return Err(format!("unresolved counted pool token(s) {:?}", parsed.1));
    }
    let mut out = HashSet::new();
    for r in parsed.0 {
        if r == "sparks" {
            for lm in legacy_spark_members {
                out.insert((*lm).to_string());
            }
        }
        out.insert(r);
    }
    Ok(out)
}

/// Re-parent any non-released nested pass-through children pointing at `releasing_seq`
/// to `releasing_seq`'s own `enclosing_gate_seq` before deleting `releasing_seq`'s allocations.
/// Only applies when `releasing_seq` itself is a pass-through borrower (no own allocations),
/// keeping `A -> P -> G` connected to live backing ticket `A` when intermediate `P` exits.
fn reparent_nested_children_raw(conn: &Connection, releasing_seq: i64) -> Result<()> {
    let parent_seq: Option<i64> = conn
        .query_row(
            "SELECT enclosing_gate_seq FROM resource_tickets WHERE seq = ?1",
            params![releasing_seq],
            |r| r.get(0),
        )
        .optional()?
        .flatten();
    let Some(parent_seq) = parent_seq else {
        return Ok(());
    };
    if parent_seq == releasing_seq {
        return Ok(());
    }
    let owns_allocs: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM resource_allocations WHERE ticket_seq = ?1)",
        params![releasing_seq],
        |r| r.get(0),
    )?;
    if owns_allocs {
        return Ok(());
    }
    conn.execute(
        "UPDATE resource_tickets
            SET enclosing_gate_seq = ?1
          WHERE enclosing_gate_seq = ?2
            AND state IN ('queued', 'held')",
        params![parent_seq, releasing_seq],
    )?;
    Ok(())
}

fn nested_borrower_overlap_hits(
    ws: &Workspace,
    child: &ResourceTicket,
    drop_expanded: &HashSet<String>,
    legacy_spark_members: &[&str],
) -> Option<Vec<String>> {
    let raw_tokens = child
        .granted_resources
        .as_deref()
        .filter(|g| !g.is_empty())
        .unwrap_or(&child.resources);
    if raw_tokens.is_empty() {
        // Fail closed on a held pass-through ticket with empty borrowed metadata.
        return Some(vec!["<unknown>".to_string()]);
    }
    match expand_borrowed_tokens_for_overlap(ws, raw_tokens, legacy_spark_members) {
        Ok(borrowed) => {
            let mut hits: Vec<String> = borrowed
                .into_iter()
                .filter(|r| drop_expanded.contains(r))
                .collect();
            if hits.is_empty() {
                None
            } else {
                ws.sort_concrete_resources(&mut hits);
                Some(hits)
            }
        }
        Err(_) => {
            // Fail closed when a held pass-through borrower has unexpanded pool tokens.
            let mut raw_list = raw_tokens.to_vec();
            ws.sort_concrete_resources(&mut raw_list);
            Some(raw_list)
        }
    }
}

/// Transitively locate all held nested pass-through borrowers rooted at `backing_seq` whose
/// borrowed resources overlap `drop_set` (cycle-safe over `enclosing_gate_seq`).
/// Traverses released intermediate pass-through rows as well as held rows, and fails closed if
/// a held pass-through borrower has a pruned/missing enclosing parent row (Review #6148 [BLOCKER 2]).
/// Borrowers with their own non-empty `resource_allocations` are independent leases and are not
/// treated as pass-through borrowers of `backing_seq`.
fn find_overlapping_nested_borrowers_in_tx(
    ws: &Workspace,
    tx: &rusqlite::Transaction<'_>,
    backing_seq: i64,
    drop_set: &BTreeSet<String>,
) -> Result<Vec<(i64, Vec<String>)>> {
    let held_tickets = load_tickets_by_state_in_tx(tx, "held")?;
    let allocs = load_allocations_in_tx(tx)?;
    let legacy_spark_members: Vec<&str> = ws
        .allocatable_pool("sparks")
        .filter(|p| !p.legacy_bare_members.is_empty())
        .map(|p| p.legacy_bare_members.iter().map(String::as_str).collect())
        .unwrap_or_else(|| vec!["ostrich", "dodo", "emu", "kiwi"]);

    let mut drop_expanded: HashSet<String> = drop_set.iter().cloned().collect();
    if drop_expanded.contains("sparks") {
        for lm in &legacy_spark_members {
            drop_expanded.insert((*lm).to_string());
        }
    }

    let held_by_seq: HashMap<i64, &ResourceTicket> =
        held_tickets.iter().map(|t| (t.seq, t)).collect();
    let mut children_by_gate: HashMap<i64, Vec<i64>> = HashMap::new();
    for t in &held_tickets {
        if let Some(gate_seq) = t.enclosing_gate_seq {
            children_by_gate.entry(gate_seq).or_default().push(t.seq);
        }
    }

    // Include non-held intermediate pass-through rows so an un-reparented released `P` in
    // `A -> P -> G` never disconnects held descendant `G` from backing ticket `A`.
    let mut non_held_seqs: HashSet<i64> = HashSet::new();
    {
        let mut stmt = tx.prepare(
            "SELECT seq, enclosing_gate_seq
               FROM resource_tickets
              WHERE enclosing_gate_seq IS NOT NULL AND state != 'held'",
        )?;
        for row in stmt.query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)))? {
            let (child_seq, gate_seq) = row?;
            non_held_seqs.insert(child_seq);
            children_by_gate.entry(gate_seq).or_default().push(child_seq);
        }
    }

    let mut visited: HashSet<i64> = HashSet::new();
    visited.insert(backing_seq);
    let mut stack: Vec<i64> = vec![backing_seq];
    let mut overlapping: Vec<(i64, Vec<String>)> = Vec::new();
    let mut reported: HashSet<i64> = HashSet::new();

    while let Some(cur_seq) = stack.pop() {
        let Some(children) = children_by_gate.get(&cur_seq) else {
            continue;
        };
        for &child_seq in children {
            if !visited.insert(child_seq) {
                continue;
            }
            if allocs.get(&child_seq).is_some_and(|m| !m.is_empty()) {
                // Child owns independent allocations; its subtree borrows from child, not backing_seq.
                continue;
            }
            if let Some(child) = held_by_seq.get(&child_seq) {
                if let Some(hits) =
                    nested_borrower_overlap_hits(ws, child, &drop_expanded, &legacy_spark_members)
                {
                    if reported.insert(child.seq) {
                        overlapping.push((child.seq, hits));
                    }
                }
            }
            stack.push(child_seq);
        }
    }

    // Fail closed if any held pass-through borrower points at a missing/pruned parent row.
    let mut parent_exists_cache: HashMap<i64, bool> = HashMap::new();
    for child in &held_tickets {
        if child.seq == backing_seq || reported.contains(&child.seq) {
            continue;
        }
        let Some(gate_seq) = child.enclosing_gate_seq else {
            continue;
        };
        if allocs.get(&child.seq).is_some_and(|m| !m.is_empty()) {
            continue;
        }
        if held_by_seq.contains_key(&gate_seq) || non_held_seqs.contains(&gate_seq) {
            continue;
        }
        let exists = if let Some(&cached) = parent_exists_cache.get(&gate_seq) {
            cached
        } else {
            let ex: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM resource_tickets WHERE seq = ?1)",
                params![gate_seq],
                |r| r.get(0),
            )?;
            parent_exists_cache.insert(gate_seq, ex);
            ex
        };
        if !exists {
            if let Some(hits) =
                nested_borrower_overlap_hits(ws, child, &drop_expanded, &legacy_spark_members)
            {
                if reported.insert(child.seq) {
                    overlapping.push((child.seq, hits));
                }
            }
        }
    }

    overlapping.sort_by_key(|(s, _)| *s);
    Ok(overlapping)
}

/// Narrow `release-build`-only distribution allowance (RFC #1719 §2.2, §6 Codex [IMPORTANT 1]):
/// When an enclosing ticket holds ONLY `["release-build"]` (zero hardware/build/export locks held),
/// allow an inner single-Spark `resource exec --locks <host>` (strictly 1 Spark target at a time)
/// to acquire its own lock through the normal FIFO queue, requiring full member capacity and all
/// `member_companions` at full capacity (`exclusive = true` for `cap > 1` or companion-bearing hosts).
fn is_release_build_single_spark_dist_request(
    ws: &Workspace,
    outer_concrete: &[String],
    backing_allocs: Option<&HashMap<String, Vec<i64>>>,
    parsed: &ParsedResourceRequest,
    exclusive: bool,
) -> bool {
    if outer_concrete.len() != 1 || outer_concrete[0] != "release-build" {
        return false;
    }
    let Some(backing) = backing_allocs else {
        return false;
    };
    if backing.len() != 1 || !backing.contains_key("release-build") {
        return false;
    }
    if parsed.has_pool_counts()
        || parsed.legacy_bare_aliases.iter().any(|a| a == "sparks")
        || parsed.concrete.is_empty()
    {
        return false;
    }
    let Some(pool) = ws.allocatable_pool("sparks") else {
        return false;
    };
    let mut target_members: BTreeSet<&str> = BTreeSet::new();
    for r in &parsed.concrete {
        match ws.pool_owning_resource(r) {
            Some(("sparks", _, member)) => {
                target_members.insert(member);
            }
            _ => return false,
        }
    }
    if target_members.len() != 1 {
        return false;
    }
    let target = *target_members.iter().next().expect("len == 1");
    // Require the Spark host member itself (reject companion-only e.g. `kakapo-gpu`).
    if !parsed.concrete.iter().any(|r| r == target) {
        return false;
    }
    let cap = ws.resource_capacity(target);
    let has_companions = pool
        .member_companions
        .get(target)
        .is_some_and(|cs| !cs.is_empty());
    // When `cap > 1` or companions exist, require `exclusive = true` so the allocator acquires
    // all `0..cap` slots AND all `member_companions` at full capacity atomically.
    if (cap > 1 || has_companions) && !exclusive {
        return false;
    }
    true
}

fn check_nesting_in_tx(
    ws: &Workspace,
    tx: &rusqlite::Transaction<'_>,
    parsed: &ParsedResourceRequest,
    exclusive: bool,
    pool_allow: &BTreeMap<String, Vec<String>>,
) -> Result<NestCheck> {
    let my_pid = std::process::id() as i64;
    let ancestors: HashSet<(i64, i64)> = ancestor_pids(my_pid).into_iter().collect();

    let held_tickets = load_tickets_by_state_in_tx(tx, "held")?;
    let allocs = load_allocations_in_tx(tx)?;
    let pending_drops = load_partial_release_dropping_in_tx(tx)?;
    let mut enclosing: Option<(i64, Vec<String>, Vec<String>)> = None;

    for t in &held_tickets {
        if !ancestors.contains(&(t.pid, t.pid_start_ticks)) {
            continue;
        }
        let backing = resolve_backing_ticket_and_allocations(t, &held_tickets, &allocs);
        let backing_allocs = backing.map(|(_, m)| m);
        let mut pending_set: HashSet<String> = HashSet::new();
        let mut chain_cur = t;
        let mut chain_visited = HashSet::new();
        loop {
            if !chain_visited.insert(chain_cur.seq) {
                return Ok(NestCheck::Refused(format!(
                    "refusing nested lock acquisition for {:?}: cycle detected in enclosing gate chain at ticket #{}",
                    parsed.canonical_tokens, chain_cur.seq
                )));
            }
            if let Some(entry) = pending_drops.get(&chain_cur.seq) {
                match entry {
                    Ok(set) => {
                        pending_set.extend(set.iter().cloned());
                    }
                    Err(parse_err) => {
                        return Ok(NestCheck::Refused(format!(
                            "refusing nested lock acquisition for {:?}: {parse_err}",
                            parsed.canonical_tokens
                        )));
                    }
                }
            }
            if backing.is_some_and(|(bt, _)| bt.seq == chain_cur.seq) {
                break;
            }
            let Some(next_seq) = chain_cur.enclosing_gate_seq else {
                break;
            };
            let Some(next_t) = held_tickets.iter().find(|h| h.seq == next_seq) else {
                break;
            };
            chain_cur = next_t;
        }
        let mut outer_concrete = outer_ticket_concrete_resources(t, &allocs);
        // For nested pass-through tickets (no allocations of their own), intersect with the
        // backing owning ticket's live allocations so dropped locks can never be smuggled.
        if t.enclosing_gate_seq.is_some()
            && allocs.get(&t.seq).is_none_or(HashMap::is_empty)
        {
            match backing_allocs {
                Some(b) => {
                    outer_concrete.retain(|r| b.contains_key(r.as_str()));
                }
                None => outer_concrete.clear(),
            }
        }
        // Exclude resources with an active pending partial release reservation on the backing
        // (or enclosing) ticket so new nested borrowers cannot attach during unlocked teardown.
        if !pending_set.is_empty() {
            outer_concrete.retain(|r| !pending_set.contains(r.as_str()));
        }
        if is_release_build_single_spark_dist_request(
            ws,
            &outer_concrete,
            backing_allocs,
            parsed,
            exclusive,
        ) {
            continue;
        }
        let outer_set: HashSet<&str> = outer_concrete.iter().map(String::as_str).collect();
        let outer_has_legacy_sparks = outer_set.contains("sparks");
        let legacy_spark_members: Vec<&str> = ws
            .allocatable_pool("sparks")
            .filter(|p| !p.legacy_bare_members.is_empty())
            .map(|p| p.legacy_bare_members.iter().map(String::as_str).collect())
            .unwrap_or_else(|| vec!["ostrich", "dodo", "emu", "kiwi"]);
        let outer_covers_legacy_sparks = !legacy_spark_members.is_empty()
            && legacy_spark_members.iter().all(|m| outer_set.contains(*m));

        let mut missing: Vec<String> = Vec::new();
        let mut extra_legacy_aliases: Vec<String> = Vec::new();
        let mut inherited: Vec<String> = Vec::new();
        for req in &parsed.concrete {
            if pending_set.contains(req.as_str()) {
                missing.push(req.clone());
                continue;
            }
            let covered_by_outer_legacy_sparks = outer_has_legacy_sparks
                && legacy_spark_members.iter().any(|m| *m == req.as_str())
                && !pending_set.contains(req.as_str())
                && !pending_set.contains("sparks");
            let old_sparks_covered_by_concrete =
                req == "sparks" && !outer_has_legacy_sparks && outer_covers_legacy_sparks;
            if !outer_set.contains(req.as_str())
                && !covered_by_outer_legacy_sparks
                && !old_sparks_covered_by_concrete
            {
                missing.push(req.clone());
            } else if old_sparks_covered_by_concrete {
                if !extra_legacy_aliases.iter().any(|a| a == "sparks") {
                    extra_legacy_aliases.push("sparks".to_string());
                }
                for m in &legacy_spark_members {
                    if !inherited.iter().any(|x| x == m) {
                        inherited.push((*m).to_string());
                    }
                }
            } else if !inherited.contains(req) {
                inherited.push(req.clone());
            }
        }

        let holder = describe_enclosing_ticket(tx, t);
        let bf_note = t
            .backfilled_ahead_of
            .map(|b| format!(" (backfilled ahead of ticket #{b})"))
            .unwrap_or_default();

        if !missing.is_empty() {
            if t.is_gate {
                return Ok(NestCheck::Refused(format!(
                    "refusing nested lock '{}' inside enclosing gate {} which only holds {:?}",
                    missing[0], holder, outer_concrete
                )));
            }
            return Ok(NestCheck::Refused(format!(
                "refusing nested lock acquisition for {:?}: this command already runs inside {holder}{bf_note}, which does not hold {:?}. \
                 A command inside a lease may only re-request locks that lease holds. Either start the outer command without --locks \
                 so the inner command takes its own locks, or put every lock it needs in the outer --locks",
                parsed.canonical_tokens, missing
            )));
        }

        // Check nested `<pool>:<k>` requests (`claude #8`, RFC #1719 §2.2):
        // - Refuse if inner asks for MORE or FEWER than outer holds.
        // - If `pool.exclusive_members == true`, require full capacity `0..cap` on every member.
        // - Require every `member_companion` to be present in `outer_set` at full capacity.
        for (pool_name, &k) in &parsed.pool_counts {
            let Some(pool) = ws.allocatable_pool(pool_name) else {
                return Ok(NestCheck::Refused(format!(
                    "refusing nested pool request '{pool_name}:{k}' inside {holder}: pool '{pool_name}' is not allocatable"
                )));
            };
            let outer_pool_members: Vec<String> = pool
                .members
                .iter()
                .filter(|m| {
                    !pending_set.contains(m.as_str())
                        && (outer_set.contains(m.as_str())
                            || (pool_name == "sparks"
                                && outer_has_legacy_sparks
                                && !pending_set.contains("sparks")
                                && legacy_spark_members.iter().any(|lm| *lm == m.as_str())))
                })
                .cloned()
                .collect();
            let outer_granted_count = outer_pool_members.len();
            let inner_pins = ticket_pinned_members_in_pool(&parsed.concrete, pool);
            let inner_total = inner_pins.len().saturating_add(k);
            if inner_total != outer_granted_count {
                return Ok(NestCheck::Refused(format!(
                    "refusing nested counted pool request '{pool_name}:{k}' (total {inner_total} with {} pin(s)) inside {holder}{bf_note} which holds {outer_granted_count} member(s) of pool '{pool_name}' ({:?}): nested '<pool>:k' must match the outer granted count exactly or pin explicit concrete member(s) from {:?}",
                    inner_pins.len(),
                    outer_pool_members,
                    outer_pool_members
                )));
            }
            for m in &outer_pool_members {
                if let Some(inner_allow) = pool_allow.get(pool_name) {
                    if !inner_allow.iter().any(|a| a == m) {
                        return Ok(NestCheck::Refused(format!(
                            "refusing nested pool request '{pool_name}:{k}' with --pool-allow {pool_name}={} inside {holder}{bf_note}: outer granted member '{m}' is outside allowed subset {:?}",
                            inner_allow.join(","),
                            inner_allow
                        )));
                    }
                }
                if let Some(ref reason) = t.pool_allow_corrupt_reason {
                    return Ok(NestCheck::Refused(format!(
                        "refusing nested pool request '{pool_name}:{k}' inside {holder}{bf_note}: {reason}"
                    )));
                }
                if let Some(outer_allow) = t.pool_allow.get(pool_name) {
                    if !outer_allow.iter().any(|a| a == m) {
                        return Ok(NestCheck::Refused(format!(
                            "refusing nested pool request '{pool_name}:{k}' inside {holder}{bf_note}: outer granted member '{m}' violates outer ticket's --pool-allow {pool_name}={}",
                            outer_allow.join(",")
                        )));
                    }
                }
                if let Some((bt, _)) = backing {
                    if bt.seq != t.seq {
                        if let Some(ref reason) = bt.pool_allow_corrupt_reason {
                            return Ok(NestCheck::Refused(format!(
                                "refusing nested pool request '{pool_name}:{k}' inside {holder}{bf_note}: backing ticket #{} {reason}",
                                bt.seq
                            )));
                        }
                        if let Some(backing_allow) = bt.pool_allow.get(pool_name) {
                            if !backing_allow.iter().any(|a| a == m) {
                                return Ok(NestCheck::Refused(format!(
                                    "refusing nested pool request '{pool_name}:{k}' inside {holder}{bf_note}: outer granted member '{m}' violates backing ticket #{} --pool-allow {pool_name}={}",
                                    bt.seq,
                                    backing_allow.join(",")
                                )));
                            }
                        }
                    }
                }
                let covered_by_legacy_sparks = pool_name == "sparks"
                    && outer_has_legacy_sparks
                    && legacy_spark_members.iter().any(|lm| *lm == m.as_str())
                    && !backing_allocs.is_some_and(|b| b.contains_key(m.as_str()));
                if pool.exclusive_members && !covered_by_legacy_sparks {
                    let cap = ws.resource_capacity(m);
                    let held_len = backing_allocs
                        .and_then(|b| b.get(m.as_str()))
                        .map(Vec::len)
                        .unwrap_or(0);
                    if held_len != cap {
                        return Ok(NestCheck::Refused(format!(
                            "refusing nested pool request '{pool_name}:{k}' inside {holder}{bf_note}: outer lease holds only {held_len}/{cap} slot(s) of exclusive pool member '{m}' (full member capacity required)"
                        )));
                    }
                }
                if !inherited.contains(m) {
                    inherited.push(m.clone());
                }
                if let Some(comps) = pool.member_companions.get(m) {
                    for c in comps {
                        if !outer_set.contains(c.as_str()) {
                            return Ok(NestCheck::Refused(format!(
                                "refusing nested pool request '{pool_name}:{k}' inside {holder}{bf_note}: outer lease is missing required companion '{c}' for pool member '{m}'"
                            )));
                        }
                        if !covered_by_legacy_sparks {
                            let c_cap = ws.resource_capacity(c);
                            let c_held = backing_allocs
                                .and_then(|b| b.get(c.as_str()))
                                .map(Vec::len)
                                .unwrap_or(0);
                            if c_held != c_cap {
                                return Ok(NestCheck::Refused(format!(
                                    "refusing nested pool request '{pool_name}:{k}' inside {holder}{bf_note}: outer lease holds only {c_held}/{c_cap} slot(s) of required companion '{c}' for pool member '{m}'"
                                )));
                            }
                        }
                        if !inherited.contains(c) {
                            inherited.push(c.clone());
                        }
                    }
                }
            }
        }

        // Enforce outer/backing `--pool-allow` on concrete nested requests targeting pool members.
        for req in &parsed.concrete {
            if let Some((pool_name, _)) = ws.pool_for_member(req) {
                if let Some(ref reason) = t.pool_allow_corrupt_reason {
                    return Ok(NestCheck::Refused(format!(
                        "refusing nested lock request '{req}' inside {holder}{bf_note}: {reason}"
                    )));
                }
                if let Some(outer_allow) = t.pool_allow.get(pool_name) {
                    if !outer_allow.iter().any(|a| a == req) {
                        return Ok(NestCheck::Refused(format!(
                            "refusing nested lock request '{req}' inside {holder}{bf_note}: member '{req}' violates outer ticket's --pool-allow {pool_name}={}",
                            outer_allow.join(",")
                        )));
                    }
                }
                if let Some((bt, _)) = backing {
                    if bt.seq != t.seq {
                        if let Some(ref reason) = bt.pool_allow_corrupt_reason {
                            return Ok(NestCheck::Refused(format!(
                                "refusing nested lock request '{req}' inside {holder}{bf_note}: backing ticket #{} {reason}",
                                bt.seq
                            )));
                        }
                        if let Some(backing_allow) = bt.pool_allow.get(pool_name) {
                            if !backing_allow.iter().any(|a| a == req) {
                                return Ok(NestCheck::Refused(format!(
                                    "refusing nested lock request '{req}' inside {holder}{bf_note}: member '{req}' violates backing ticket #{} --pool-allow {pool_name}={}",
                                    bt.seq,
                                    backing_allow.join(",")
                                )));
                            }
                        }
                    }
                }
            }
        }

        // Concrete `--exclusive` child requests targeting a pool member require full member
        // capacity and all `member_companions` at full capacity on the enclosing backing ticket
        // (even inside a non-exclusive `--gate` holding only 1/3 slots of a dual-use host).
        if exclusive {
            for req in &parsed.concrete {
                if let Some((pool_name, pool)) = ws.pool_for_member(req) {
                    let covered_by_legacy_sparks = pool_name == "sparks"
                        && outer_has_legacy_sparks
                        && !pending_set.contains("sparks")
                        && legacy_spark_members.iter().any(|lm| *lm == req.as_str())
                        && !backing_allocs.is_some_and(|b| b.contains_key(req.as_str()));
                    if !covered_by_legacy_sparks {
                        let cap = ws.resource_capacity(req);
                        let held_len = backing_allocs
                            .and_then(|b| b.get(req.as_str()))
                            .map(Vec::len)
                            .unwrap_or(0);
                        if held_len != cap {
                            return Ok(NestCheck::Refused(format!(
                                "refusing nested --exclusive lock request '{req}' inside {holder}{bf_note}: outer lease holds only {held_len}/{cap} slot(s) of pool member '{req}' (full member capacity required)"
                            )));
                        }
                    }
                    if let Some(comps) = pool.member_companions.get(req) {
                        for c in comps {
                            if pending_set.contains(c.as_str()) {
                                return Ok(NestCheck::Refused(format!(
                                    "refusing nested --exclusive lock request '{req}' inside {holder}{bf_note}: required companion '{c}' has a partial release in progress"
                                )));
                            }
                            if !outer_set.contains(c.as_str()) {
                                return Ok(NestCheck::Refused(format!(
                                    "refusing nested --exclusive lock request '{req}' inside {holder}{bf_note}: outer lease is missing required companion '{c}' for pool member '{req}'"
                                )));
                            }
                            if !covered_by_legacy_sparks {
                                let c_cap = ws.resource_capacity(c);
                                let c_held = backing_allocs
                                    .and_then(|b| b.get(c.as_str()))
                                    .map(Vec::len)
                                    .unwrap_or(0);
                                if c_held != c_cap {
                                    return Ok(NestCheck::Refused(format!(
                                        "refusing nested --exclusive lock request '{req}' inside {holder}{bf_note}: outer lease holds only {c_held}/{c_cap} slot(s) of required companion '{c}' for pool member '{req}'"
                                    )));
                                }
                            }
                            if !inherited.contains(c) {
                                inherited.push(c.clone());
                            }
                        }
                    }
                }
            }
        }

        if !t.is_gate && exclusive && !t.exclusive {
            return Ok(NestCheck::Refused(format!(
                "refusing nested --exclusive lock acquisition for {:?}: this command already runs inside {holder}{bf_note}, \
                 a shared (non-exclusive) lease. Either start the outer command without --locks so the inner command takes \
                 its own locks, or make the outer lease --exclusive",
                parsed.canonical_tokens
            )));
        }
        ws.sort_concrete_resources(&mut inherited);
        enclosing = Some((t.seq, inherited, extra_legacy_aliases));
    }

    Ok(match enclosing {
        Some((gate_seq, inherited_concrete, extra_legacy_aliases)) => NestCheck::Enclosed {
            gate_seq,
            inherited_concrete,
            extra_legacy_aliases,
        },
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
    acquire_ticket_with_options_deadline(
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
        false,
        false,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn acquire_ticket_with_options_deadline(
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
    wait_fenced: bool,
    allow_drained: bool,
) -> Result<std::result::Result<GrantInfo, i32>> {
    acquire_ticket_with_pool_options_deadline(
        ws,
        conn,
        locks,
        None,
        &[],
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
        wait_fenced,
        allow_drained,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn acquire_ticket_with_pool_options_deadline(
    ws: &Workspace,
    conn: &mut Connection,
    locks: &[String],
    prefer_raw: Option<&str>,
    pool_allow_raw: &[String],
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
    wait_fenced: bool,
    allow_drained: bool,
) -> Result<std::result::Result<GrantInfo, i32>> {
    let mut active_ws: std::borrow::Cow<'_, Workspace> = std::borrow::Cow::Borrowed(ws);
    let mut parsed = active_ws.parse_resource_request(locks)?;
    let pool_prefer = match prefer_raw {
        Some(raw) => parse_pool_prefer_arg(raw)?,
        None => Vec::new(),
    };
    let pool_allow = parse_pool_allow_args(pool_allow_raw)?;
    validate_pool_allow_for_request(active_ws.as_ref(), &parsed, &pool_allow)?;
    validate_pool_prefer_for_request(active_ws.as_ref(), &parsed, &pool_prefer, &pool_allow)?;
    if exclusive && parsed.has_pool_counts() {
        let pool_toks: Vec<String> = parsed
            .pool_counts
            .iter()
            .map(|(p, n)| format!("{p}:{n}"))
            .collect();
        bail!(
            "--exclusive cannot be combined with counted pool request(s) [{}]; pool allocations automatically acquire full members per pool config",
            pool_toks.join(", ")
        );
    }
    let mut canonical = parsed.canonical_tokens.clone();
    // Item #85 / Review #216 (I1): refuse multi-lock requests combining a pressure-checked
    // resource with any other lock BEFORE inserting any ticket row into SQLite.
    validate_pressure_lock_combination(active_ws.as_ref(), &canonical)?;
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

    // Enqueue atomically after checking nesting, mode fence, drains, and feasibility, retrying
    // transient SQLITE_BUSY/SQLITE_LOCKED (and `new_config + pools_active=0` during a live 3b
    // cutover) within `--wait` (`claude #4651 I1`).
    enum EnqueueTxOutcome {
        Enqueued {
            seq: i64,
            gate_seq: Option<i64>,
            inherited: Vec<String>,
            extra_legacy_aliases: Vec<String>,
            orphaned_fences: Vec<FenceAlertRecord>,
        },
        WaitForPoolModeEnable {
            orphaned_fences: Vec<FenceAlertRecord>,
        },
        ExitCode(i32),
    }

    let (seq, enclosing_gate_seq, inherited_concrete, effective_legacy_aliases) = {
        let mut enqueue_attempt: u32 = 0;
        let mut last_enqueue_busy_log: Option<Instant> = None;
        let mut last_pool_wait_log: Option<Instant> = None;
        loop {
            let sig = RECEIVED_SIGNAL.load(Ordering::SeqCst);
            if sig != 0 {
                return Ok(Err(128 + sig));
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if !single_shot && remaining.is_zero() {
                eprintln!(
                    "peerswarm resource: timed out after {}s enqueuing resource ticket for {:?}",
                    wait_secs, canonical
                );
                return Ok(Err(EXIT_WAIT_TIMEOUT));
            }
            let busy_cap = if single_shot {
                SINGLE_SHOT_BUSY_CAP
            } else {
                remaining
            };
            let res: Result<EnqueueTxOutcome> = {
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
                        return Ok(EnqueueTxOutcome::ExitCode(EXIT_WAIT_TIMEOUT));
                    }
                    let reap_out = reap_dead_in_tx(active_ws.as_ref(), &tx)?;
                    // Check nesting BEFORE the pool mode fence (`claude #4651 I1`): nested
                    // requests inside an already-held lease take zero new slots and pass cleanly
                    // across the live Step 3b config/DB transition.
                    let (gate_seq, inherited, extra_legacy_aliases) =
                        match check_nesting_in_tx(
                            active_ws.as_ref(),
                            &tx,
                            &parsed,
                            exclusive,
                            &pool_allow,
                        )? {
                            NestCheck::Clean => (None, Vec::new(), Vec::new()),
                            NestCheck::Enclosed {
                                gate_seq,
                                inherited_concrete,
                                extra_legacy_aliases,
                            } => (Some(gate_seq), inherited_concrete, extra_legacy_aliases),
                            NestCheck::Refused(msg) => {
                                eprintln!("peerswarm resource: {msg}");
                                return Ok(EnqueueTxOutcome::ExitCode(EXIT_NESTED_REFUSED));
                            }
                        };
                    if gate_seq.is_none() {
                        // Two-directional mode fence (`claude B`, `codex #4634`, `claude #4651 I1`)
                        // inside BEGIN IMMEDIATE: wait smoothly when new config encounters
                        // `pools_active=0` (without inserting a ticket!), fail closed immediately
                        // when stale old config encounters `pools_active=1`.
                        match check_pool_mode_fence_in_tx(
                            active_ws.as_ref(),
                            &tx,
                            &canonical,
                            &parsed.legacy_bare_aliases,
                        )? {
                            PoolModeFenceStatus::Ready => {}
                            PoolModeFenceStatus::WaitForEnable => {
                                tx.commit()?;
                                return Ok(EnqueueTxOutcome::WaitForPoolModeEnable {
                                    orphaned_fences: reap_out.orphaned_fences,
                                });
                            }
                        }
                        let drains = load_drains_in_tx(&tx)?;
                        let held = load_tickets_by_state_in_tx(&tx, "held")?;
                        let allocs = load_allocations_in_tx(&tx)?;
                        let dead_fenced = dead_fenced_resources(&held, &allocs);
                        if !allow_drained {
                            for res in &parsed.concrete {
                                if let Some(d) = drains.get(res) {
                                    bail!(
                                        "refused lock '{}': resource is drained ({}); pass --allow-drained for maintenance jobs",
                                        res,
                                        d.reason
                                    );
                                }
                                if let Some((pool_name, pool)) = active_ws.pool_for_member(res) {
                                    if parsed.pool_counts.contains_key(pool_name) || exclusive {
                                        if let Some(comps) = pool.member_companions.get(res) {
                                            for c in comps {
                                                if let Some(d) = drains.get(c) {
                                                    bail!(
                                                        "refused lock '{}': companion '{}' is drained ({}); pass --allow-drained for maintenance jobs",
                                                        res,
                                                        c,
                                                        d.reason
                                                    );
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                        if parsed.has_pool_counts() {
                            validate_pool_allow_structural_capacity(
                                active_ws.as_ref(),
                                &parsed,
                                &pool_allow,
                            )?;
                            if let Err(reason) = check_ticket_feasibility(
                                active_ws.as_ref(),
                                &canonical,
                                exclusive,
                                allow_drained,
                                &drains,
                                &dead_fenced,
                                &pool_allow,
                            ) {
                                if !wait_fenced {
                                    bail!(
                                        "refused infeasible pool request {:?}: {} (pass --wait-fenced to queue until undrained/unfenced)",
                                        canonical,
                                        reason
                                    );
                                }
                            }
                        }
                    }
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
                    // For nested pass-through tickets, persist concrete `inherited` resources so
                    // cross-mode nested acquisitions (e.g. old-config `sparks` inside concrete
                    // `ostrich..kiwi` or new-config `gpu:1` inside held `gpu0`) never trip
                    // SQLite's `BEFORE INSERT` mode triggers.
                    let persisted_tokens: &[String] =
                        if gate_seq.is_some() && !inherited.is_empty() {
                            &inherited
                        } else {
                            &canonical
                        };
                    let res_json = serde_json::to_string(persisted_tokens)?;
                    let pool_prefer_json: Option<String> = if pool_prefer.is_empty() {
                        None
                    } else {
                        Some(serde_json::to_string(&pool_prefer)?)
                    };
                    let pool_allow_json: Option<String> = if pool_allow.is_empty() {
                        None
                    } else {
                        Some(serde_json::to_string(&pool_allow)?)
                    };
                    tx.execute(
                        "INSERT INTO resource_tickets (
                            resources_json, exclusive, is_gate, state, pid, pid_start_ticks,
                            owner, command, max_run_secs, stop_grace_secs, enclosing_gate_seq,
                            job_id, task, branch, sha, created_at, no_backfill,
                            pool_prefer_json, pool_allow_json
                        ) VALUES (?1, ?2, ?3, 'queued', ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18)",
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
                            now_iso(),
                            if no_backfill { 1 } else { 0 },
                            pool_prefer_json,
                            pool_allow_json
                        ],
                    )?;
                    let seq = tx.last_insert_rowid();
                    if enforce_deadline.is_some_and(|dl| Instant::now() >= dl) {
                        eprintln!(
                            "peerswarm resource: timed out after {}s enqueuing resource ticket for {:?}",
                            wait_secs, canonical
                        );
                        return Ok(EnqueueTxOutcome::ExitCode(EXIT_WAIT_TIMEOUT));
                    }
                    tx.commit()?;
                    Ok(EnqueueTxOutcome::Enqueued {
                        seq,
                        gate_seq,
                        inherited,
                        extra_legacy_aliases,
                        orphaned_fences: reap_out.orphaned_fences,
                    })
                })()
            };
            match res {
                Ok(EnqueueTxOutcome::Enqueued {
                    seq,
                    gate_seq,
                    inherited,
                    extra_legacy_aliases,
                    orphaned_fences,
                }) => {
                    emit_orphaned_teardown_fence_alerts(active_ws.as_ref(), conn, &orphaned_fences);
                    let mut merged_aliases = parsed.legacy_bare_aliases.clone();
                    for a in extra_legacy_aliases {
                        if !merged_aliases.contains(&a) {
                            merged_aliases.push(a);
                        }
                    }
                    break (seq, gate_seq, inherited, merged_aliases);
                }
                Ok(EnqueueTxOutcome::WaitForPoolModeEnable { orphaned_fences }) => {
                    emit_orphaned_teardown_fence_alerts(active_ws.as_ref(), conn, &orphaned_fences);
                    let sig = RECEIVED_SIGNAL.load(Ordering::SeqCst);
                    if sig != 0 {
                        return Ok(Err(128 + sig));
                    }
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    if single_shot || remaining.is_zero() {
                        eprintln!(
                            "peerswarm resource: timed out after {}s waiting for pool mode enable (pools_active=0) for {:?}",
                            wait_secs, canonical
                        );
                        return Ok(Err(EXIT_WAIT_TIMEOUT));
                    }
                    let should_log = last_pool_wait_log
                        .map(|t| t.elapsed() >= BUSY_LOG_INTERVAL)
                        .unwrap_or(true);
                    if should_log {
                        last_pool_wait_log = Some(Instant::now());
                        eprintln!(
                            "peerswarm resource: waiting for pool mode enable (pools_active=0) before enqueuing {:?}",
                            canonical
                        );
                    }
                    // Poll read-only until either `schema_meta['pools_active']` flips to `'1'`
                    // (zero `BEGIN IMMEDIATE` write locks while waiting!) OR `peerswarm.toml` is
                    // reverted back to legacy mode on disk (`claude #4658`).
                    const POOL_WAIT_CONFIG_RELOAD_INTERVAL: Duration = Duration::from_millis(500);
                    let mut last_cfg_reload = Instant::now();
                    let mut reload_err_count: u32 = 0;
                    loop {
                        let sig = RECEIVED_SIGNAL.load(Ordering::SeqCst);
                        if sig != 0 {
                            return Ok(Err(128 + sig));
                        }
                        let rem = deadline.saturating_duration_since(Instant::now());
                        if rem.is_zero() {
                            eprintln!(
                                "peerswarm resource: timed out after {}s waiting for pool mode enable (pools_active=0) for {:?}",
                                wait_secs, canonical
                            );
                            return Ok(Err(EXIT_WAIT_TIMEOUT));
                        }
                        let sleep_dur = rem.min(Duration::from_millis(250));
                        if !sleep_dur.is_zero() {
                            sleep_interruptible(sleep_dur);
                        }
                        let sig = RECEIVED_SIGNAL.load(Ordering::SeqCst);
                        if sig != 0 {
                            return Ok(Err(128 + sig));
                        }
                        let rem_after = deadline.saturating_duration_since(Instant::now());
                        if rem_after.is_zero() {
                            eprintln!(
                                "peerswarm resource: timed out after {}s waiting for pool mode enable (pools_active=0) for {:?}",
                                wait_secs, canonical
                            );
                            return Ok(Err(EXIT_WAIT_TIMEOUT));
                        }
                        let active_check = {
                            let mut busy_guard =
                                crate::db::BusyTimeoutGuard::clamp(conn, rem_after);
                            db_pools_active(busy_guard.conn())
                        };
                        match active_check {
                            Ok(true) => break,
                            Ok(false) => {}
                            Err(err) if crate::db::is_sqlite_busy_or_locked(&err) => {}
                            Err(err) => return Err(err),
                        }
                        if last_cfg_reload.elapsed() >= POOL_WAIT_CONFIG_RELOAD_INTERVAL {
                            last_cfg_reload = Instant::now();
                            match Workspace::load_from_root_with_state_dir(
                                active_ws.repo_root.clone(),
                                Some(active_ws.state_dir.clone()),
                            ) {
                                Ok(reloaded_ws) => {
                                    reload_err_count = 0;
                                    if !reloaded_ws.config_pools_active() {
                                        let new_parsed =
                                            reloaded_ws.parse_resource_request(locks)?;
                                        validate_pool_allow_for_request(
                                            &reloaded_ws,
                                            &new_parsed,
                                            &pool_allow,
                                        )?;
                                        validate_pool_prefer_for_request(
                                            &reloaded_ws,
                                            &new_parsed,
                                            &pool_prefer,
                                            &pool_allow,
                                        )?;
                                        if exclusive && new_parsed.has_pool_counts() {
                                            let pool_toks: Vec<String> = new_parsed
                                                .pool_counts
                                                .iter()
                                                .map(|(p, n)| format!("{p}:{n}"))
                                                .collect();
                                            bail!(
                                                "--exclusive cannot be combined with counted pool request(s) [{}]; pool allocations automatically acquire full members per pool config",
                                                pool_toks.join(", ")
                                            );
                                        }
                                        validate_pressure_lock_combination(
                                            &reloaded_ws,
                                            &new_parsed.canonical_tokens,
                                        )?;
                                        eprintln!(
                                            "peerswarm resource: peerswarm.toml reverted to legacy mode while waiting for pool-mode enable; proceeding under reloaded config for {:?}",
                                            new_parsed.canonical_tokens
                                        );
                                        canonical = new_parsed.canonical_tokens.clone();
                                        parsed = new_parsed;
                                        active_ws = std::borrow::Cow::Owned(reloaded_ws);
                                        break;
                                    }
                                }
                                Err(err) => {
                                    reload_err_count = reload_err_count.saturating_add(1);
                                    if reload_err_count >= 3 {
                                        return Err(err.context(
                                            "failed reloading peerswarm.toml while waiting for pool-mode enable",
                                        ));
                                    }
                                    if reload_err_count == 1 {
                                        eprintln!(
                                            "peerswarm resource: warning: transient error reloading peerswarm.toml while waiting for pool-mode enable ({err:#}); will retry"
                                        );
                                    }
                                }
                            }
                        }
                    }
                    continue;
                }
                Ok(EnqueueTxOutcome::ExitCode(code)) => return Ok(Err(code)),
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
        && parsed.concrete.iter().any(|r| {
            active_ws
                .config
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
                can_ticket_grant_now_with_opts(
                    active_ws.as_ref(),
                    busy_guard.conn(),
                    seq,
                    &canonical,
                    &effective_legacy_aliases,
                    exclusive,
                    is_gate,
                    max_run_secs,
                    no_backfill,
                    stop_grace_secs,
                    allow_drained,
                    &gate_ancestors,
                    enclosing_gate_seq,
                )
            };
            let ready_for_grant = match ready_res {
                Ok((ready, orphaned_fences)) => {
                    poll_busy_attempt = 0;
                    emit_orphaned_teardown_fence_alerts(active_ws.as_ref(), conn, &orphaned_fences);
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
                    match check_resources_pressure(active_ws.as_ref(), &parsed.concrete, deadline) {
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
                try_grant_ticket_with_opts(
                    active_ws.as_ref(),
                    busy_guard.conn(),
                    seq,
                    &canonical,
                    &effective_legacy_aliases,
                    exclusive,
                    is_gate,
                    max_run_secs,
                    no_backfill,
                    stop_grace_secs,
                    allow_drained,
                    &gate_ancestors,
                    enclosing_gate_seq,
                    &inherited_concrete,
                    enforce_deadline,
                )
            };
            let attempt = match grant_res {
                Ok((grant, orphaned_fences)) => {
                    grant_busy_attempt = 0;
                    emit_orphaned_teardown_fence_alerts(active_ws.as_ref(), conn, &orphaned_fences);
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

fn ticket_is_queued_in_tx(conn: &Connection, seq: i64) -> Result<bool> {
    let state: Option<String> = conn
        .query_row(
            "SELECT state FROM resource_tickets WHERE seq = ?1",
            params![seq],
            |r| r.get(0),
        )
        .optional()?;
    Ok(state.as_deref() == Some("queued"))
}

fn ticket_is_canceled_local_hardware(
    ws: &Workspace,
    conn: &Connection,
    seq: i64,
    canonical: &[String],
) -> Result<bool> {
    let db_fail_closed = load_db_fail_closed_policy(conn);
    if !canonical
        .iter()
        .any(|r| resource_requires_fail_closed_teardown_with_policy(ws, &db_fail_closed, r))
    {
        return Ok(false);
    }
    let canceled = conn.query_row(
        "SELECT EXISTS(
            SELECT 1 FROM resource_tickets t JOIN jobs j ON j.id = t.job_id
            WHERE t.seq = ?1 AND (j.cancel_requested != 0 OR j.terminate_requested != 0)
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

/// Compute a sound, subset-monotone upper bound on the **additional** free slots of `res`
/// (`capacity = cap`) needed beyond currently-held co-resource slots so that every
/// simultaneously-unblockable subset of `waiters` can start without delay (#876, Review #3136).
///
/// - Any `--exclusive` waiter needs all `cap` slots of `res` by itself, reserving `cap`.
/// - Non-exclusive single-resource waiters (requesting only `res`) have no external concurrency
///   bottleneck and each reserve `1` slot (preserving strict FIFO order among pure `res` tickets).
/// - Non-exclusive multi-resource waiters requesting `res` plus one or more other resources
///   `other != res` are partitioned by their narrowest co-resource
///   `argmin_{other != res} (cap(other), other)` (a pure function of each ticket alone, which
///   guarantees strict subset monotonicity for `compute_blocking_deadlines`).
/// - Currently-held tickets in `held_allocs` that hold **both** `s_res > 0` slots of `res` and
///   `s_r > 0` slots of active bottleneck co-resource(s) `r` hand off their `s_res` slot(s) of
///   `res` atomically when they release `r`:
///   - When a holder satisfies `Σ_r s_r <= s_res` (the common case, e.g. a non-exclusive
///     `build+export-mem` holder with `s_build=1, s_export_mem=1`), keeping it running is provably
///     worst-case optimal, reducing group `r`'s effective cap by `s_r`.
///   - When a holder spans multiple active groups (`Σ_r s_r > s_res`, e.g. a running ticket
///     holding `build+export-mem+gpu0` while both `export-mem` and `gpu0` have active waiters),
///     evaluating `max_{F ⊆ H_branch} (Σ_r min(|G_r|, rem_cap_r(F)) - Σ_{h ∈ F} s_res(h))` avoids
///     double-crediting a single `res` slot across two co-resources that can unblock together.
/// - The total is clamped to `cap.max(1)`: since `free_count <= cap` and any request needs at
///   least `1` slot, every value `>= cap` identically forbids unreserved surplus grants.
///
/// Proof of zero delay and monotonicity:
/// 1. For any release subset `F ⊆ H` of currently-held tickets, group `G_r` can run at most
///    `u_r(F) = min(|G_r|, cap(r) - Σ_{h ∈ H \ F} s_r(h))` waiters while `F` frees `Σ_{h ∈ F}
///    s_res(h)` slots of `res`, so the net additional `res` slots needed from today's `free(res)`
///    is at most `|single| + max_F (Σ_r u_r(F) - Σ_{h ∈ F} s_res(h))`.
/// 2. Subset monotonicity in `waiters`: each ticket's bottleneck `r` is independent of `waiters`,
///    so `S1 ⊆ S2 => |G_r(S1)| <= |G_r(S2)|` and every `F`-term increases monotonically.
/// 3. Time monotonicity in `held_allocs`: removing a finished holder `h*` increases `free_at(t)`
///    by `s_res(h*)` and increases the max over `F` by at most `s_res(h*)`, so `free_at(t) -
///    reserved(t)` is monotonically non-decreasing as held leases complete.
fn effective_reserved_slots_on_res(
    ws: &Workspace,
    res: &str,
    cap: usize,
    waiters: &[&ResourceTicket],
    held_allocs: &[&HashMap<String, Vec<i64>>],
) -> usize {
    effective_reservation_on_res(ws, res, cap, waiters, held_allocs).0
}

/// Same co-resource-bounded calculation as `effective_reserved_slots_on_res`, additionally
/// returning the subset of `waiters` that actually contend for today's free slots of `res`.
///
/// Any non-exclusive multi-resource waiter whose narrowest co-resource `r` is already 100%
/// covered by running `H_single` holders (`base_caps[r] == 0`, each holding `>= s_r` slots of
/// `res`) can never need one of today's free `res` slots (every release of `r` atomically frees a
/// `res` slot alongside it, and `drop_ticket_locks_with_teardown` refuses partial drops that
/// would raise reserved slots on a kept resource above its free capacity while stripping pending
/// drops from `active_held_allocs`), so it cannot be delayed by a backfill on `res` and is
/// excluded from `contending_seqs` (#876 Review #3136).
fn effective_reservation_on_res(
    ws: &Workspace,
    res: &str,
    cap: usize,
    waiters: &[&ResourceTicket],
    held_allocs: &[&HashMap<String, Vec<i64>>],
) -> (usize, HashSet<i64>) {
    if waiters.is_empty() {
        return (0, HashSet::new());
    }
    let eff_cap = cap.max(1);
    if waiters.iter().any(|t| t.exclusive) {
        return (eff_cap, waiters.iter().map(|t| t.seq).collect());
    }
    let mut single_count: usize = 0;
    let mut contending_seqs: HashSet<i64> = HashSet::new();
    let mut by_bottleneck: BTreeMap<&str, (usize, Vec<i64>)> = BTreeMap::new();
    for t in waiters {
        // Fix F (`claude #3/#F`): skip `#876` bottleneck grouping & handoff credit across ALL
        // locks of any ticket containing a `<pool>:N` spec so `resource_capacity("sparks:1")`
        // cannot distort reservations on other resources like `build`.
        if ticket_has_pool_count(&t.resources) {
            single_count = single_count.saturating_add(1);
            contending_seqs.insert(t.seq);
            continue;
        }
        let bottleneck = t
            .resources
            .iter()
            .filter(|r| r.as_str() != res)
            .map(|r| (ws.resource_capacity(r).max(1), r.as_str()))
            .min();
        match bottleneck {
            None => {
                single_count = single_count.saturating_add(1);
                contending_seqs.insert(t.seq);
            }
            Some((other_cap, other_name)) => {
                let entry = by_bottleneck
                    .entry(other_name)
                    .or_insert_with(|| (other_cap, Vec::new()));
                entry.1.push(t.seq);
            }
        }
    }
    if by_bottleneck.is_empty() {
        return (single_count.min(eff_cap), contending_seqs);
    }

    let groups: Vec<(&str, usize, Vec<i64>)> = by_bottleneck
        .into_iter()
        .map(|(name, (other_cap, seqs))| (name, other_cap, seqs))
        .collect();
    let mut base_caps: Vec<usize> = groups.iter().map(|&(_, c, _)| c).collect();
    let mut branch_holders: Vec<(usize, Vec<(usize, usize)>)> = Vec::new();

    for res_map in held_allocs {
        let s_res = res_map.get(res).map(Vec::len).unwrap_or(0);
        if s_res == 0 {
            continue;
        }
        let mut active_hits: Vec<(usize, usize)> = Vec::new();
        let mut hit_sum: usize = 0;
        for (gi, (g_name, _, _)) in groups.iter().enumerate() {
            let s_r = res_map.get(*g_name).map(Vec::len).unwrap_or(0);
            if s_r > 0 {
                active_hits.push((gi, s_r));
                hit_sum = hit_sum.saturating_add(s_r);
            }
        }
        if active_hits.is_empty() {
            continue;
        }
        if hit_sum <= s_res {
            for (gi, s_r) in active_hits {
                base_caps[gi] = base_caps[gi].saturating_sub(s_r);
            }
        } else {
            branch_holders.push((s_res, active_hits));
        }
    }

    for (gi, (_, _, seqs)) in groups.iter().enumerate() {
        if base_caps[gi] > 0 {
            contending_seqs.extend(seqs.iter().copied());
        }
    }
    // If any contending waiter `first` sits ahead of a co-held waiter `t` (`t.seq > first`),
    // borrowing `first`'s reserved slot via backfill creates a debt ahead of `t` that would
    // capture `t`'s co-holder's freed slot if that co-holder exits early (Trial 79). Conversely,
    // a co-held waiter `t` ahead of ALL contending waiters (`t.seq < first`) has zero contending
    // debt ahead of it and always inherits its own co-holder's freed slot immediately (Trial 345).
    if let Some(min_contending_seq) = contending_seqs.iter().copied().min() {
        for t in waiters {
            if t.seq > min_contending_seq {
                contending_seqs.insert(t.seq);
            }
        }
    }

    let multi_reserved: usize = if branch_holders.is_empty() {
        groups
            .iter()
            .enumerate()
            .map(|(gi, (_, _, seqs))| seqs.len().min(base_caps[gi]))
            .fold(0usize, usize::saturating_add)
    } else if branch_holders.len() <= 12 {
        let mut best: usize = 0;
        let total_masks = 1usize << branch_holders.len();
        for mask in 0..total_masks {
            let mut rem_caps = base_caps.clone();
            let mut freed_res: usize = 0;
            for (bi, (s_res, hits)) in branch_holders.iter().enumerate() {
                if (mask & (1 << bi)) != 0 {
                    freed_res = freed_res.saturating_add(*s_res);
                } else {
                    for &(gi, s_r) in hits {
                        rem_caps[gi] = rem_caps[gi].saturating_sub(s_r);
                    }
                }
            }
            let demand: usize = groups
                .iter()
                .enumerate()
                .map(|(gi, (_, _, seqs))| seqs.len().min(rem_caps[gi]))
                .fold(0usize, usize::saturating_add);
            best = best.max(demand.saturating_sub(freed_res));
        }
        best
    } else {
        // Sound polynomial fallback for huge custom configs with >12 concurrent multi-group holders.
        let mut caps = base_caps;
        for (s_res, hits) in branch_holders {
            let mut rem = s_res;
            for (gi, s_r) in hits {
                if rem == 0 {
                    break;
                }
                let take = rem.min(s_r).min(caps[gi]);
                caps[gi] = caps[gi].saturating_sub(take);
                rem -= take;
            }
        }
        groups
            .iter()
            .enumerate()
            .map(|(gi, (_, _, seqs))| seqs.len().min(caps[gi]))
            .fold(0usize, usize::saturating_add)
    };

    (single_count.saturating_add(multi_reserved).min(eff_cap), contending_seqs)
}

/// Evaluate whether `seq` can be granted right now given a consistent snapshot of `held`,
/// `queued`, `allocs`, and `drains`. Returns `Some((chosen_slots, backfilled_ahead_of, release_by))`
/// if grantable, or `None` if blocked by infeasibility, active allocations, or older FIFO waiters.
#[allow(clippy::too_many_arguments)]
#[cfg(test)]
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
    allow_drained: bool,
    gate_ancestors: &HashSet<i64>,
    held: &[ResourceTicket],
    queued: &[ResourceTicket],
    allocs: &HashMap<i64, HashMap<String, Vec<i64>>>,
    drains: &BTreeMap<String, ResourceDrain>,
) -> Option<(BTreeMap<String, Vec<i64>>, Option<i64>, Option<f64>)> {
    let empty_pending = HashMap::new();
    let empty_allow = BTreeMap::new();
    evaluate_grant_eligibility_with_pending(
        ws,
        seq,
        canonical,
        exclusive,
        is_gate,
        max_run_secs,
        no_backfill,
        stop_grace_secs,
        allow_drained,
        gate_ancestors,
        held,
        queued,
        allocs,
        drains,
        &empty_pending,
        &[],
        &empty_allow,
    )
}

#[allow(clippy::too_many_arguments)]
fn evaluate_grant_eligibility_with_pending(
    ws: &Workspace,
    seq: i64,
    canonical: &[String],
    exclusive: bool,
    is_gate: bool,
    max_run_secs: Option<u64>,
    no_backfill: bool,
    stop_grace_secs: u64,
    allow_drained: bool,
    gate_ancestors: &HashSet<i64>,
    held: &[ResourceTicket],
    queued: &[ResourceTicket],
    allocs: &HashMap<i64, HashMap<String, Vec<i64>>>,
    drains: &BTreeMap<String, ResourceDrain>,
    pending_drops: &PendingDropsMap,
    k_pool_prefer: &[String],
    k_pool_allow: &BTreeMap<String, Vec<String>>,
) -> Option<(BTreeMap<String, Vec<i64>>, Option<i64>, Option<f64>)> {
    evaluate_grant_eligibility_core(
        ws,
        seq,
        canonical,
        exclusive,
        is_gate,
        max_run_secs,
        no_backfill,
        stop_grace_secs,
        allow_drained,
        gate_ancestors,
        held,
        queued,
        allocs,
        drains,
        pending_drops,
        k_pool_prefer,
        k_pool_allow,
        now_epoch(),
        true,
    )
}

#[cfg(test)]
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
    let empty_drains = BTreeMap::new();
    let empty_pending = HashMap::new();
    let empty_allow = BTreeMap::new();
    evaluate_grant_eligibility_core(
        ws,
        seq,
        canonical,
        exclusive,
        is_gate,
        max_run_secs,
        no_backfill,
        stop_grace_secs,
        false,
        gate_ancestors,
        held,
        queued,
        allocs,
        &empty_drains,
        &empty_pending,
        &[],
        &empty_allow,
        now_ep,
        true,
    )
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
fn evaluate_grant_eligibility_with_drains_at(
    ws: &Workspace,
    seq: i64,
    canonical: &[String],
    exclusive: bool,
    is_gate: bool,
    max_run_secs: Option<u64>,
    no_backfill: bool,
    stop_grace_secs: u64,
    allow_drained: bool,
    gate_ancestors: &HashSet<i64>,
    held: &[ResourceTicket],
    queued: &[ResourceTicket],
    allocs: &HashMap<i64, HashMap<String, Vec<i64>>>,
    drains: &BTreeMap<String, ResourceDrain>,
    now_ep: f64,
) -> Option<(BTreeMap<String, Vec<i64>>, Option<i64>, Option<f64>)> {
    let empty_pending = HashMap::new();
    let empty_allow = BTreeMap::new();
    evaluate_grant_eligibility_core(
        ws,
        seq,
        canonical,
        exclusive,
        is_gate,
        max_run_secs,
        no_backfill,
        stop_grace_secs,
        allow_drained,
        gate_ancestors,
        held,
        queued,
        allocs,
        drains,
        &empty_pending,
        &[],
        &empty_allow,
        now_ep,
        true,
    )
}

/// Result of analyzing older feasible waiters on pool `pool_name` against a candidate `K`.
struct PoolOlderContention<'a> {
    pool_name: &'a str,
    /// Older waiters that actively contend with `K` on `pool_name`:
    /// `(ticket, pinned_members, counted_demand)`.
    contending: Vec<(&'a ResourceTicket, BTreeSet<String>, usize)>,
    /// Hard-reserved pins (`T_K ∩ P_older_hard != ∅` fails surplus).
    p_older_hard: BTreeSet<String>,
    /// Soft-reserved pins from non-counted older concrete pins:
    /// - when `k_pool_count == 0` and at least one counted older waiter is active: these reduce
    ///   `F_all(P) \ T_K \ P_older` so a younger concrete pin (e.g. `gpu1`) cannot consume the
    ///   last free GPU needed alongside an older concrete pin (`gpu0`) + older pool count
    ///   (`gpu:1`), without falsely triggering `touches_older_pin` on shared `cap > 1` build
    ///   slots (handled by concrete Part B);
    /// - when `k_pool_count > 0` and an older concrete pin waiter `O` is disjoint from `T_K` and
    ///   unaffected by `K` on `pool_name` (either `O` itself has no active older pool waiters on
    ///   `pool_name`, or `O`'s surplus against its own older pool waiters still holds after `K`
    ///   takes `T_K`): `O`'s pins stay in `p_older_hard` (reserving them out of `F_all(P)`) and
    ///   `O` stays in `active_overlapping_older_seqs` for `#876`, without falsely injecting `O`'s
    ///   `W(O)` into `contending_older` (Item #1799).
    soft_pin_waiters: Vec<(&'a ResourceTicket, BTreeSet<String>)>,
}

/// Unit-demand specification for bipartite matching over eligible pool members.
/// Each entry expands to `count` indistinguishable unit demands, each eligible to match any
/// available member `m` where `!pins.contains(m)` and `allow` (when `Some`) includes `m`.
struct PoolDemand<'a> {
    pins: &'a BTreeSet<String>,
    allow: Option<&'a [String]>,
    count: usize,
}

/// Compute the maximum number of unit pool demands simultaneously satisfiable by distinct
/// members in `available_members` using Kuhn's augmenting-path bipartite matching.
fn max_older_pool_demand_served(
    available_members: &[&str],
    demands: &[PoolDemand<'_>],
) -> usize {
    if available_members.is_empty() || demands.is_empty() {
        return 0;
    }
    let m_len = available_members.len();
    let mut adj: Vec<Vec<usize>> = Vec::new();
    for d in demands {
        if d.count == 0 {
            continue;
        }
        let edges: Vec<usize> = available_members
            .iter()
            .enumerate()
            .filter_map(|(j, &member)| {
                let not_pinned = !d.pins.contains(member);
                let allowed = d.allow.is_none_or(|a| a.iter().any(|x| x == member));
                (not_pinned && allowed).then_some(j)
            })
            .collect();
        if edges.is_empty() {
            continue;
        }
        // A single demand group can never match more distinct members than its edge count.
        let capped = d.count.min(edges.len());
        for _ in 0..capped {
            adj.push(edges.clone());
        }
    }
    if adj.is_empty() {
        return 0;
    }
    let mut match_member: Vec<Option<usize>> = vec![None; m_len];
    let mut matched = 0usize;

    fn try_augment(
        u: usize,
        adj: &[Vec<usize>],
        match_member: &mut [Option<usize>],
        seen: &mut [bool],
    ) -> bool {
        for &j in &adj[u] {
            if seen[j] {
                continue;
            }
            seen[j] = true;
            if match_member[j].is_none_or(|other| try_augment(other, adj, match_member, seen)) {
                match_member[j] = Some(u);
                return true;
            }
        }
        false
    }

    let mut seen = vec![false; m_len];
    for u in 0..adj.len() {
        seen.fill(false);
        if try_augment(u, &adj, &mut match_member, &mut seen) {
            matched += 1;
            if matched == m_len {
                break;
            }
        }
    }
    matched
}

/// Select `count` members from `candidates` (ordered by `(is_pinned_by_older, pref_rank, idx)`),
/// choosing the lexicographically earliest `count`-subset whose removal leaves
/// `max_older_pool_demand_served` at its pre-pick maximum (`target_m`).
/// Falls back to the first `count` candidates if no subset preserves `target_m` (or if the bounded
/// DFS search budget is exceeded), letting `allows_surplus` decide backfill normally.
fn pick_pool_members_preserving_matching<'a>(
    candidates: &[&'a str],
    count: usize,
    avail_before: &[&str],
    demands: &[PoolDemand<'_>],
) -> Vec<&'a str> {
    if count == 0 || candidates.len() <= count || demands.is_empty() {
        return candidates.iter().copied().take(count).collect();
    }
    let target_m = max_older_pool_demand_served(avail_before, demands);
    if target_m == 0 {
        return candidates.iter().copied().take(count).collect();
    }

    let first_pick: Vec<&'a str> = candidates.iter().copied().take(count).collect();
    let avail_first: Vec<&str> = avail_before
        .iter()
        .copied()
        .filter(|m| !first_pick.contains(m))
        .collect();
    if max_older_pool_demand_served(&avail_first, demands) >= target_m {
        return first_pick;
    }

    const MAX_DFS_VISITS: usize = 256;
    let mut chosen: Vec<&'a str> = Vec::with_capacity(count);
    let mut visits = 0usize;

    #[allow(clippy::too_many_arguments)]
    fn dfs<'a>(
        start: usize,
        need: usize,
        candidates: &[&'a str],
        avail_before: &[&str],
        demands: &[PoolDemand<'_>],
        target_m: usize,
        chosen: &mut Vec<&'a str>,
        visits: &mut usize,
    ) -> bool {
        if need == 0 {
            return true;
        }
        if candidates.len() - start < need {
            return false;
        }
        for idx in start..=(candidates.len() - need) {
            if *visits >= MAX_DFS_VISITS {
                return false;
            }
            *visits += 1;
            chosen.push(candidates[idx]);
            let avail_partial: Vec<&str> = avail_before
                .iter()
                .copied()
                .filter(|m| !chosen.contains(m))
                .collect();
            if max_older_pool_demand_served(&avail_partial, demands) >= target_m
                && dfs(
                    idx + 1,
                    need - 1,
                    candidates,
                    avail_before,
                    demands,
                    target_m,
                    chosen,
                    visits,
                )
            {
                return true;
            }
            chosen.pop();
        }
        false
    }

    if dfs(
        0,
        count,
        candidates,
        avail_before,
        demands,
        target_m,
        &mut chosen,
        &mut visits,
    ) {
        chosen
    } else {
        first_pick
    }
}

/// Check whether ticket `t` (with counted demand `n_t`, concrete pins `pinned_t`, touched pool
/// members `touched_t`, and optional allowlist `t_allow`) can coexist with active older waiters
/// `ahead` at a candidate time when `free_at` lists the completely free eligible pool members.
///
/// Uses the exact same bipartite-matching rule as `PoolOlderContention::allows_surplus`:
/// - When `n_t > 0`: there exist `n_t` distinct free allowed members for `t` without reducing the
///   maximum number of `ahead` demands matched on `avail` iff
///   `M(avail, ahead + [t]) >= M(avail, ahead) + n_t`.
/// - When `n_t == 0` (concrete pin or dual-use build seed): `t` touches no hard-pinned member, and
///   removing `touched_t` (with partly-used eligible members in `touched_t` included in `before`)
///   does not reduce `M(before, ahead)`.
#[allow(clippy::too_many_arguments)]
fn pool_surplus_ok_at_time(
    elig_names: &[String],
    free_at: &[&str],
    ahead: &[&(&ResourceTicket, BTreeSet<String>, usize, f64, bool)],
    pool_name: &str,
    n_t: usize,
    pinned_t: &BTreeSet<String>,
    touched_t: &BTreeSet<String>,
    t_allow: Option<&[String]>,
    check_pins_ready: bool,
) -> bool {
    let mut p_ahead_hard: BTreeSet<&str> = BTreeSet::new();
    let mut p_ahead_all: BTreeSet<&str> = BTreeSet::new();
    let mut ahead_demands: Vec<PoolDemand<'_>> = Vec::new();
    for &(prev, pins, pn, _, is_soft) in ahead {
        for pm in pins {
            p_ahead_all.insert(pm.as_str());
            if !*is_soft {
                p_ahead_hard.insert(pm.as_str());
            }
        }
        if *pn > 0 {
            ahead_demands.push(PoolDemand {
                pins,
                allow: prev.pool_allow.get(pool_name).map(Vec::as_slice),
                count: *pn,
            });
        }
    }
    if n_t > 0 {
        let pins_ok = pinned_t.iter().all(|pm| {
            (!check_pins_ready || free_at.contains(&pm.as_str()))
                && !p_ahead_hard.contains(pm.as_str())
        });
        if !pins_ok {
            return false;
        }
        let avail: Vec<&str> = free_at
            .iter()
            .copied()
            .filter(|m| !pinned_t.contains(*m) && !p_ahead_all.contains(m))
            .collect();
        let m_ahead = max_older_pool_demand_served(&avail, &ahead_demands);
        ahead_demands.push(PoolDemand {
            pins: pinned_t,
            allow: t_allow,
            count: n_t,
        });
        let m_joint = max_older_pool_demand_served(&avail, &ahead_demands);
        m_joint >= m_ahead.saturating_add(n_t)
    } else {
        if touched_t.iter().any(|m| p_ahead_hard.contains(m.as_str())) {
            return false;
        }
        let free_set: HashSet<&str> = free_at.iter().copied().collect();
        let mut avail_before: Vec<&str> = Vec::new();
        let mut avail_after: Vec<&str> = Vec::new();
        for m in elig_names {
            let ms = m.as_str();
            let is_touched = touched_t.contains(ms);
            if p_ahead_all.contains(ms) && !is_touched {
                continue;
            }
            let is_free = free_set.contains(ms);
            if is_free {
                avail_before.push(ms);
                if !is_touched {
                    avail_after.push(ms);
                }
            } else if is_touched {
                avail_before.push(ms);
            }
        }
        let before = max_older_pool_demand_served(&avail_before, &ahead_demands);
        let after = max_older_pool_demand_served(&avail_after, &ahead_demands);
        after >= before
    }
}

/// Outcome of searching for a single shared pool allocation `T_t` satisfying all blocking
/// concrete-pin predecessor surplus constraints simultaneously.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SharedSubsetSearch {
    /// Found a valid shared allocation (or no blocking constraints exist).
    Found,
    /// Exhaustively proved that no shared allocation exists.
    ExhaustedNone,
    /// DFS visit budget was exhausted before finding a valid subset or completing the search.
    BudgetExceeded,
}

const SHARED_SUBSET_MAX_DFS_VISITS: usize = 4096;

/// Search for any `need`-subset of `cands` satisfying every constraint index listed in each
/// candidate's `affected` slice, pruning immediately whenever a partial subset violates a newly
/// touched constraint (exact by transversal-matroid downward closure).
///
/// Never collapses visit-budget exhaustion into `SharedSubsetSearch::ExhaustedNone`: if any
/// branch hits `max_visits` without finding a valid subset, propagates
/// `SharedSubsetSearch::BudgetExceeded`.
fn find_shared_subset_with_budget<'a, F>(
    cands: &[(&'a str, Vec<usize>)],
    need: usize,
    max_visits: usize,
    constraint_ok: &F,
) -> SharedSubsetSearch
where
    F: Fn(usize, &[&str]) -> bool,
{
    if need == 0 {
        return SharedSubsetSearch::Found;
    }
    if cands.len() < need {
        return SharedSubsetSearch::ExhaustedNone;
    }
    let mut chosen: Vec<&str> = Vec::with_capacity(need);
    let mut visits = 0usize;

    fn dfs<'a, F>(
        start: usize,
        rem: usize,
        cands: &[(&'a str, Vec<usize>)],
        chosen: &mut Vec<&'a str>,
        visits: &mut usize,
        max_visits: usize,
        constraint_ok: &F,
    ) -> SharedSubsetSearch
    where
        F: Fn(usize, &[&str]) -> bool,
    {
        if rem == 0 {
            return SharedSubsetSearch::Found;
        }
        if cands.len() - start < rem {
            return SharedSubsetSearch::ExhaustedNone;
        }
        for idx in start..=(cands.len() - rem) {
            if *visits >= max_visits {
                return SharedSubsetSearch::BudgetExceeded;
            }
            *visits += 1;
            let (m, ref affected) = cands[idx];
            chosen.push(m);
            let ok = affected.iter().all(|&ci| constraint_ok(ci, chosen));
            if ok {
                match dfs(
                    idx + 1,
                    rem - 1,
                    cands,
                    chosen,
                    visits,
                    max_visits,
                    constraint_ok,
                ) {
                    SharedSubsetSearch::Found => return SharedSubsetSearch::Found,
                    SharedSubsetSearch::BudgetExceeded => {
                        chosen.pop();
                        return SharedSubsetSearch::BudgetExceeded;
                    }
                    SharedSubsetSearch::ExhaustedNone => {}
                }
            }
            chosen.pop();
        }
        SharedSubsetSearch::ExhaustedNone
    }

    dfs(
        0,
        need,
        cands,
        &mut chosen,
        &mut visits,
        max_visits,
        constraint_ok,
    )
}

/// Check whether a counted pool ticket `t` (`n_t > 0`, explicit pins `pinned_t`, preferences
/// `t_prefer`, optional allowlist `t_allow`) attempting a backfill shortcut at `cand_t` with
/// duration `dur` clears every active older pool predecessor in `ahead` when
/// `pool_surplus_ok_at_time` returned `false`.
///
/// Matches `evaluate_grant_eligibility_core` + `active_older_pool_waiters_for_with_used`:
/// - Every active counted predecessor (`pn > 0`) must satisfy `cand_t + dur <= starts[prev]`.
/// - All active concrete-pin predecessors `O` (`pn == 0`) with `cand_t + dur > starts[O]` forbid
///   `t` from touching their pinned members (`forbidden_pins`), and there must exist **one single
///   shared allocation `T_t`** of `n_t` distinct members from `free_at \ pinned_t \ forbidden_pins`
///   allowed by `t_allow` whose simultaneous removal (alongside `pinned_t`) preserves every such
///   predecessor's `allows_surplus` condition against its own active older pool waiters at `cand_t`.
///
/// Returns a 3-state `SharedSubsetSearch` so callers distinguish an exhaustive negative proof
/// (`ExhaustedNone`) from a visit-budget cutoff (`BudgetExceeded`).
#[allow(clippy::too_many_arguments)]
fn counted_pool_backfill_clears_ahead(
    ws: &Workspace,
    pool_name: &str,
    pool: &ResourcePoolDef,
    elig_names: &[String],
    free_at: &[&str],
    ahead: &[&(&ResourceTicket, BTreeSet<String>, usize, f64, bool)],
    prev_feasible_slice: &[&ResourceTicket],
    starts: &HashMap<i64, f64>,
    finishes: &HashMap<i64, f64>,
    now_ep: f64,
    cand_t: f64,
    dur: f64,
    n_t: usize,
    pinned_t: &BTreeSet<String>,
    t_prefer: &[String],
    t_allow: Option<&[String]>,
) -> SharedSubsetSearch {
    counted_pool_backfill_clears_ahead_with_budget(
        ws,
        pool_name,
        pool,
        elig_names,
        free_at,
        ahead,
        prev_feasible_slice,
        starts,
        finishes,
        now_ep,
        cand_t,
        dur,
        n_t,
        pinned_t,
        t_prefer,
        t_allow,
        SHARED_SUBSET_MAX_DFS_VISITS,
    )
}

#[allow(clippy::too_many_arguments)]
fn counted_pool_backfill_clears_ahead_with_budget(
    ws: &Workspace,
    pool_name: &str,
    pool: &ResourcePoolDef,
    elig_names: &[String],
    free_at: &[&str],
    ahead: &[&(&ResourceTicket, BTreeSet<String>, usize, f64, bool)],
    prev_feasible_slice: &[&ResourceTicket],
    starts: &HashMap<i64, f64>,
    finishes: &HashMap<i64, f64>,
    now_ep: f64,
    cand_t: f64,
    dur: f64,
    n_t: usize,
    pinned_t: &BTreeSet<String>,
    t_prefer: &[String],
    t_allow: Option<&[String]>,
    max_dfs_visits: usize,
) -> SharedSubsetSearch {
    let mut forbidden_pins: BTreeSet<&str> = BTreeSet::new();
    let mut nonblocking_pins: BTreeSet<&str> = BTreeSet::new();
    let mut blocking_pins: Vec<(&ResourceTicket, &BTreeSet<String>)> = Vec::new();
    for &&(prev, ref pins, pn, _, _) in ahead {
        if cand_t + dur <= starts[&prev.seq] {
            for pm in pins {
                nonblocking_pins.insert(pm.as_str());
            }
            if pn > 0 {
                if let Some(o_allow) = prev.pool_allow.get(pool_name) {
                    if o_allow.len() == pins.len().saturating_add(pn) {
                        for am in o_allow {
                            nonblocking_pins.insert(am.as_str());
                        }
                    }
                }
            }
            continue;
        }
        if pn > 0 {
            return SharedSubsetSearch::ExhaustedNone;
        }
        for pm in pins {
            forbidden_pins.insert(pm.as_str());
        }
        blocking_pins.push((prev, pins));
    }
    if pinned_t
        .iter()
        .any(|pm| forbidden_pins.contains(pm.as_str()))
    {
        return SharedSubsetSearch::ExhaustedNone;
    }
    let cand_members: Vec<&str> = free_at
        .iter()
        .copied()
        .filter(|m| {
            !pinned_t.contains(*m)
                && !forbidden_pins.contains(*m)
                && t_allow.is_none_or(|allow| allow.iter().any(|a| a == *m))
        })
        .collect();
    if cand_members.len() < n_t {
        return SharedSubsetSearch::ExhaustedNone;
    }
    if blocking_pins.is_empty() {
        return SharedSubsetSearch::Found;
    }

    struct PinSurplusConstraint<'a> {
        avail_o: Vec<&'a str>,
        o_pins_elig: Vec<&'a str>,
        contention: PoolOlderContention<'a>,
    }

    let mut constraints: Vec<PinSurplusConstraint<'_>> = Vec::new();
    for (prev, o_pins) in blocking_pins {
        let older_than_o: Vec<&ResourceTicket> = prev_feasible_slice
            .iter()
            .copied()
            .filter(|p| {
                p.seq < prev.seq
                    && prev.enclosing_gate_seq != Some(p.seq)
                    && (starts[&p.seq] <= now_ep || finishes[&p.seq] > cand_t)
            })
            .collect();
        let o_contention = active_older_pool_waiters_for(
            ws,
            pool_name,
            pool,
            0,
            o_pins,
            &older_than_o,
            elig_names,
        );
        if o_contention.contending.is_empty() {
            continue;
        }
        if o_pins
            .iter()
            .any(|pm| o_contention.p_older_hard.contains(pm))
        {
            return SharedSubsetSearch::ExhaustedNone;
        }
        let o_pins_elig: Vec<&str> = elig_names
            .iter()
            .map(String::as_str)
            .filter(|m| o_pins.contains(*m))
            .collect();
        let o_demands = o_contention.demands();
        let o_pins_reachable = o_demands.iter().any(|d| {
            o_pins_elig.iter().any(|pm| {
                !d.pins.contains(*pm) && d.allow.is_none_or(|a| a.iter().any(|x| x == *pm))
            })
        });
        if !o_pins_reachable {
            continue;
        }
        let mut p_older_of_o: BTreeSet<&str> = o_contention
            .p_older_hard
            .iter()
            .map(String::as_str)
            .collect();
        for (_, sp) in &o_contention.soft_pin_waiters {
            p_older_of_o.extend(sp.iter().map(String::as_str));
        }
        let avail_o: Vec<&str> = free_at
            .iter()
            .copied()
            .filter(|m| {
                !p_older_of_o.contains(m) && !o_pins.contains(*m) && !pinned_t.contains(*m)
            })
            .collect();
        // Base check with empty removal: by transversal-matroid submodularity,
        // `M((S \ T) ∪ o_pins) - M(S \ T)` is non-decreasing in `T`, so if `T = ∅`
        // already violates this predecessor's surplus, no allocation `T_t` can satisfy it.
        let mut avail_before = Vec::with_capacity(avail_o.len() + o_pins_elig.len());
        avail_before.extend_from_slice(&avail_o);
        avail_before.extend_from_slice(&o_pins_elig);
        if max_older_pool_demand_served(&avail_o, &o_demands)
            < max_older_pool_demand_served(&avail_before, &o_demands)
        {
            return SharedSubsetSearch::ExhaustedNone;
        }
        constraints.push(PinSurplusConstraint {
            avail_o,
            o_pins_elig,
            contention: o_contention,
        });
    }

    if constraints.is_empty() {
        return SharedSubsetSearch::Found;
    }

    let constraint_demands: Vec<Vec<PoolDemand<'_>>> = constraints
        .iter()
        .map(|c| c.contention.demands())
        .collect();

    let constraint_ok = |ci: usize, removed: &[&str]| -> bool {
        let c = &constraints[ci];
        let avail_after: Vec<&str> = c
            .avail_o
            .iter()
            .copied()
            .filter(|m| !removed.contains(m))
            .collect();
        let mut avail_before = Vec::with_capacity(avail_after.len() + c.o_pins_elig.len());
        avail_before.extend_from_slice(&avail_after);
        avail_before.extend_from_slice(&c.o_pins_elig);
        max_older_pool_demand_served(&avail_after, &constraint_demands[ci])
            >= max_older_pool_demand_served(&avail_before, &constraint_demands[ci])
    };

    // Partition candidate members into:
    // - `free_choice`: members absent from every constraint's `avail_o` (taking them leaves
    //   every predecessor's surplus unchanged, so including them greedily is exact by
    //   submodularity / downward closure), and
    // - `relevant_cands`: members appearing in at least one constraint's `avail_o`.
    let mut free_choice_count = 0usize;
    let mut relevant_cands: Vec<(&str, Vec<usize>)> = Vec::new();
    for &m in &cand_members {
        let affected: Vec<usize> = constraints
            .iter()
            .enumerate()
            .filter_map(|(ci, c)| c.avail_o.contains(&m).then_some(ci))
            .collect();
        if affected.is_empty() {
            free_choice_count += 1;
        } else {
            relevant_cands.push((m, affected));
        }
    }
    if free_choice_count >= n_t {
        return SharedSubsetSearch::Found;
    }
    let need = n_t - free_choice_count;

    // Exact single-member downward-closure filter: any member that alone breaks a predecessor's
    // surplus can never appear in any valid shared allocation `T_t`.
    let mut feasible_cands: Vec<(&str, Vec<usize>)> = Vec::with_capacity(relevant_cands.len());
    for (m, affected) in relevant_cands {
        if affected.iter().all(|&ci| constraint_ok(ci, &[m])) {
            if need == 1 {
                return SharedSubsetSearch::Found;
            }
            feasible_cands.push((m, affected));
        }
    }
    if feasible_cands.len() < need {
        return SharedSubsetSearch::ExhaustedNone;
    }
    if feasible_cands.len() == need {
        let all_chosen: Vec<&str> = feasible_cands.iter().map(|&(m, _)| m).collect();
        return if (0..constraints.len()).all(|ci| constraint_ok(ci, &all_chosen)) {
            SharedSubsetSearch::Found
        } else {
            SharedSubsetSearch::ExhaustedNone
        };
    }

    // Check admission's deterministic priority order first so even on oversized synthetic pools
    // the exact Step 1b pick is tested on visit #1.
    let pref_rank = |m: &str| -> usize {
        t_prefer
            .iter()
            .position(|p| p == m)
            .unwrap_or(usize::MAX)
    };
    let member_idx = |m: &str| -> usize {
        pool.members
            .iter()
            .position(|pm| pm == m)
            .unwrap_or(usize::MAX)
    };
    feasible_cands.sort_by_key(|&(m, _)| {
        (nonblocking_pins.contains(m), pref_rank(m), member_idx(m))
    });
    let first_pick: Vec<&str> = feasible_cands.iter().take(need).map(|&(m, _)| m).collect();
    if (0..constraints.len()).all(|ci| constraint_ok(ci, &first_pick)) {
        return SharedSubsetSearch::Found;
    }

    // Search for any single shared `need`-subset of `feasible_cands` satisfying all predecessor
    // constraints simultaneously, pruning immediately whenever a partial subset breaks any
    // newly-touched constraint (exact by downward closure).
    feasible_cands.sort_by_key(|(m, affected)| {
        (
            affected.len(),
            nonblocking_pins.contains(*m),
            pref_rank(m),
            member_idx(m),
        )
    });

    find_shared_subset_with_budget(&feasible_cands, need, max_dfs_visits, &constraint_ok)
}

impl PoolOlderContention<'_> {
    fn demands(&self) -> Vec<PoolDemand<'_>> {
        self.contending
            .iter()
            .filter(|(_, _, o_n)| *o_n > 0)
            .map(|(o, o_pins, o_n)| PoolDemand {
                pins: o_pins,
                allow: o.pool_allow.get(self.pool_name).map(Vec::as_slice),
                count: *o_n,
            })
            .collect()
    }

    /// Shared by admission and status for a probe touching the same members.
    /// Compares the maximum joint bipartite matching of older contending unit demands before and
    /// after removing `touched_members` (with partly-used eligible members in `touched_members`
    /// kept in `before` so a younger ticket cannot keep a draining member busy and starve an older
    /// waiter whose matching relies on it). Hard pins remain reserved unconditionally.
    fn allows_surplus(
        &self,
        ws: &Workspace,
        pool: &ResourcePoolDef,
        eligible_members: &[String],
        touched_members: &BTreeSet<String>,
        used_count_by_res: &HashMap<&str, usize>,
    ) -> bool {
        let mut p_older_all: BTreeSet<String> = self.p_older_hard.clone();
        for (_, o_pins) in &self.soft_pin_waiters {
            p_older_all.extend(o_pins.iter().cloned());
        }
        if touched_members
            .iter()
            .any(|m| self.p_older_hard.contains(m))
        {
            return false;
        }
        let mut avail_before: Vec<&str> = Vec::new();
        let mut avail_after: Vec<&str> = Vec::new();
        for m in eligible_members {
            let ms = m.as_str();
            let is_touched = touched_members.contains(ms);
            if p_older_all.contains(ms) && !is_touched {
                continue;
            }
            let is_free = pool_member_is_completely_free(ws, ms, pool, used_count_by_res);
            if is_free {
                avail_before.push(ms);
                if !is_touched {
                    avail_after.push(ms);
                }
            } else if is_touched {
                // Partly-used eligible member that K would keep busy (e.g., taking another 1/3
                // build slot on kakapo/cassowary): count it in `before` so K cannot prevent it
                // from draining for an older waiter whose matching depends on it.
                avail_before.push(ms);
            }
        }
        let demands = self.demands();
        let before = max_older_pool_demand_served(&avail_before, &demands);
        let after = max_older_pool_demand_served(&avail_after, &demands);
        after >= before
    }
}

/// Filter older feasible waiters on pool `pool_name` that exert pool-level reservation against a
/// candidate touching `touched_members ⊆ E(P)` (with `k_pool_count` counted demand on `P`),
/// implementing the dual-use build-seed exception (`claude G`) jointly via bipartite matching:
/// - When `k_pool_count == 0`, every `m ∈ touched_members` has `cap(m) > 1` (dual-use build seed
///   or its companion), and `touched_members ∩ P_older_pool == ∅`: older pool waiters exert no
///   reservation if adding `touched_members` to unpinned `cap == 1` eligible members does not
///   increase the maximum older pool demand served.
fn active_older_pool_waiters_for<'a>(
    ws: &Workspace,
    pool_name: &'a str,
    pool: &ResourcePoolDef,
    k_pool_count: usize,
    touched_members: &BTreeSet<String>,
    older_feasible: &[&'a ResourceTicket],
    eligible_members: &[String],
) -> PoolOlderContention<'a> {
    active_older_pool_waiters_for_with_used(
        ws,
        pool_name,
        pool,
        k_pool_count,
        touched_members,
        older_feasible,
        eligible_members,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
fn active_older_pool_waiters_for_with_used<'a>(
    ws: &Workspace,
    pool_name: &'a str,
    pool: &ResourcePoolDef,
    k_pool_count: usize,
    touched_members: &BTreeSet<String>,
    older_feasible: &[&'a ResourceTicket],
    eligible_members: &[String],
    used_after_k: Option<&HashMap<&str, usize>>,
) -> PoolOlderContention<'a> {
    let mut counted_waiters: Vec<(&'a ResourceTicket, BTreeSet<String>, usize)> = Vec::new();
    let mut concrete_pin_waiters: Vec<(&'a ResourceTicket, BTreeSet<String>)> = Vec::new();
    let mut p_older_from_counted: BTreeSet<String> = BTreeSet::new();

    for &o in older_feasible {
        let (o_concrete, o_pools) = ws.parse_ticket_tokens(&o.resources);
        let o_count = o_pools.get(pool_name).copied().unwrap_or(0);
        let o_pins = ticket_pinned_members_in_pool(&o_concrete, pool);
        if o_count > 0 {
            p_older_from_counted.extend(o_pins.iter().cloned());
            counted_waiters.push((o, o_pins, o_count));
        } else if !o_pins.is_empty() {
            concrete_pin_waiters.push((o, o_pins));
        }
    }

    let is_dual_use_seed_only = k_pool_count == 0
        && !touched_members.is_empty()
        && touched_members
            .iter()
            .all(|m| ws.resource_capacity(m) > 1)
        && touched_members
            .iter()
            .all(|m| !p_older_from_counted.contains(m));

    let mut dropped_unrestricted_with_pins: Vec<(&'a ResourceTicket, BTreeSet<String>)> =
        Vec::new();
    let mut allowlisted_kept = false;

    if is_dual_use_seed_only && !counted_waiters.is_empty() {
        let eligible_cap1: Vec<&str> = eligible_members
            .iter()
            .filter(|m| ws.resource_capacity(m) == 1)
            .map(String::as_str)
            .collect();
        let (unrestricted, mut allowlisted): (Vec<_>, Vec<_>) = counted_waiters
            .into_iter()
            .partition(|(o, _, _)| !o.pool_allow.contains_key(pool_name));

        // Preserve the per-waiter rule for unrestricted older waiters so two ordinary
        // `gpu:1,sparks:N` waiters (each fitting inside dedicated cap=1 members) never sum
        // together to stall LAN build seeds.
        let mut kept_unrestricted = Vec::with_capacity(unrestricted.len());
        for (o, o_pins, o_count) in unrestricted {
            let unpinned_cap1 = eligible_cap1
                .iter()
                .filter(|m| !o_pins.contains(**m))
                .count();
            let seed_need = o_count.saturating_sub(unpinned_cap1);
            if seed_need > 0 {
                kept_unrestricted.push((o, o_pins, o_count));
            } else if !o_pins.is_empty() {
                dropped_unrestricted_with_pins.push((o, o_pins));
            }
        }

        // Only evaluate joint bipartite matching across waiters that specify an allowlist on
        // this pool (so overlapping allowlists like {kakapo,rhea} + {rhea} still reserve kakapo).
        if !allowlisted.is_empty() {
            let mut cap1_avail: Vec<&str> = Vec::new();
            let mut cap1_plus_touched: Vec<&str> = Vec::new();
            for m in eligible_members {
                let ms = m.as_str();
                if p_older_from_counted.contains(ms) {
                    continue;
                }
                if ws.resource_capacity(ms) == 1 {
                    cap1_avail.push(ms);
                    cap1_plus_touched.push(ms);
                } else if touched_members.contains(ms) {
                    cap1_plus_touched.push(ms);
                }
            }
            let demands: Vec<PoolDemand<'_>> = allowlisted
                .iter()
                .map(|(o, o_pins, o_count)| PoolDemand {
                    pins: o_pins,
                    allow: o.pool_allow.get(pool_name).map(Vec::as_slice),
                    count: *o_count,
                })
                .collect();
            let before = max_older_pool_demand_served(&cap1_plus_touched, &demands);
            let after = max_older_pool_demand_served(&cap1_avail, &demands);
            if after >= before && kept_unrestricted.is_empty() {
                allowlisted.clear();
            } else {
                allowlisted_kept = true;
            }
        }

        counted_waiters = kept_unrestricted;
        counted_waiters.extend(allowlisted);
        counted_waiters.sort_by_key(|(o, _, _)| o.seq);
    }

    let has_active_counted = !counted_waiters.is_empty();
    let mut contending = counted_waiters;
    let mut p_older_hard: BTreeSet<String> = BTreeSet::new();
    for (_, o_pins, _) in &contending {
        p_older_hard.extend(o_pins.iter().cloned());
    }

    let mut soft_pin_waiters = Vec::new();
    if k_pool_count > 0 {
        for (o, o_pins) in concrete_pin_waiters {
            p_older_hard.extend(o_pins.iter().cloned());
            let touches_pin = touched_members.iter().any(|m| o_pins.contains(m));
            let unaffected_disjoint = !touches_pin && {
                let older_than_o: Vec<&ResourceTicket> = older_feasible
                    .iter()
                    .copied()
                    .filter(|t| t.seq < o.seq && o.enclosing_gate_seq != Some(t.seq))
                    .collect();
                let o_contention = active_older_pool_waiters_for(
                    ws,
                    pool_name,
                    pool,
                    0,
                    &o_pins,
                    &older_than_o,
                    eligible_members,
                );
                o_contention.contending.is_empty()
                    || used_after_k.is_some_and(|used_after| {
                        o_contention.allows_surplus(
                            ws,
                            pool,
                            eligible_members,
                            &o_pins,
                            used_after,
                        )
                    })
            };
            if unaffected_disjoint {
                soft_pin_waiters.push((o, o_pins));
            } else {
                contending.push((o, o_pins, 0));
            }
        }
    } else if has_active_counted {
        soft_pin_waiters = concrete_pin_waiters;
        if allowlisted_kept {
            // Keep pins from dropped unrestricted counted waiters visible in `p_older_all` so
            // kept allowlisted waiters cannot treat those pinned cap=1 hosts as free in
            // `allows_surplus` / `pool_surplus_ok_at_time`.
            soft_pin_waiters.extend(dropped_unrestricted_with_pins);
        }
    }

    PoolOlderContention {
        pool_name,
        contending,
        p_older_hard,
        soft_pin_waiters,
    }
}

fn concrete_slots_needed_for_ticket(
    ws: &Workspace,
    res: &str,
    exclusive: bool,
    pool_counts: &BTreeMap<String, usize>,
) -> usize {
    let cap = ws.resource_capacity(res);
    if let Some((pool_name, pool)) = ws.pool_for_member(res) {
        if pool_counts.contains_key(pool_name) {
            return if pool.exclusive_members || cap == 1 {
                cap
            } else {
                1
            };
        }
    }
    slots_needed(exclusive, cap)
}

#[allow(clippy::too_many_arguments)]
fn evaluate_grant_eligibility_core(
    ws: &Workspace,
    seq: i64,
    canonical: &[String],
    exclusive: bool,
    is_gate: bool,
    max_run_secs: Option<u64>,
    no_backfill: bool,
    stop_grace_secs: u64,
    allow_drained: bool,
    gate_ancestors: &HashSet<i64>,
    held: &[ResourceTicket],
    queued: &[ResourceTicket],
    allocs: &HashMap<i64, HashMap<String, Vec<i64>>>,
    drains: &BTreeMap<String, ResourceDrain>,
    pending_drops: &PendingDropsMap,
    k_pool_prefer: &[String],
    k_pool_allow: &BTreeMap<String, Vec<String>>,
    now_ep: f64,
    check_older_impact: bool,
) -> Option<(BTreeMap<String, Vec<i64>>, Option<i64>, Option<f64>)> {
    let dead_fenced = dead_fenced_resources(held, allocs);
    if queued
        .iter()
        .any(|t| t.seq == seq && t.pool_allow_corrupt_reason.is_some())
    {
        return None;
    }
    if check_ticket_feasibility(
        ws,
        canonical,
        exclusive,
        allow_drained,
        drains,
        &dead_fenced,
        k_pool_allow,
    )
    .is_err()
    {
        return None;
    }

    let (k_concrete, k_pool_counts) = ws.parse_ticket_tokens(canonical);
    let k_has_pool_count = !k_pool_counts.is_empty();
    if exclusive && k_has_pool_count {
        return None;
    }

    // Filter older queued tickets to FEASIBLE waiters only (`claude #4`, `codex #3`):
    // currently infeasible queued tickets (including corrupt `pool_allow_json`) reserve 0 capacity.
    let older_feasible: Vec<&ResourceTicket> = queued
        .iter()
        .filter(|t| {
            t.seq < seq
                && !gate_ancestors.contains(&t.seq)
                && t.pool_allow_corrupt_reason.is_none()
                && check_ticket_feasibility(
                    ws,
                    &t.resources,
                    t.exclusive,
                    false,
                    drains,
                    &dead_fenced,
                    &t.pool_allow,
                )
                .is_ok()
        })
        .collect();

    // Build concrete used-slot index once.
    let mut used_slots_by_res: HashMap<&str, HashSet<i64>> = HashMap::new();
    for res_map in allocs.values() {
        for (res, slots) in res_map {
            used_slots_by_res
                .entry(res.as_str())
                .or_default()
                .extend(slots.iter().copied());
        }
    }
    let used_count_by_res: HashMap<&str, usize> = used_slots_by_res
        .iter()
        .map(|(&k, v)| (k, v.len()))
        .collect();

    let mut chosen_slots: BTreeMap<String, Vec<i64>> = BTreeMap::new();
    let mut free_by_res: HashMap<String, usize> = HashMap::new();

    // 1a. Allocate explicit concrete locks (including mixed pin + count pins).
    for res in &k_concrete {
        if chosen_slots.contains_key(res) {
            continue;
        }
        let cap = ws.resource_capacity(res);
        let used = used_slots_by_res.get(res.as_str());
        let used_len = used.map(HashSet::len).unwrap_or(0);
        let free_count = cap.saturating_sub(used_len);

        // If `res` is a member of pool P and K EITHER requests a count on P (mixed `pin + count`)
        // OR requests `--exclusive` on `res` (RFC #1719 §6 Codex [IMPORTANT 1]), honor full pool
        // member exclusivity & all `member_companions` atomically. Standalone non-exclusive
        // `--locks kakapo` (1/3 build slot) and `--locks kakapo,kakapo-gpu` (light GPU run beside
        // builds) remain unaffected.
        if let Some((pool_name, pool)) = ws.pool_for_member(res) {
            if k_pool_counts.contains_key(pool_name) || exclusive {
                if !pool_member_is_completely_free(ws, res, pool, &used_count_by_res) {
                    return None;
                }
                if exclusive || pool.exclusive_members || cap == 1 {
                    chosen_slots.insert(res.clone(), (0..cap as i64).collect());
                } else {
                    let free = (0..cap as i64)
                        .find(|s| !used.is_some_and(|u| u.contains(s)))?;
                    chosen_slots.insert(res.clone(), vec![free]);
                }
                free_by_res.insert(res.clone(), free_count);
                if let Some(comps) = pool.member_companions.get(res) {
                    for comp in comps {
                        if chosen_slots.contains_key(comp) {
                            continue;
                        }
                        let c_cap = ws.resource_capacity(comp);
                        let c_used = used_count_by_res.get(comp.as_str()).copied().unwrap_or(0);
                        if c_used > 0 {
                            return None;
                        }
                        chosen_slots.insert(comp.clone(), (0..c_cap as i64).collect());
                        free_by_res.insert(comp.clone(), c_cap);
                    }
                }
                continue;
            }
        }

        if exclusive {
            if used_len > 0 {
                return None;
            }
            chosen_slots.insert(res.clone(), (0..cap as i64).collect());
        } else {
            let free = (0..cap as i64).find(|s| !used.is_some_and(|u| u.contains(s)))?;
            chosen_slots.insert(res.clone(), vec![free]);
        }
        free_by_res.insert(res.clone(), free_count);
    }

    // 1b. Pick concrete members for each `<pool>:<N>` request using anti-collision + preference
    //     ordering, constrained by optional `--pool-allow` subset:
    //     sort `allowed(F_all(P)) \ pinned_in_pool(K)` by
    //     `(pinned_by_any_feasible_older_waiter, pref_rank, pool.members index)`
    //     so unpinned-by-older members come first, preferred members follow in listed order, and
    //     remaining candidates fall back to `pool.members` index order.
    let pref_rank = |member: &str| -> usize {
        k_pool_prefer
            .iter()
            .position(|p| p == member)
            .unwrap_or(usize::MAX)
    };
    for (pool_name, &count) in &k_pool_counts {
        let pool = ws.allocatable_pool(pool_name)?;
        let k_pins = ticket_pinned_members_in_pool(&k_concrete, pool);
        let allowed_set: Option<HashSet<&str>> = k_pool_allow
            .get(pool_name)
            .map(|v| v.iter().map(String::as_str).collect());

        let mut pinned_by_older: HashSet<String> = HashSet::new();
        for o in &older_feasible {
            let (o_concrete, o_pools) = ws.parse_ticket_tokens(&o.resources);
            let o_pins = ticket_pinned_members_in_pool(&o_concrete, pool);
            if let (Some(&o_count), Some(o_allow)) =
                (o_pools.get(pool_name), o.pool_allow.get(pool_name))
            {
                if o_allow.len() == o_pins.len().saturating_add(o_count) {
                    for am in o_allow {
                        pinned_by_older.insert(am.clone());
                    }
                }
            }
            for pm in o_pins {
                pinned_by_older.insert(pm);
            }
        }

        let mut candidates: Vec<(bool, usize, usize, &str)> = Vec::new();
        for (idx, member) in pool.members.iter().enumerate() {
            if allowed_set
                .as_ref()
                .is_some_and(|a| !a.contains(member.as_str()))
            {
                continue;
            }
            if k_pins.contains(member) || chosen_slots.contains_key(member) {
                continue;
            }
            if let Some(comps) = pool.member_companions.get(member) {
                if comps.iter().any(|c| chosen_slots.contains_key(c)) {
                    continue;
                }
            }
            if !pool_member_is_eligible(member, pool, drains, &dead_fenced) {
                continue;
            }
            if !pool_member_is_completely_free(ws, member, pool, &used_count_by_res) {
                continue;
            }
            candidates.push((
                pinned_by_older.contains(member),
                pref_rank(member),
                idx,
                member.as_str(),
            ));
        }
        if candidates.len() < count {
            return None;
        }
        candidates.sort_by_key(|&(is_pinned, pref, idx, _)| (is_pinned, pref, idx));
        let mut touched_base: BTreeSet<String> = BTreeSet::new();
        for res in chosen_slots.keys() {
            if let Some((pn, _, owner_member)) = ws.pool_owning_resource(res) {
                if pn == pool_name {
                    touched_base.insert(owner_member.to_string());
                }
            }
        }
        let eligible_members = pool_eligible_members(pool, drains, &dead_fenced);
        let pick_contention = active_older_pool_waiters_for(
            ws,
            pool_name,
            pool,
            count,
            &touched_base,
            &older_feasible,
            &eligible_members,
        );
        let mut p_older_pick: BTreeSet<String> = pick_contention.p_older_hard.clone();
        for (_, o_pins) in &pick_contention.soft_pin_waiters {
            p_older_pick.extend(o_pins.iter().cloned());
        }
        let avail_before_pick: Vec<&str> = eligible_members
            .iter()
            .map(String::as_str)
            .filter(|m| {
                !p_older_pick.contains(*m)
                    && !touched_base.contains(*m)
                    && pool_member_is_completely_free(ws, m, pool, &used_count_by_res)
            })
            .collect();
        let pick_demands = pick_contention.demands();
        let cand_names: Vec<&str> = candidates.iter().map(|&(_, _, _, m)| m).collect();
        // Exclude hosts named by older tickets (`p_older_pick`) from the DFS search when enough
        // unpinned candidates exist: those hosts are absent from `avail_before_pick`, so the DFS
        // would otherwise treat them as zero-cost and pick them ahead of ordinary hosts.
        let unpinned_cand_names: Vec<&str> = cand_names
            .iter()
            .copied()
            .filter(|m| !p_older_pick.contains(*m))
            .collect();
        let search_cands = if unpinned_cand_names.len() >= count {
            &unpinned_cand_names
        } else {
            &cand_names
        };
        // Not enough unnamed hosts: take all of them first (`candidates` lists them first), named ones last.
        let picked_members = if unpinned_cand_names.len() < count
            && k_pool_allow.is_empty()
            && pick_demands.iter().all(|d| d.allow.is_none())
        {
            cand_names.iter().copied().take(count).collect()
        } else {
            pick_pool_members_preserving_matching(
                search_cands,
                count,
                &avail_before_pick,
                &pick_demands,
            )
        };
        for member in picked_members {
            let cap = ws.resource_capacity(member);
            let used = used_slots_by_res.get(member);
            let used_len = used.map(HashSet::len).unwrap_or(0);
            if pool.exclusive_members || cap == 1 {
                chosen_slots.insert(member.to_string(), (0..cap as i64).collect());
            } else {
                let free = (0..cap as i64).find(|s| !used.is_some_and(|u| u.contains(s)))?;
                chosen_slots.insert(member.to_string(), vec![free]);
            }
            free_by_res.insert(member.to_string(), cap.saturating_sub(used_len));
            if let Some(comps) = pool.member_companions.get(member) {
                for comp in comps {
                    let c_cap = ws.resource_capacity(comp);
                    let c_used = used_count_by_res.get(comp.as_str()).copied().unwrap_or(0);
                    chosen_slots.insert(comp.clone(), (0..c_cap as i64).collect());
                    free_by_res.insert(comp.clone(), c_cap.saturating_sub(c_used));
                }
            }
        }
    }

    // 2. Unified FIFO reservation check across allocatable pools AND concrete resources:
    //    - Part A: Allocatable pools touched by K (via `<pool>:k`, explicit pin, OR partial build
    //      slot / companion on a pool member), enforcing full-N reservation + dual-use build-seed
    //      exception (`claude G`).
    //    - Part B: Concrete resources in `chosen_slots`, skipping `#876` handoff credit for any
    //      count-requesting ticket (`claude F`).
    let held_has_pool_count: HashSet<i64> = held
        .iter()
        .filter(|h| ticket_has_pool_count(&h.resources))
        .map(|h| h.seq)
        .collect();
    let handoff_allocs = strip_pending_drops_for_handoff(allocs, pending_drops);
    let active_held_allocs: Vec<&HashMap<String, Vec<i64>>> = if k_has_pool_count {
        // Fix F (`claude F`): skip `#876` handoff credit across ALL locks of any ticket containing
        // a `<pool>:N` spec.
        Vec::new()
    } else {
        handoff_allocs
            .iter()
            .filter(|(tseq, _)| !held_has_pool_count.contains(tseq))
            .map(|(_, m)| m)
            .collect()
    };

    let mut contending_older: Vec<&ResourceTicket> = Vec::new();
    let mut active_overlapping_older_seqs: HashSet<i64> = HashSet::new();
    let mut used_after_k: HashMap<&str, usize> = used_count_by_res.clone();
    for (res, slots) in &chosen_slots {
        *used_after_k.entry(res.as_str()).or_insert(0) += slots.len();
    }

    // Part A: Allocatable pool contention.
    for (pool_name, pool) in ws.allocatable_pools() {
        let mut touched_members: BTreeSet<String> = BTreeSet::new();
        for res in chosen_slots.keys() {
            if let Some((pn, _, owner_member)) = ws.pool_owning_resource(res) {
                if pn == pool_name {
                    touched_members.insert(owner_member.to_string());
                }
            }
        }
        if touched_members.is_empty() {
            continue;
        }
        let k_pool_n = k_pool_counts.get(pool_name).copied().unwrap_or(0);
        let eligible_members = pool_eligible_members(pool, drains, &dead_fenced);
        let pool_contention = active_older_pool_waiters_for_with_used(
            ws,
            pool_name,
            pool,
            k_pool_n,
            &touched_members,
            &older_feasible,
            &eligible_members,
            (k_pool_n > 0).then_some(&used_after_k),
        );
        for &(o, _) in &pool_contention.soft_pin_waiters {
            active_overlapping_older_seqs.insert(o.seq);
        }
        if pool_contention.contending.is_empty() {
            continue;
        }
        for &(o, _, _) in &pool_contention.contending {
            active_overlapping_older_seqs.insert(o.seq);
        }

        if pool_contention.allows_surplus(
            ws, pool, &eligible_members, &touched_members, &used_count_by_res,
        ) {
            // Surplus bypass (no `--max-run` needed)!
            continue;
        }
        contending_older.extend(pool_contention.contending.into_iter().map(|(o, _, _)| o));
    }

    // Part B: Concrete resource contention.
    for (res, my_slots) in &chosen_slots {
        let cap = ws.resource_capacity(res);
        let free_count = *free_by_res.get(res.as_str()).unwrap_or(&0);
        let my_need = my_slots.len();
        let older_on_res: Vec<&ResourceTicket> = older_feasible
            .iter()
            .copied()
            .filter(|t| {
                let (o_concrete, _) = ws.parse_ticket_tokens(&t.resources);
                if o_concrete.iter().any(|r| r == res) {
                    return true;
                }
                t.exclusive
                    && o_concrete.iter().any(|r| {
                        ws.pool_for_member(r).is_some_and(|(_, pool)| {
                            pool.member_companions
                                .get(r)
                                .is_some_and(|comps| comps.iter().any(|c| c == res))
                        })
                    })
            })
            .collect();
        if older_on_res.is_empty() {
            continue;
        }
        for o in &older_on_res {
            active_overlapping_older_seqs.insert(o.seq);
        }
        let (reserved_by_older, contending_seqs) =
            effective_reservation_on_res(ws, res, cap, &older_on_res, &active_held_allocs);
        if free_count >= my_need.saturating_add(reserved_by_older) {
            continue;
        }
        contending_older.extend(
            older_on_res
                .into_iter()
                .filter(|t| contending_seqs.contains(&t.seq)),
        );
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
        let w_map = compute_blocking_deadlines_core(
            ws,
            held,
            queued,
            allocs,
            drains,
            pending_drops,
            seq,
            now_ep,
        );
        for older in &contending_older {
            match w_map.get(&older.seq).copied().flatten() {
                Some(deadline) if my_rel <= deadline => {}
                _ => return None,
            }
        }
        backfilled_ahead_of = Some(contending_older[0].seq);
    }

    if check_older_impact && !active_overlapping_older_seqs.is_empty() {
        // Older-grantability guard (#876 Review #3136): never allow a younger surplus/mixed grant
        // to make an older overlapping ticket that is grantable right now stop being grantable.
        let mut provisional: Option<(
            Vec<ResourceTicket>,
            Vec<ResourceTicket>,
            HashMap<i64, HashMap<String, Vec<i64>>>,
        )> = None;
        for &older in &older_feasible {
            if !active_overlapping_older_seqs.contains(&older.seq) {
                continue;
            }
            let older_gate_ancestors: HashSet<i64> =
                older.enclosing_gate_seq.into_iter().collect();
            let older_max_run = older.max_run_secs.and_then(|m| u64::try_from(m).ok());
            let older_stop_grace = u64::try_from(older.stop_grace_secs.max(0)).unwrap_or(0);
            let pre_grantable = evaluate_grant_eligibility_core(
                ws,
                older.seq,
                &older.resources,
                older.exclusive,
                older.is_gate,
                older_max_run,
                older.no_backfill,
                older_stop_grace,
                false,
                &older_gate_ancestors,
                held,
                queued,
                allocs,
                drains,
                pending_drops,
                &older.pool_prefer,
                &older.pool_allow,
                now_ep,
                false,
            )
            .is_some();
            if !pre_grantable {
                continue;
            }
            let (held_after, queued_after, allocs_after) = provisional.get_or_insert_with(|| {
                let mut held_after = held.to_vec();
                let mut granted_list: Vec<String> = chosen_slots.keys().cloned().collect();
                ws.sort_concrete_resources(&mut granted_list);
                let mut new_held = queued
                    .iter()
                    .find(|t| t.seq == seq)
                    .cloned()
                    .unwrap_or_else(|| ResourceTicket {
                        seq,
                        no_backfill,
                        resources: canonical.to_vec(),
                        granted_resources: Some(granted_list.clone()),
                        exclusive,
                        is_gate,
                        state: "held".to_string(),
                        pid: 0,
                        pid_start_ticks: 0,
                        owner: String::new(),
                        command: String::new(),
                        max_run_secs: max_run_secs.map(|m| m as i64),
                        stop_grace_secs: stop_grace_secs as i64,
                        release_by_epoch: release_by,
                        backfilled_ahead_of,
                        enclosing_gate_seq: None,
                        fenced_job_id: None,
                        fence_reason: None,
                        pool_prefer: k_pool_prefer.to_vec(),
                        pool_allow: k_pool_allow.clone(),
                        pool_allow_corrupt_reason: None,
                        job_id: None,
                        task: None,
                        branch: None,
                        sha: None,
                        created_at: String::new(),
                        granted_at: None,
                        released_at: None,
                    });
                new_held.state = "held".to_string();
                new_held.granted_resources = Some(granted_list);
                new_held.no_backfill = no_backfill;
                new_held.release_by_epoch = release_by;
                new_held.backfilled_ahead_of = backfilled_ahead_of;
                held_after.push(new_held);
                let queued_after: Vec<ResourceTicket> =
                    queued.iter().filter(|t| t.seq != seq).cloned().collect();
                let mut allocs_after = allocs.clone();
                allocs_after.insert(
                    seq,
                    chosen_slots
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect(),
                );
                (held_after, queued_after, allocs_after)
            });
            let post_grantable = evaluate_grant_eligibility_core(
                ws,
                older.seq,
                &older.resources,
                older.exclusive,
                older.is_gate,
                older_max_run,
                older.no_backfill,
                older_stop_grace,
                false,
                &older_gate_ancestors,
                held_after,
                queued_after,
                allocs_after,
                drains,
                pending_drops,
                &older.pool_prefer,
                &older.pool_allow,
                now_ep,
                false,
            )
            .is_some();
            if !post_grantable {
                return None;
            }
        }
    }

    Some((chosen_slots, backfilled_ahead_of, release_by))
}

/// Fast read-only eligibility check (mirrors `try_grant_ticket` without mutating SQLite unless a
/// dead ticket must be reaped) so pressure-checked tickets only probe local/remote PSI when a
/// slot is actually ready to grant, and idle waiters take zero SQLite write locks.
#[cfg(test)]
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
) -> Result<(bool, Vec<FenceAlertRecord>)> {
    can_ticket_grant_now_with_opts(
        ws,
        conn,
        seq,
        canonical,
        &[],
        exclusive,
        is_gate,
        max_run_secs,
        no_backfill,
        stop_grace_secs,
        false,
        gate_ancestors,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
fn can_ticket_grant_now_with_opts(
    ws: &Workspace,
    conn: &mut Connection,
    seq: i64,
    canonical: &[String],
    legacy_bare_aliases: &[String],
    exclusive: bool,
    is_gate: bool,
    max_run_secs: Option<u64>,
    no_backfill: bool,
    stop_grace_secs: u64,
    allow_drained: bool,
    gate_ancestors: &HashSet<i64>,
    enclosing_gate_seq: Option<i64>,
) -> Result<(bool, Vec<FenceAlertRecord>)> {
    let (held, queued, allocs, drains, pending_drops) = {
        let tx = conn.transaction_with_behavior(TransactionBehavior::Deferred)?;
        if !ticket_is_queued_in_tx(&tx, seq)?
            || ticket_is_canceled_local_hardware(ws, &tx, seq, canonical)?
        {
            return Ok((false, Vec::new()));
        }
        if enclosing_gate_seq.is_some() {
            return Ok((true, Vec::new()));
        }
        require_pool_mode_ready_in_tx(ws, &tx, canonical, legacy_bare_aliases)?;
        let held = load_tickets_by_state_in_tx(&tx, "held")?;
        let queued = load_tickets_by_state_in_tx(&tx, "queued")?;
        if let Some(self_ticket) = queued.iter().find(|t| t.seq == seq) {
            if let Some(ref reason) = self_ticket.pool_allow_corrupt_reason {
                bail!("refusing grant for ticket #{seq}: {reason}");
            }
        }
        let allocs = load_allocations_in_tx(&tx)?;
        let drains = load_drains_in_tx(&tx)?;
        let pending_drops = load_partial_release_dropping_in_tx(&tx)?;
        (held, queued, allocs, drains, pending_drops)
    };

    let mut orphaned_fences = Vec::new();
    let (held, queued, allocs, drains, pending_drops) = if has_reapable_dead_in_slices(&held, &queued) {
        let reap_out = reap_dead_tickets_once(ws, conn)?;
        orphaned_fences = reap_out.orphaned_fences;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Deferred)?;
        if !ticket_is_queued_in_tx(&tx, seq)?
            || ticket_is_canceled_local_hardware(ws, &tx, seq, canonical)?
        {
            return Ok((false, orphaned_fences));
        }
        let held = load_tickets_by_state_in_tx(&tx, "held")?;
        let queued = load_tickets_by_state_in_tx(&tx, "queued")?;
        let allocs = load_allocations_in_tx(&tx)?;
        let drains = load_drains_in_tx(&tx)?;
        let pending_drops = load_partial_release_dropping_in_tx(&tx)?;
        (held, queued, allocs, drains, pending_drops)
    } else {
        (held, queued, allocs, drains, pending_drops)
    };

    Ok((
        {
            let Some(self_ticket) = queued.iter().find(|t| t.seq == seq) else {
                return Ok((false, orphaned_fences));
            };
            if let Some(ref reason) = self_ticket.pool_allow_corrupt_reason {
                bail!("refusing grant for ticket #{seq}: {reason}");
            }
            evaluate_grant_eligibility_with_pending(
                ws,
                seq,
                canonical,
                exclusive,
                is_gate,
                max_run_secs,
                no_backfill,
                stop_grace_secs,
                allow_drained,
                gate_ancestors,
                &held,
                &queued,
                &allocs,
                &drains,
                &pending_drops,
                &self_ticket.pool_prefer,
                &self_ticket.pool_allow,
            )
            .is_some()
        },
        orphaned_fences,
    ))
}

#[cfg(test)]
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
) -> Result<(Option<GrantInfo>, Vec<FenceAlertRecord>)> {
    try_grant_ticket_with_opts(
        ws,
        conn,
        seq,
        canonical,
        &[],
        exclusive,
        is_gate,
        max_run_secs,
        no_backfill,
        stop_grace_secs,
        false,
        gate_ancestors,
        enclosing_gate_seq,
        &[],
        grant_deadline,
    )
}

enum NestedBackingStatus {
    Ready(Vec<String>),
    PendingDrop,
    Invalid(String),
}

fn revalidate_nested_backing_in_tx(
    ws: &Workspace,
    tx: &rusqlite::Transaction<'_>,
    gate_seq: i64,
    canonical: &[String],
    exclusive: bool,
    inherited_concrete: &[String],
    pool_allow: &BTreeMap<String, Vec<String>>,
) -> Result<NestedBackingStatus> {
    let parsed_canonical = ws.parse_ticket_tokens(canonical);
    let mut required_locks = if !inherited_concrete.is_empty() {
        inherited_concrete.to_vec()
    } else if !parsed_canonical.1.is_empty() {
        return Ok(NestedBackingStatus::Invalid(format!(
            "nested pool request {:?} is missing resolved inherited locks",
            canonical
        )));
    } else {
        parsed_canonical.0.clone()
    };
    ws.sort_concrete_resources(&mut required_locks);
    if required_locks.is_empty() {
        return Ok(NestedBackingStatus::Invalid(format!(
            "nested request {:?} has no concrete required locks",
            canonical
        )));
    }

    let held = load_tickets_by_state_in_tx(tx, "held")?;
    let allocs = load_allocations_in_tx(tx)?;
    let pending_drops = load_partial_release_dropping_in_tx(tx)?;

    let Some(gate_ticket) = held.iter().find(|h| h.seq == gate_seq) else {
        return Ok(NestedBackingStatus::Invalid(format!(
            "nested lease parent ticket #{gate_seq} is no longer held"
        )));
    };
    let Some((backing_ticket, backing_allocs)) =
        resolve_backing_ticket_and_allocations(gate_ticket, &held, &allocs)
    else {
        return Ok(NestedBackingStatus::Invalid(format!(
            "nested lease backing ticket for enclosing gate #{gate_seq} no longer holds live allocations"
        )));
    };

    let mut pending_set: HashSet<String> = HashSet::new();
    // Collect concrete resource sets and pending-drop reservations for the entire enclosing chain
    // up to and including `backing_ticket` so intermediate wrappers/reservations cannot be bypassed.
    let mut intermediate_sets: Vec<HashSet<String>> = Vec::new();
    let mut cur = gate_ticket;
    let mut visited = HashSet::new();
    while cur.seq != backing_ticket.seq {
        if !visited.insert(cur.seq) {
            return Ok(NestedBackingStatus::Invalid(format!(
                "cycle detected while walking enclosing gate chain from #{gate_seq}"
            )));
        }
        if let Some(entry) = pending_drops.get(&cur.seq) {
            match entry {
                Ok(set) => pending_set.extend(set.iter().cloned()),
                Err(parse_err) => return Ok(NestedBackingStatus::Invalid(parse_err.clone())),
            }
        }
        let concrete: HashSet<String> = outer_ticket_concrete_resources(cur, &allocs)
            .into_iter()
            .collect();
        intermediate_sets.push(concrete);
        let Some(next_seq) = cur.enclosing_gate_seq else {
            return Ok(NestedBackingStatus::Invalid(format!(
                "broken enclosing gate chain from #{gate_seq}"
            )));
        };
        let Some(next_t) = held.iter().find(|h| h.seq == next_seq) else {
            return Ok(NestedBackingStatus::Invalid(format!(
                "intermediate enclosing ticket #{next_seq} is no longer held"
            )));
        };
        cur = next_t;
    }
    if let Some(entry) = pending_drops.get(&backing_ticket.seq) {
        match entry {
            Ok(set) => pending_set.extend(set.iter().cloned()),
            Err(parse_err) => return Ok(NestedBackingStatus::Invalid(parse_err.clone())),
        }
    }

    let legacy_spark_members: Vec<&str> = ws
        .allocatable_pool("sparks")
        .filter(|p| !p.legacy_bare_members.is_empty())
        .map(|p| p.legacy_bare_members.iter().map(String::as_str).collect())
        .unwrap_or_else(|| vec!["ostrich", "dodo", "emu", "kiwi"]);
    let backing_has_legacy_sparks = backing_allocs.contains_key("sparks");
    let required_set: HashSet<&str> = required_locks.iter().map(String::as_str).collect();
    let has_pool_counts = !parsed_canonical.1.is_empty();

    let mut missing: Vec<String> = Vec::new();
    let mut pending_hit = false;

    for req in &required_locks {
        let covered_by_legacy_sparks = backing_has_legacy_sparks
            && legacy_spark_members.iter().any(|lm| *lm == req.as_str())
            && !backing_allocs.contains_key(req.as_str());
        let old_sparks_covered_by_concrete = req == "sparks"
            && !backing_has_legacy_sparks
            && !legacy_spark_members.is_empty()
            && legacy_spark_members
                .iter()
                .all(|lm| backing_allocs.contains_key(*lm));

        if !backing_allocs.contains_key(req.as_str())
            && !covered_by_legacy_sparks
            && !old_sparks_covered_by_concrete
        {
            missing.push(req.clone());
            continue;
        }
        if !intermediate_sets.iter().all(|iset| {
            iset.contains(req.as_str())
                || (iset.contains("sparks")
                    && legacy_spark_members.iter().any(|lm| *lm == req.as_str()))
                || (req == "sparks"
                    && !legacy_spark_members.is_empty()
                    && legacy_spark_members.iter().all(|lm| iset.contains(*lm)))
        }) {
            missing.push(req.clone());
            continue;
        }
        if pending_set.contains(req.as_str())
            || (covered_by_legacy_sparks && pending_set.contains("sparks"))
        {
            pending_hit = true;
        }
        if old_sparks_covered_by_concrete
            && legacy_spark_members
                .iter()
                .any(|lm| pending_set.contains(*lm))
        {
            pending_hit = true;
        }
        if let Some((pool_name, pool)) = ws.pool_for_member(req) {
            if parsed_canonical.1.contains_key(pool_name) {
                if let Some(inner_allow) = pool_allow.get(pool_name) {
                    if !inner_allow.iter().any(|a| a == req) {
                        return Ok(NestedBackingStatus::Invalid(format!(
                            "nested pool member '{req}' is excluded by --pool-allow {pool_name}={}",
                            inner_allow.join(",")
                        )));
                    }
                }
            }
            if let Some(ref reason) = backing_ticket.pool_allow_corrupt_reason {
                return Ok(NestedBackingStatus::Invalid(format!(
                    "backing ticket #{} {reason}",
                    backing_ticket.seq
                )));
            }
            if let Some(backing_allow) = backing_ticket.pool_allow.get(pool_name) {
                if !backing_allow.iter().any(|a| a == req) {
                    return Ok(NestedBackingStatus::Invalid(format!(
                        "nested pool member '{req}' violates backing ticket #{} --pool-allow {pool_name}={}",
                        backing_ticket.seq,
                        backing_allow.join(",")
                    )));
                }
            }
            let need_full_member = !covered_by_legacy_sparks
                && ((has_pool_counts
                    && parsed_canonical.1.contains_key(pool_name)
                    && pool.exclusive_members)
                    || exclusive);
            if need_full_member {
                let cap = ws.resource_capacity(req);
                let held_len = backing_allocs.get(req.as_str()).map(Vec::len).unwrap_or(0);
                if held_len != cap {
                    missing.push(format!("{req}({held_len}/{cap})"));
                    continue;
                }
            }
            if (has_pool_counts && parsed_canonical.1.contains_key(pool_name)) || exclusive {
                if let Some(comps) = pool.member_companions.get(req) {
                    for c in comps {
                        if pending_set.contains(c.as_str()) {
                            pending_hit = true;
                        }
                        if !intermediate_sets.iter().all(|iset| iset.contains(c.as_str())) {
                            if !missing.iter().any(|m| m == c) {
                                missing.push(c.clone());
                            }
                            continue;
                        }
                        if !covered_by_legacy_sparks {
                            let c_cap = ws.resource_capacity(c);
                            let c_held = backing_allocs.get(c.as_str()).map(Vec::len).unwrap_or(0);
                            if c_held != c_cap && !missing.iter().any(|m| m == c) {
                                missing.push(format!("{c}({c_held}/{c_cap})"));
                            }
                        }
                    }
                }
            }
        } else if let Some((_, _, owner_member)) = ws.pool_member_for_companion(req) {
            if required_set.contains(owner_member) && (has_pool_counts || exclusive) {
                let c_cap = ws.resource_capacity(req);
                let c_held = backing_allocs.get(req.as_str()).map(Vec::len).unwrap_or(0);
                if c_held != c_cap {
                    missing.push(format!("{req}({c_held}/{c_cap})"));
                }
            }
        }
    }

    if !missing.is_empty() {
        return Ok(NestedBackingStatus::Invalid(format!(
            "nested lease backing ticket #{} no longer covers required resource(s) {:?}",
            backing_ticket.seq, missing
        )));
    }
    if pending_hit {
        return Ok(NestedBackingStatus::PendingDrop);
    }
    Ok(NestedBackingStatus::Ready(required_locks))
}

#[allow(clippy::too_many_arguments)]
fn try_grant_ticket_with_opts(
    ws: &Workspace,
    conn: &mut Connection,
    seq: i64,
    canonical: &[String],
    legacy_bare_aliases: &[String],
    exclusive: bool,
    is_gate: bool,
    max_run_secs: Option<u64>,
    no_backfill: bool,
    stop_grace_secs: u64,
    allow_drained: bool,
    gate_ancestors: &HashSet<i64>,
    enclosing_gate_seq: Option<i64>,
    inherited_concrete: &[String],
    grant_deadline: Option<Instant>,
) -> Result<(Option<GrantInfo>, Vec<FenceAlertRecord>)> {
    // Read-only precheck (DEFERRED snapshot -> zero write lock in WAL mode!): avoid taking
    // BEGIN IMMEDIATE every 250ms while slots are held by live holders or older FIFO waiters.
    {
        let tx = conn.transaction_with_behavior(TransactionBehavior::Deferred)?;
        if !ticket_is_queued_in_tx(&tx, seq)?
            || ticket_is_canceled_local_hardware(ws, &tx, seq, canonical)?
        {
            return Ok((None, Vec::new()));
        }
        // Fail fast if pool mode already flipped while waiting for a non-nested ticket; nested
        // pass-through tickets (`enclosing_gate_seq.is_some()`) bypass the mode fence (`#4651 I1`).
        if enclosing_gate_seq.is_none() {
            require_pool_mode_ready_in_tx(ws, &tx, canonical, legacy_bare_aliases)?;
            let held = load_tickets_by_state_in_tx(&tx, "held")?;
            let queued = load_tickets_by_state_in_tx(&tx, "queued")?;
            let allocs = load_allocations_in_tx(&tx)?;
            let drains = load_drains_in_tx(&tx)?;
            let pending_drops = load_partial_release_dropping_in_tx(&tx)?;
            let Some(self_ticket) = queued.iter().find(|t| t.seq == seq) else {
                return Ok((None, Vec::new()));
            };
            if let Some(ref reason) = self_ticket.pool_allow_corrupt_reason {
                bail!("refusing grant for ticket #{seq}: {reason}");
            }
            if !has_reapable_dead_in_slices(&held, &queued)
                && evaluate_grant_eligibility_with_pending(
                    ws,
                    seq,
                    canonical,
                    exclusive,
                    is_gate,
                    max_run_secs,
                    no_backfill,
                    stop_grace_secs,
                    allow_drained,
                    gate_ancestors,
                    &held,
                    &queued,
                    &allocs,
                    &drains,
                    &pending_drops,
                    &self_ticket.pool_prefer,
                    &self_ticket.pool_allow,
                )
                .is_none()
            {
                return Ok((None, Vec::new()));
            }
        }
    }

    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    if grant_deadline.is_some_and(|dl| Instant::now() >= dl) {
        return Ok((None, Vec::new()));
    }
    let reap_out = reap_dead_in_tx(ws, &tx)?;
    // Authoritative two-directional mode fence inside BEGIN IMMEDIATE at grant time for non-nested
    // tickets (`claude B`, `codex #4634`, `claude #4651 I1`).
    if enclosing_gate_seq.is_none() {
        require_pool_mode_ready_in_tx(ws, &tx, canonical, legacy_bare_aliases)?;
    }

    // Serialize a local durable hardware grant with job stop. A non-queued (e.g.
    // already released on stop) or canceled ticket must never acquire a fresh
    // hardware allocation or flip `released` back to `held`.
    if !ticket_is_queued_in_tx(&tx, seq)?
        || ticket_is_canceled_local_hardware(ws, &tx, seq, canonical)?
    {
        tx.commit()?;
        return Ok((None, reap_out.orphaned_fences));
    }

    // Inside an enclosing gate or an ancestor lease that already holds these resources, revalidate
    // live backing allocations and pending partial-release reservations inside BEGIN IMMEDIATE
    // before granting (never trust cached `inherited_concrete` blindly).
    if let Some(gate_seq) = enclosing_gate_seq {
        let self_allow = load_ticket_pool_allow_in_tx(&tx, seq)?;
        let mut granted_locks = match revalidate_nested_backing_in_tx(
            ws,
            &tx,
            gate_seq,
            canonical,
            exclusive,
            inherited_concrete,
            &self_allow,
        )? {
            NestedBackingStatus::Ready(locks) => locks,
            NestedBackingStatus::PendingDrop => {
                tx.commit()?;
                return Ok((None, reap_out.orphaned_fences));
            }
            NestedBackingStatus::Invalid(reason) => {
                tx.execute(
                    "UPDATE resource_tickets
                        SET state = 'released', released_at = ?1
                      WHERE seq = ?2 AND state = 'queued'",
                    params![now_iso(), seq],
                )?;
                tx.commit()?;
                bail!("refusing nested grant for ticket #{seq}: {reason}");
            }
        };
        let granted_at = now_iso();
        let release_by = if no_backfill {
            None
        } else {
            max_run_secs.map(|m| now_epoch() + m as f64 + stop_grace_secs as f64 + 5.0)
        };
        ws.sort_concrete_resources(&mut granted_locks);
        let granted_json = serde_json::to_string(&granted_locks)?;
        let updated = tx.execute(
            "UPDATE resource_tickets
                SET state = 'held',
                    granted_at = ?1,
                    release_by_epoch = ?2,
                    granted_resources_json = ?3
              WHERE seq = ?4 AND state = 'queued'",
            params![granted_at, release_by, granted_json, seq],
        )?;
        if updated != 1 {
            tx.commit()?;
            return Ok((None, reap_out.orphaned_fences));
        }
        if grant_deadline.is_some_and(|dl| Instant::now() >= dl) {
            return Ok((None, Vec::new()));
        }
        tx.commit()?;
        let (pool_grants, env) =
            build_grant_pool_metadata(ws, &granted_locks, legacy_bare_aliases);
        let locks_held = locks_held_export_tokens(ws, &granted_locks, legacy_bare_aliases);
        return Ok((
            Some(GrantInfo {
                ticket_seq: seq,
                host: granted_locks.first().cloned(),
                resources: granted_locks.clone(),
                granted_locks,
                locks_held,
                pool_grants,
                env,
                legacy_bare_aliases: legacy_bare_aliases.to_vec(),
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
            }),
            reap_out.orphaned_fences,
        ));
    }

    let held = load_tickets_by_state_in_tx(&tx, "held")?;
    let queued = load_tickets_by_state_in_tx(&tx, "queued")?;
    let allocs = load_allocations_in_tx(&tx)?;
    let drains = load_drains_in_tx(&tx)?;
    let pending_drops = load_partial_release_dropping_in_tx(&tx)?;
    let Some(self_ticket) = queued.iter().find(|t| t.seq == seq) else {
        tx.commit()?;
        return Ok((None, reap_out.orphaned_fences));
    };
    if let Some(ref reason) = self_ticket.pool_allow_corrupt_reason {
        tx.commit()?;
        bail!("refusing grant for ticket #{seq}: {reason}");
    }

    // 1-2. Authoritative check under BEGIN IMMEDIATE: physical slots + pool eligibility + FIFO/backfill.
    let Some((chosen_slots, backfilled_ahead_of, release_by)) = evaluate_grant_eligibility_with_pending(
        ws,
        seq,
        canonical,
        exclusive,
        is_gate,
        max_run_secs,
        no_backfill,
        stop_grace_secs,
        allow_drained,
        gate_ancestors,
        &held,
        &queued,
        &allocs,
        &drains,
        &pending_drops,
        &self_ticket.pool_prefer,
        &self_ticket.pool_allow,
    ) else {
        tx.commit()?;
        return Ok((None, reap_out.orphaned_fences));
    };

    // 3. Grant atomically: persist concrete granted_resources_json and all concrete slot allocations
    //    (including companions) in the same BEGIN IMMEDIATE transaction!
    let mut granted_locks: Vec<String> = chosen_slots.keys().cloned().collect();
    ws.sort_concrete_resources(&mut granted_locks);
    let granted_json = serde_json::to_string(&granted_locks)?;
    let granted_at = now_iso();
    let updated = tx.execute(
        "UPDATE resource_tickets SET
            state = 'held',
            granted_at = ?1,
            release_by_epoch = ?2,
            backfilled_ahead_of = ?3,
            granted_resources_json = ?4
         WHERE seq = ?5 AND state = 'queued'",
        params![granted_at, release_by, backfilled_ahead_of, granted_json, seq],
    )?;
    if updated != 1 {
        tx.commit()?;
        return Ok((None, reap_out.orphaned_fences));
    }
    for (res, slots) in &chosen_slots {
        for slot in slots {
            tx.execute(
                "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (?1, ?2, ?3)",
                params![seq, res, slot],
            )?;
        }
    }
    let owner: String = tx.query_row(
        "SELECT owner FROM resource_tickets WHERE seq = ?1",
        params![seq],
        |r| r.get(0),
    )?;
    if grant_deadline.is_some_and(|dl| Instant::now() >= dl) {
        return Ok((None, Vec::new()));
    }
    tx.commit()?;

    let (pool_grants, env) = build_grant_pool_metadata(ws, &granted_locks, legacy_bare_aliases);
    let locks_held = locks_held_export_tokens(ws, &granted_locks, legacy_bare_aliases);
    Ok((
        Some(GrantInfo {
            ticket_seq: seq,
            host: granted_locks.first().cloned(),
            resources: granted_locks.clone(),
            granted_locks,
            locks_held,
            pool_grants,
            env,
            legacy_bare_aliases: legacy_bare_aliases.to_vec(),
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
        }),
        reap_out.orphaned_fences,
    ))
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
/// - For a FIFO head, once all bounded holders clear, `W(T)` drops to `now_ep`
///   (`None`). Non-heads can also inherit bounded queued occupancy (#1326).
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
/// currently-held slots and earlier queued waiters `(prev_ticket, projected_finish)`, using the same
/// held-aware co-resource-bounded reservation calculation as `evaluate_grant_eligibility_at`
/// (#876, Review #3136).
#[allow(clippy::too_many_arguments)]
fn fifo_ready_time_on_res(
    ws: &Workspace,
    res: &str,
    cap: usize,
    need: usize,
    held_slot_rels: &[f64],
    held_allocs_with_rel: &[(f64, &HashMap<String, Vec<i64>>)],
    prev_waits: &[(&ResourceTicket, f64)],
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
        let still_ahead_tickets: Vec<&ResourceTicket> = prev_waits
            .iter()
            .filter(|&&(_, w_prev)| w_prev > t)
            .map(|&(prev, _)| prev)
            .collect();
        let held_at_t: Vec<&HashMap<String, Vec<i64>>> = held_allocs_with_rel
            .iter()
            .filter(|&&(r, _)| r > t)
            .map(|&(_, m)| m)
            .collect();
        let still_ahead =
            effective_reserved_slots_on_res(ws, res, cap, &still_ahead_tickets, &held_at_t);
        if free_at >= need.saturating_add(still_ahead) {
            return t;
        }
    }
    now_ep
}

/// Compute W(T), the conservative backfill shadow start time for every older queued ticket
/// `T.seq < before_seq`, preserving strict starvation-freedom (#626, #1123):
/// - Across all resources in `T.resources`, takes the **maximum** ready time (T needs ALL of its
///   resources simultaneously, so a bounded bottleneck like `sparks` or `export-mem` bounds T's
///   shadow reservation `max(bounded_release_by, actual_unbounded_release)` even if another
///   resource is free or held by a shorter/unbounded lease — see `build_held_slot_deadlines` for
///   the monotonicity & starvation-freedom proof).
/// - Within a single resource, uses actual slot allocations in `allocs` (ignoring enclosed
///   zero-slot child tickets) and honors `exclusive` vs counting-pool slots.
/// - Accounts for earlier queued waiters on each resource without falsely treating surplus
///   counting slots as blocking, and checks whether T itself can backfill ahead of earlier
///   queued waiters before `t_fifo_all` so later tickets never steal a grantable or
///   deterministically-backfillable waiter's turn.
/// - Crucially (#1123): the backfill-shortcut check keeps older contending waiters with
///   `W(prev) = None` in `still_ahead_tickets` even past projected completion and refuses to jump
///   them, while held unbounded/overdue slots continue to clamp smoothly to `now_ep` via
///   `build_held_slot_deadlines`. An ungrantable multi-lock waiter behind a `W(prev) = None`
///   waiter therefore stays at its FIFO bound `t_fifo_all` instead of fabricating a phantom
///   `W(T) = None` and deadlocking backfill on unrelated free resources.
/// - Scheduling invariant & trade-off: every FIFO head on its resources (`t_fifo_all == t_held_all`)
///   never enters the shortcut. A previously admitted backfill can outlive
///   a predecessor that exits early, but cannot renew the lookahead cap.
///   A non-head waiter `T` queued behind a `W(prev) = None` waiter forfeits
///   protection of its *speculative future backfill* ahead of an even older bounded waiter (if
///   `prev` finishes early or has not yet polled to claim an already-grantable turn), falling back
///   at worst to `T`'s bounded FIFO turn.
/// - Returns `Some(deadline)` iff `deadline > now_ep`, or `None` when T could start immediately
///   (or its FIFO turn is blocked only by unbounded leases -> no conservative backfill past T).
fn pool_member_ready_time(
    ws: &Workspace,
    member: &str,
    pool: &ResourcePoolDef,
    held_by_res: &HashMap<String, Vec<f64>>,
    now_ep: f64,
) -> f64 {
    let cap = ws.resource_capacity(member);
    let need = if pool.exclusive_members || cap == 1 {
        cap
    } else {
        1
    };
    let rels = held_by_res.get(member).map(Vec::as_slice).unwrap_or(&[]);
    let mut ready = held_ready_time_on_res(cap, need, rels, now_ep);
    if let Some(comps) = pool.member_companions.get(member) {
        for c in comps {
            let c_cap = ws.resource_capacity(c);
            let c_rels = held_by_res.get(c.as_str()).map(Vec::as_slice).unwrap_or(&[]);
            let c_ready = held_ready_time_on_res(c_cap, c_cap, c_rels, now_ep);
            if c_ready > ready {
                ready = c_ready;
            }
        }
    }
    ready
}

#[cfg(test)]
fn compute_blocking_deadlines(
    ws: &Workspace,
    held: &[ResourceTicket],
    queued: &[ResourceTicket],
    allocs: &HashMap<i64, HashMap<String, Vec<i64>>>,
    before_seq: i64,
    now_ep: f64,
) -> HashMap<i64, Option<f64>> {
    let empty_drains = BTreeMap::new();
    compute_blocking_deadlines_with_drains(ws, held, queued, allocs, &empty_drains, before_seq, now_ep)
}

#[cfg(test)]
fn compute_blocking_deadlines_with_drains(
    ws: &Workspace,
    held: &[ResourceTicket],
    queued: &[ResourceTicket],
    allocs: &HashMap<i64, HashMap<String, Vec<i64>>>,
    drains: &BTreeMap<String, ResourceDrain>,
    before_seq: i64,
    now_ep: f64,
) -> HashMap<i64, Option<f64>> {
    let empty_pending = HashMap::new();
    compute_blocking_deadlines_core(
        ws,
        held,
        queued,
        allocs,
        drains,
        &empty_pending,
        before_seq,
        now_ep,
    )
}

#[allow(clippy::too_many_arguments)]
fn compute_blocking_deadlines_core(
    ws: &Workspace,
    held: &[ResourceTicket],
    queued: &[ResourceTicket],
    allocs: &HashMap<i64, HashMap<String, Vec<i64>>>,
    drains: &BTreeMap<String, ResourceDrain>,
    pending_drops: &PendingDropsMap,
    before_seq: i64,
    now_ep: f64,
) -> HashMap<i64, Option<f64>> {
    // FIFO occupancy runs through the projected finish. A shortcut must still
    // fit before the predecessor START, never inside its projected runtime.
    let mut finishes: HashMap<i64, f64> = HashMap::new();
    let mut starts: HashMap<i64, f64> = HashMap::new();
    // Event times are copied verbatim by the readiness sweeps. Carry one
    // absolute cap across a whole chain, including hops between pools.
    let mut caps: HashMap<u64, f64> = HashMap::new();
    let mut w: HashMap<i64, Option<f64>> = HashMap::new();
    let dead_fenced = dead_fenced_resources(held, allocs);
    let held_by_res = build_held_slot_deadlines(held, allocs, now_ep);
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
    let held_has_pool_count: HashSet<i64> = held
        .iter()
        .filter(|h| ticket_has_pool_count(&h.resources))
        .map(|h| h.seq)
        .collect();
    let handoff_allocs = strip_pending_drops_for_handoff(allocs, pending_drops);
    let held_allocs_with_rel: Vec<(f64, &HashMap<String, Vec<i64>>)> = handoff_allocs
        .iter()
        .filter(|(seq, _)| !held_has_pool_count.contains(seq))
        .map(|(seq, res_map)| (held_rel.get(seq).copied().unwrap_or(now_ep), res_map))
        .collect();

    // Precompute eligible members `E(P)` and their `ready(m)` times for every allocatable pool
    // (`claude #6`: drained & dead-fenced members are OMITTED from `E(P)` and NEVER enter `W(O)`!).
    let mut pool_eligible_ready: HashMap<&str, Vec<(String, f64)>> = HashMap::new();
    for (pool_name, pool) in ws.allocatable_pools() {
        let elig: Vec<(String, f64)> = pool_eligible_members(pool, drains, &dead_fenced)
            .into_iter()
            .map(|m| {
                let r = pool_member_ready_time(ws, &m, pool, &held_by_res, now_ep);
                (m, r)
            })
            .collect();
        pool_eligible_ready.insert(pool_name.as_str(), elig);
    }

    // Filter to FEASIBLE older queued tickets (`claude #4`, `codex #3`): infeasible tickets
    // (including corrupt `pool_allow_json`) reserve 0.
    let mut older_queued: Vec<&ResourceTicket> = queued
        .iter()
        .filter(|t| {
            t.seq < before_seq
                && t.pool_allow_corrupt_reason.is_none()
                && check_ticket_feasibility(
                    ws,
                    &t.resources,
                    t.exclusive,
                    false,
                    drains,
                    &dead_fenced,
                    &t.pool_allow,
                )
                .is_ok()
        })
        .collect();
    older_queued.sort_by_key(|t| t.seq);

    for (t_idx, &t) in older_queued.iter().enumerate() {
        let (t_concrete, t_pool_counts) = ws.parse_ticket_tokens(&t.resources);
        let t_has_pool_count = !t_pool_counts.is_empty();
        let prev_feasible_slice: Vec<&ResourceTicket> = older_queued[..t_idx]
            .iter()
            .copied()
            .filter(|prev| t.enclosing_gate_seq != Some(prev.seq))
            .collect();

        let mut t_held_all = now_ep;
        let mut t_fifo_all = now_ep;
        let mut per_res_prev: Vec<(String, Vec<(&ResourceTicket, f64)>)> =
            Vec::with_capacity(t_concrete.len());

        // 1. Concrete locks of `t`.
        for res in &t_concrete {
            let cap = ws.resource_capacity(res);
            let need = concrete_slots_needed_for_ticket(ws, res, t.exclusive, &t_pool_counts);
            let rels = held_by_res.get(res.as_str()).map(Vec::as_slice).unwrap_or(&[]);

            let r_held = held_ready_time_on_res(cap, need, rels, now_ep);
            if r_held > t_held_all {
                t_held_all = r_held;
            }

            let mut prev_waits: Vec<(&ResourceTicket, f64)> = Vec::new();
            for &prev in &prev_feasible_slice {
                let (p_concrete, _) = ws.parse_ticket_tokens(&prev.resources);
                if p_concrete.iter().any(|r| r == res) {
                    let prev_w = finishes.get(&prev.seq).copied().unwrap_or(now_ep);
                    prev_waits.push((prev, prev_w));
                }
            }

            let eff_held_for_t: &[(f64, &HashMap<String, Vec<i64>>)] = if t_has_pool_count {
                &[]
            } else {
                &held_allocs_with_rel
            };
            let r_fifo = fifo_ready_time_on_res(
                ws,
                res,
                cap,
                need,
                rels,
                eff_held_for_t,
                &prev_waits,
                now_ep,
            );
            if r_fifo > t_fifo_all {
                t_fifo_all = r_fifo;
            }
            per_res_prev.push((res.clone(), prev_waits));
        }

        // 2. Allocatable pools touched by `t` (either via `<pool>:N` OR via concrete pin/build slot
        //    on a pool member or companion).
        struct PoolPrevState<'a> {
            pool_name: &'a str,
            n_t: usize,
            pinned_t: BTreeSet<String>,
            touched_t: BTreeSet<String>,
            /// `(ticket, pinned_members, counted_demand, w_prev, is_soft_pin)`
            prev_pool: Vec<(&'a ResourceTicket, BTreeSet<String>, usize, f64, bool)>,
        }
        let mut per_pool_prev: Vec<PoolPrevState<'_>> = Vec::new();

        for (pool_name, pool) in ws.allocatable_pools() {
            let n_t = t_pool_counts.get(pool_name).copied().unwrap_or(0);
            let pinned_t = ticket_pinned_members_in_pool(&t_concrete, pool);
            let mut touched_t = pinned_t.clone();
            if n_t == 0 && touched_t.is_empty() {
                continue;
            }
            let Some(elig_ready) = pool_eligible_ready.get(pool_name.as_str()) else {
                continue;
            };
            let t_allow = t.pool_allow.get(pool_name);
            let elig_names: Vec<String> = elig_ready.iter().map(|(m, _)| m.clone()).collect();

            // Held-only pool ready time for `t` (using ONLY eligible allowed members).
            if n_t > 0 {
                // Pinned members (with companions) must be ready.
                for pm in &pinned_t {
                    if let Some((_, r)) = elig_ready.iter().find(|(m, _)| m == pm) {
                        if *r > t_held_all {
                            t_held_all = *r;
                        }
                    }
                }
                // Need `n_t` unpinned members from `allowed(E(P)) \ pinned_t`.
                let mut unpinned_rels: Vec<f64> = elig_ready
                    .iter()
                    .filter(|(m, _)| {
                        !pinned_t.contains(m)
                            && t_allow.is_none_or(|allow| allow.iter().any(|a| a == m))
                    })
                    .map(|(_, r)| *r)
                    .collect();
                unpinned_rels.sort_by(|a, b| a.total_cmp(b));
                if let Some(&nth_ready) = unpinned_rels.get(n_t - 1) {
                    if nth_ready > t_held_all {
                        t_held_all = nth_ready;
                    }
                }
            }

            // Older feasible pool waiters active against `t` (honoring `claude G` + soft concrete pins).
            let pool_contention = active_older_pool_waiters_for(
                ws,
                pool_name,
                pool,
                n_t,
                &touched_t,
                &prev_feasible_slice,
                &elig_names,
            );
            let mut prev_pool: Vec<(&ResourceTicket, BTreeSet<String>, usize, f64, bool)> =
                pool_contention
                    .contending
                    .into_iter()
                    .map(|(p, pins, pn)| {
                        let pw = finishes.get(&p.seq).copied().unwrap_or(now_ep);
                        (p, pins, pn, pw, false)
                    })
                    .collect();
            for (p, pins) in pool_contention.soft_pin_waiters {
                let pw = finishes.get(&p.seq).copied().unwrap_or(now_ep);
                prev_pool.push((p, pins, 0, pw, true));
            }

            // FIFO ready time on pool `P`.
            if !prev_pool.is_empty() || n_t > 0 {
                let mut cand = Vec::with_capacity(elig_ready.len() + prev_pool.len() + 1);
                cand.push(now_ep);
                for &(_, r) in elig_ready {
                    cand.push(r);
                }
                for &(_, _, _, pw, _) in &prev_pool {
                    cand.push(pw);
                }
                sort_dedup_times(&mut cand);

                let mut r_fifo_pool = now_ep;
                for time in cand {
                    let free_at: Vec<&str> = elig_ready
                        .iter()
                        .filter(|(_, r)| *r <= time)
                        .map(|(m, _)| m.as_str())
                        .collect();
                    let ahead_at: Vec<&(&ResourceTicket, BTreeSet<String>, usize, f64, bool)> =
                        prev_pool
                            .iter()
                            .filter(|&&(_, _, _, pw, _)| pw > time)
                            .collect();
                    let ok = pool_surplus_ok_at_time(
                        &elig_names,
                        &free_at,
                        &ahead_at,
                        pool_name,
                        n_t,
                        &pinned_t,
                        &touched_t,
                        t_allow.map(Vec::as_slice),
                        true,
                    );
                    if ok {
                        r_fifo_pool = time;
                        break;
                    }
                }
                if r_fifo_pool > t_fifo_all {
                    t_fifo_all = r_fifo_pool;
                }
            }

            if n_t > 0 {
                // Keep touched_t for backfill shortcut checks.
                touched_t = pinned_t.clone();
            }
            per_pool_prev.push(PoolPrevState {
                pool_name: pool_name.as_str(),
                n_t,
                pinned_t,
                touched_t,
                prev_pool,
            });
        }

        // 3. Backfill shortcut check for `t` (preserving `#1123`: older contending waiters with
        //    W(prev) == None remain blocking). A FIFO finish projected from
        //    enqueue time does not prove a predecessor behind an unbounded
        //    holder can start, let alone finish, before this shortcut.
        let mut w_val = t_fifo_all;
        let mut w_val_budget_exceeded = false;
        if t_fifo_all > t_held_all && !t.is_gate && !t.no_backfill {
            if let Some(m) = t.max_run_secs.filter(|&m| m >= 0) {
                let dur = (m as f64) + (t.stop_grace_secs.max(0) as f64) + 5.0;
                let mut cand_times = vec![t_held_all];
                for (res, prev_waits) in &per_res_prev {
                    if let Some(rels) = held_by_res.get(res.as_str()) {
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
                for pp in &per_pool_prev {
                    if let Some(elig_ready) = pool_eligible_ready.get(pp.pool_name) {
                        for &(_, r) in elig_ready {
                            if r > t_held_all && r < t_fifo_all {
                                cand_times.push(r);
                            }
                        }
                    }
                    for &(_, _, _, w_prev, _) in &pp.prev_pool {
                        if w_prev > t_held_all && w_prev < t_fifo_all {
                            cand_times.push(w_prev);
                        }
                    }
                }
                sort_dedup_times(&mut cand_times);
                for cand_t in cand_times {
                    let held_at_t: Vec<&HashMap<String, Vec<i64>>> = if t_has_pool_count {
                        Vec::new()
                    } else {
                        held_allocs_with_rel
                            .iter()
                            .filter(|&&(r, _)| r > cand_t)
                            .map(|&(_, m)| m)
                            .collect()
                    };
                    let concrete_ok = per_res_prev.iter().all(|(res, prev_waits)| {
                        let cap = ws.resource_capacity(res);
                        let need =
                            concrete_slots_needed_for_ticket(ws, res, t.exclusive, &t_pool_counts);
                        let rels = held_by_res.get(res.as_str()).map(Vec::as_slice).unwrap_or(&[]);
                        let still_held = rels.iter().filter(|&&r| r > cand_t).count();
                        let free_at = cap.saturating_sub(still_held);
                        if free_at < need {
                            return false;
                        }
                        let still_ahead_tickets: Vec<&ResourceTicket> = prev_waits
                            .iter()
                            .filter(|&&(prev, finish)| starts[&prev.seq] <= now_ep || finish > cand_t)
                            .map(|&(prev, _)| prev)
                            .collect();
                        let (still_ahead, contending_seqs) = effective_reservation_on_res(
                            ws,
                            res,
                            cap,
                            &still_ahead_tickets,
                            &held_at_t,
                        );
                        if free_at >= need.saturating_add(still_ahead) {
                            return true;
                        }
                        prev_waits
                            .iter()
                            .filter(|&&(prev, _)| contending_seqs.contains(&prev.seq))
                            .all(|&(prev, _)| cand_t + dur <= starts[&prev.seq])
                    });
                    if !concrete_ok {
                        continue;
                    }
                    let mut pools_blocked = false;
                    let mut pools_budget_exceeded = false;
                    for pp in &per_pool_prev {
                        let Some(elig_ready) = pool_eligible_ready.get(pp.pool_name) else {
                            continue;
                        };
                        let free_at: Vec<&str> = elig_ready
                            .iter()
                            .filter(|(_, r)| *r <= cand_t)
                            .map(|(m, _)| m.as_str())
                            .collect();
                        if pp.n_t > 0 {
                            let t_allow = t.pool_allow.get(pp.pool_name);
                            let pins_ready =
                                pp.pinned_t.iter().all(|pm| free_at.contains(&pm.as_str()));
                            let free_unpinned = free_at
                                .iter()
                                .filter(|m| {
                                    !pp.pinned_t.contains(**m)
                                        && t_allow.is_none_or(|allow| allow.iter().any(|a| a == **m))
                                })
                                .count();
                            if !pins_ready || free_unpinned < pp.n_t {
                                pools_blocked = true;
                                break;
                            }
                        }
                        let ahead: Vec<&(&ResourceTicket, BTreeSet<String>, usize, f64, bool)> = pp
                            .prev_pool
                            .iter()
                            .filter(|&&(prev, _, _, finish, _)| {
                                starts[&prev.seq] <= now_ep || finish > cand_t
                            })
                            .collect();
                        if ahead.is_empty() {
                            continue;
                        }
                        let elig_names: Vec<String> =
                            elig_ready.iter().map(|(m, _)| m.clone()).collect();
                        let t_allow = t.pool_allow.get(pp.pool_name).map(Vec::as_slice);
                        let surplus_ok = pool_surplus_ok_at_time(
                            &elig_names,
                            &free_at,
                            &ahead,
                            pp.pool_name,
                            pp.n_t,
                            &pp.pinned_t,
                            &pp.touched_t,
                            t_allow,
                            false,
                        );
                        if surplus_ok {
                            continue;
                        }
                        let pool_outcome = if pp.n_t == 0 {
                            if ahead
                                .iter()
                                .filter(|&&(_, _, _, _, is_soft)| !*is_soft)
                                .all(|&&(prev, _, _, _, _)| cand_t + dur <= starts[&prev.seq])
                            {
                                SharedSubsetSearch::Found
                            } else {
                                SharedSubsetSearch::ExhaustedNone
                            }
                        } else if let Some(pool) = ws.allocatable_pool(pp.pool_name) {
                            counted_pool_backfill_clears_ahead(
                                ws,
                                pp.pool_name,
                                pool,
                                &elig_names,
                                &free_at,
                                &ahead,
                                &prev_feasible_slice,
                                &starts,
                                &finishes,
                                now_ep,
                                cand_t,
                                dur,
                                pp.n_t,
                                &pp.pinned_t,
                                &t.pool_prefer,
                                t_allow,
                            )
                        } else {
                            SharedSubsetSearch::Found
                        };
                        match pool_outcome {
                            SharedSubsetSearch::Found => {}
                            SharedSubsetSearch::ExhaustedNone => {
                                pools_blocked = true;
                                break;
                            }
                            SharedSubsetSearch::BudgetExceeded => {
                                pools_budget_exceeded = true;
                            }
                        }
                    }
                    if !pools_blocked {
                        // On `BudgetExceeded`, a valid shared allocation may exist beyond the DFS
                        // visit cap. Keeping `w_val = cand_t` fails closed on `W(t)` (earliest
                        // start lower bound) so younger tickets cannot jump ahead of `t`, while
                        // `w_val_budget_exceeded` suppresses `#1326` projected-finish occupancy
                        // below so an unverified shortcut never inflates `finishes[t]` or `caps`.
                        w_val = cand_t;
                        w_val_budget_exceeded = pools_budget_exceeded;
                        break;
                    }
                }
            }
        }

        starts.insert(t.seq, w_val);
        // Never re-anchor to wall time or a younger backfill's release.
        // Otherwise early completion followed by alternating backfills on
        // different locks could continually renew a waiter's window.
        const LOOKAHEAD_SECS: f64 = 1800.0;
        let finish = if w_val_budget_exceeded {
            w_val
        } else {
            let cap = if w_val == now_ep {
                chrono::DateTime::parse_from_rfc3339(&t.created_at)
                    .ok()
                    .map(|dt| dt.timestamp() as f64)
                    .filter(|&created| created <= now_ep)
                    .map(|created| created + LOOKAHEAD_SECS)
                    .unwrap_or(now_ep)
            } else if let Some(&inherited) = caps.get(&w_val.to_bits()) {
                inherited
            } else if held_rel.iter().any(|(&seq, &rel)| seq < t.seq && rel == w_val) {
                w_val + LOOKAHEAD_SECS
            } else {
                w_val
            };
            let f = match t.max_run_secs {
                Some(m) if m >= 0 && !t.no_backfill && !t.is_gate => {
                    let dur = m as f64 + t.stop_grace_secs.max(0) as f64 + 5.0;
                    (w_val + dur).min(cap).max(w_val)
                }
                _ => w_val,
            };
            if f > w_val {
                caps.entry(f.to_bits())
                    .and_modify(|old| *old = old.min(cap))
                    .or_insert(cap);
            }
            f
        };
        finishes.insert(t.seq, finish);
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
#[cfg(test)]
fn compute_hol_blockers(
    ws: &Workspace,
    held: &[ResourceTicket],
    queued: &[ResourceTicket],
    allocs: &HashMap<i64, HashMap<String, Vec<i64>>>,
    now_ep: f64,
) -> HashMap<String, HolBlockerInfo> {
    let empty_drains = BTreeMap::new();
    compute_hol_blockers_with_drains(ws, held, queued, allocs, &empty_drains, now_ep)
}

#[cfg(test)]
fn compute_hol_blockers_with_drains(
    ws: &Workspace,
    held: &[ResourceTicket],
    queued: &[ResourceTicket],
    allocs: &HashMap<i64, HashMap<String, Vec<i64>>>,
    drains: &BTreeMap<String, ResourceDrain>,
    now_ep: f64,
) -> HashMap<String, HolBlockerInfo> {
    let empty_pending = HashMap::new();
    compute_hol_blockers_core(ws, held, queued, allocs, drains, &empty_pending, now_ep)
}

fn compute_hol_blockers_core(
    ws: &Workspace,
    held: &[ResourceTicket],
    queued: &[ResourceTicket],
    allocs: &HashMap<i64, HashMap<String, Vec<i64>>>,
    drains: &BTreeMap<String, ResourceDrain>,
    pending_drops: &PendingDropsMap,
    now_ep: f64,
) -> HashMap<String, HolBlockerInfo> {
    let mut out: HashMap<String, HolBlockerInfo> = HashMap::new();
    if queued.is_empty() {
        return out;
    }

    let dead_fenced = dead_fenced_resources(held, allocs);
    let mut used_by_res: HashMap<&str, usize> = HashMap::new();
    for res_map in allocs.values() {
        for (res, slots) in res_map {
            *used_by_res.entry(res.as_str()).or_insert(0) += slots.len();
        }
    }

    let mut sorted_queued: Vec<&ResourceTicket> = queued
        .iter()
        .filter(|t| {
            t.pool_allow_corrupt_reason.is_none()
                && check_ticket_feasibility(
                    ws,
                    &t.resources,
                    t.exclusive,
                    false,
                    drains,
                    &dead_fenced,
                    &t.pool_allow,
                )
                .is_ok()
        })
        .collect();
    sorted_queued.sort_by_key(|t| t.seq);

    let w_map = compute_blocking_deadlines_core(
        ws,
        held,
        queued,
        allocs,
        drains,
        pending_drops,
        i64::MAX,
        now_ep,
    );

    let held_has_pool_count: HashSet<i64> = held
        .iter()
        .filter(|h| ticket_has_pool_count(&h.resources))
        .map(|h| h.seq)
        .collect();
    let handoff_allocs = strip_pending_drops_for_handoff(allocs, pending_drops);
    let active_held_allocs: Vec<&HashMap<String, Vec<i64>>> = handoff_allocs
        .iter()
        .filter(|(seq, _)| !held_has_pool_count.contains(seq))
        .map(|(_, m)| m)
        .collect();
    let mut queued_by_res: HashMap<&str, Vec<&ResourceTicket>> = HashMap::new();
    for t in &sorted_queued {
        for r in &t.resources {
            if parse_pool_count_token(r).is_some() {
                continue;
            }
            queued_by_res.entry(r.as_str()).or_default().push(*t);
        }
    }

    for (res_name, q_list) in queued_by_res {
        let cap = ws.resource_capacity(res_name);
        if drains.contains_key(res_name) || dead_fenced.get(res_name).copied().unwrap_or(0) >= cap {
            continue;
        }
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
            if let Some((pool_name, count)) = parse_pool_count_token(other) {
                if let Some(pool) = ws.allocatable_pool(pool_name) {
                    let (head_concrete, _) = ws.parse_ticket_tokens(&head.resources);
                    let head_pins = ticket_pinned_members_in_pool(&head_concrete, pool);
                    let head_allow = head.pool_allow.get(pool_name);
                    let free_members = pool_free_members(ws, pool, allocs, drains, &dead_fenced)
                        .into_iter()
                        .filter(|m| {
                            !head_pins.contains(m)
                                && head_allow.is_none_or(|allow| allow.iter().any(|a| a == m))
                        })
                        .count();
                    if free_members < count {
                        waiting_on.push(other.clone());
                    }
                }
                continue;
            }
            let other_cap = ws.resource_capacity(other);
            let other_used = *used_by_res.get(other.as_str()).unwrap_or(&0);
            let other_free = other_cap.saturating_sub(other_used);
            let head_need_other = slots_needed(head.exclusive, other_cap);
            let prev_on_other: Vec<&ResourceTicket> = sorted_queued
                .iter()
                .copied()
                .take_while(|prev| prev.seq < head.seq)
                .filter(|prev| {
                    head.enclosing_gate_seq != Some(prev.seq) && prev.resources.contains(other)
                })
                .collect();
            let reserved_before_head = effective_reserved_slots_on_res(
                ws,
                other,
                other_cap,
                &prev_on_other,
                &active_held_allocs,
            );
            if other_free < head_need_other.saturating_add(reserved_before_head) {
                waiting_on.push(other.clone());
            }
        }
        if waiting_on.is_empty() {
            continue;
        }

        let multi_waiters: Vec<&ResourceTicket> = q_list
            .iter()
            .copied()
            .filter(|t| t.resources.iter().any(|r| r.as_str() != res_name))
            .collect();
        let reserved_slots = effective_reserved_slots_on_res(
            ws,
            res_name,
            cap,
            &multi_waiters,
            &active_held_allocs,
        )
        .min(free);
        let (all_reserved, mut contending_seqs) =
            effective_reservation_on_res(ws, res_name, cap, &q_list, &active_held_allocs);
        let mut bypass_free_slots = free.saturating_sub(all_reserved);

        // A concrete probe must clear both the concrete FIFO and any count
        // reservation that would lose a required member to this probe.
        let mut has_pool_waiters = false;
        if let Some((name, pool, member)) = ws.pool_owning_resource(res_name) {
            let touched = BTreeSet::from([member.to_string()]);
            let eligible = pool_eligible_members(pool, drains, &dead_fenced);
            let older = active_older_pool_waiters_for(
                ws, name, pool, 0, &touched, &sorted_queued, &eligible,
            );
            has_pool_waiters = !older.contending.is_empty();
            if has_pool_waiters
                && !older.allows_surplus(ws, pool, &eligible, &touched, &used_by_res)
            {
                if bypass_free_slots > 0 {
                    // The concrete queue alone has surplus (grant Part B).
                    contending_seqs.clear();
                    bypass_free_slots = 0;
                }
                contending_seqs.extend(older.contending.iter().map(|(t, _, _)| t.seq));
            }
        }

        let earliest_start_epoch = contending_seqs
            .iter()
            .try_fold(f64::INFINITY, |deadline, seq| {
                w_map.get(seq).copied().flatten().map(|ep| deadline.min(ep))
            })
            .filter(|ep| ep.is_finite())
            .map(|ep| ep.floor() as i64)
            .filter(|&epoch| {
                // The grant guard can veto a probe even before every hard
                // deadline: it may steal surplus from a grantable soft pin.
                // Reuse the read-only guard for mixed pool queues only.
                let run = (epoch as f64 - now_ep).floor() - 5.0;
                !has_pool_waiters || run < 1.0 || evaluate_grant_eligibility_core(
                    ws, i64::MAX, &[res_name.to_owned()], false, false,
                    Some(run as u64), false, 0, false, &HashSet::new(),
                    held, queued, allocs, drains, pending_drops, &[], &BTreeMap::new(), now_ep, true,
                ).is_some()
            });
        out.insert(
            res_name.to_string(),
            HolBlockerInfo {
                head_seq: head.seq,
                head_owner: head.owner.clone(),
                waiting_on,
                blocked_behind: q_list.len().saturating_sub(1),
                earliest_start_epoch,
                reserved_slots,
                bypass_free_slots,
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
    let drains = load_drains(conn).unwrap_or_default();
    let pending_drops = load_partial_release_dropping(conn).unwrap_or_default();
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
    compute_hol_blockers_core(ws, &held, &queued, &allocs, &drains, &pending_drops, now_epoch())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OrdinaryReleaseOutcome {
    /// Ticket was released (or already released / reassigned / non-local fence preserved).
    ReleasedOrPreserved,
    /// Atomically observed durable cancellation (`cancel_requested` or `terminate_requested`) on
    /// the owning non-`remote_supervised` job inside `BEGIN IMMEDIATE`; ticket was kept held with
    /// provisional teardown fence so caller MUST run full container/workload teardown.
    CancelledRequiresTeardown,
    /// Final teardown release observed an active `resource_partial_releases` reservation inside
    /// `BEGIN IMMEDIATE`; ticket, allocations, and reservation were preserved and fenced.
    PreservedActivePartialRelease,
}

#[cfg(test)]
fn release_ticket_once(conn: &mut Connection, seq: i64) -> Result<()> {
    release_ticket_once_inner(conn, seq, None, None, None).map(|_| ())
}

fn release_ticket_once_inner(
    conn: &mut Connection,
    seq: i64,
    clear_teardown_fence_for_pid: Option<i64>,
    guard_durable_cancel_for_pid: Option<i64>,
    _ws_for_partial_policy: Option<&Workspace>,
) -> Result<OrdinaryReleaseOutcome> {
    struct TicketReleaseRow {
        state: String,
        pid: i64,
        fenced_job_id: Option<i64>,
        fence_reason: Option<String>,
        job_id: Option<i64>,
    }
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let row: Option<TicketReleaseRow> = tx
        .query_row(
            "SELECT state, pid, fenced_job_id, fence_reason, job_id FROM resource_tickets WHERE seq = ?1",
            params![seq],
            |r| {
                Ok(TicketReleaseRow {
                    state: r.get(0)?,
                    pid: r.get(1)?,
                    fenced_job_id: r.get(2)?,
                    fence_reason: r.get(3)?,
                    job_id: r.get(4)?,
                })
            },
        )
        .optional()?;
    let Some(TicketReleaseRow {
        state,
        pid,
        fenced_job_id,
        fence_reason,
        job_id,
    }) = row
    else {
        tx.commit()?;
        return Ok(OrdinaryReleaseOutcome::ReleasedOrPreserved);
    };
    if state == "released" {
        tx.commit()?;
        return Ok(OrdinaryReleaseOutcome::ReleasedOrPreserved);
    }
    let is_provisional_teardown =
        fence_reason.as_deref().map(str::trim) == Some(TEARDOWN_IN_PROGRESS_FENCE);
    let has_partial_release: bool = tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM resource_partial_releases WHERE ticket_seq = ?1)",
            params![seq],
            |r| r.get(0),
        )
        .unwrap_or(false);
    if let Some(expected_pid) = clear_teardown_fence_for_pid {
        if state != "held" || pid != expected_pid {
            // Ownership no longer matches this supervisor (e.g. force-released or reassigned).
            tx.commit()?;
            return Ok(OrdinaryReleaseOutcome::ReleasedOrPreserved);
        }
        if fenced_job_id.is_some() {
            // Job-level durable fence (e.g. `retain_local_hardware_on_stop`) MUST stay held;
            // clear only the provisional teardown marker if it was set by this teardown.
            if is_provisional_teardown {
                tx.execute(
                    "UPDATE resource_tickets
                        SET fence_reason = NULL,
                            release_by_epoch = NULL
                      WHERE seq = ?1 AND state = 'held' AND pid = ?2",
                    params![seq, expected_pid],
                )?;
            } else {
                tx.execute(
                    "UPDATE resource_tickets SET release_by_epoch = NULL WHERE seq = ?1",
                    params![seq],
                )?;
            }
            tx.commit()?;
            return Ok(OrdinaryReleaseOutcome::ReleasedOrPreserved);
        }
        if is_provisional_teardown || fence_reason.as_deref().is_none_or(|r| r.trim().is_empty()) {
            if has_partial_release {
                // Never delete an unresolved partial-release reservation or its allocations during
                // final release, regardless of lock fail-closed policy (Review #6148/#6153
                // [BLOCKER 3]): explicit `--container` creates a reservation even on ordinary
                // remote build locks such as `maxq-build`.
                tx.execute(
                    "UPDATE resource_tickets
                        SET release_by_epoch = NULL,
                            fence_reason = ?1
                      WHERE seq = ?2 AND state = 'held' AND pid = ?3",
                    params![
                        "unresolved partial release reservation remained active during teardown",
                        seq,
                        expected_pid,
                    ],
                )?;
                tx.commit()?;
                return Ok(OrdinaryReleaseOutcome::PreservedActivePartialRelease);
            }
            reparent_nested_children_raw(&tx, seq)?;
            tx.execute(
                "DELETE FROM resource_allocations WHERE ticket_seq = ?1",
                params![seq],
            )?;
            tx.execute(
                "UPDATE resource_tickets
                    SET fence_reason = NULL,
                        release_by_epoch = NULL,
                        state = 'released',
                        released_at = ?1
                  WHERE seq = ?2 AND state = 'held' AND pid = ?3",
                params![now_iso(), seq, expected_pid],
            )?;
            tx.commit()?;
            return Ok(OrdinaryReleaseOutcome::ReleasedOrPreserved);
        }
        // Non-provisional fence_reason is still set -> preserve fence!
        tx.execute(
            "UPDATE resource_tickets SET release_by_epoch = NULL WHERE seq = ?1",
            params![seq],
        )?;
        tx.commit()?;
        return Ok(OrdinaryReleaseOutcome::ReleasedOrPreserved);
    }
    if let Some(expected_pid) = guard_durable_cancel_for_pid {
        if state != "held" || pid != expected_pid {
            tx.commit()?;
            return Ok(OrdinaryReleaseOutcome::ReleasedOrPreserved);
        }
        if has_partial_release {
            // An in-flight partial release is verifying teardown out of lock; escalate normal
            // exit into full teardown so locks are never freed underneath a running container.
            tx.execute(
                "UPDATE resource_tickets
                    SET release_by_epoch = NULL,
                        fence_reason = COALESCE(NULLIF(TRIM(fence_reason), ''), ?1)
                  WHERE seq = ?2 AND state = 'held' AND pid = ?3",
                params![TEARDOWN_IN_PROGRESS_FENCE, seq, expected_pid],
            )?;
            tx.commit()?;
            return Ok(OrdinaryReleaseOutcome::CancelledRequiresTeardown);
        }
        if let Some(jid) = job_id.or(fenced_job_id) {
            let local_job_cancelled = tx
                .query_row(
                    "SELECT exec_mode, cancel_requested, terminate_requested FROM jobs WHERE id = ?1",
                    params![jid],
                    |r| {
                        Ok((
                            r.get::<_, Option<String>>(0)?,
                            r.get::<_, i64>(1)?,
                            r.get::<_, i64>(2)?,
                        ))
                    },
                )
                .optional()?
                .is_some_and(|(mode, cancel_req, term_req)| {
                    mode.as_deref() != Some("remote_supervised")
                        && (cancel_req != 0 || term_req != 0)
                });
            if local_job_cancelled {
                // Atomically keep the ticket held and provisionally fenced for teardown so a
                // child that trapped SIGTERM and exited 0 before supervisor signal delivery can
                // never skip container/GPU teardown or prematurely release the lease.
                tx.execute(
                    "UPDATE resource_tickets
                        SET release_by_epoch = NULL,
                            fence_reason = COALESCE(fence_reason, ?1)
                      WHERE seq = ?2 AND state = 'held' AND pid = ?3",
                    params![TEARDOWN_IN_PROGRESS_FENCE, seq, expected_pid],
                )?;
                tx.commit()?;
                return Ok(OrdinaryReleaseOutcome::CancelledRequiresTeardown);
            }
        }
    }
    if is_ticket_fenced(fenced_job_id, fence_reason.as_deref()) || has_partial_release {
        // Durably fenced ticket (including provisional `'teardown in progress'` or an active
        // partial release reservation): ordinary release MUST NOT drop the allocation. Clear any
        // bounded release deadline so backfill cannot assume a bogus completion time.
        tx.execute(
            "UPDATE resource_tickets SET release_by_epoch = NULL WHERE seq = ?1",
            params![seq],
        )?;
        tx.commit()?;
        return Ok(OrdinaryReleaseOutcome::ReleasedOrPreserved);
    }
    reparent_nested_children_raw(&tx, seq)?;
    tx.execute("DELETE FROM resource_allocations WHERE ticket_seq = ?1", params![seq])?;
    tx.execute(
        "UPDATE resource_tickets SET state = 'released', released_at = ?1 WHERE seq = ?2 AND state != 'released'",
        params![now_iso(), seq],
    )?;
    tx.commit()?;
    Ok(OrdinaryReleaseOutcome::ReleasedOrPreserved)
}

fn release_ticket_with_budget_inner(
    conn: &mut Connection,
    seq: i64,
    max_retries: u32,
    max_total_wait: Duration,
    clear_teardown_fence_for_pid: Option<i64>,
    guard_durable_cancel_for_pid: Option<i64>,
    ws_for_partial_policy: Option<&Workspace>,
) -> Result<OrdinaryReleaseOutcome> {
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
            release_ticket_once_inner(
                guard.conn(),
                seq,
                clear_teardown_fence_for_pid,
                guard_durable_cancel_for_pid,
                ws_for_partial_policy,
            )
        },
    )
}

fn release_ticket_with_budget(
    conn: &mut Connection,
    seq: i64,
    max_retries: u32,
    max_total_wait: Duration,
) -> Result<()> {
    release_ticket_with_budget_inner(conn, seq, max_retries, max_total_wait, None, None, None).map(|_| ())
}

pub fn release_ticket(conn: &mut Connection, seq: i64) -> Result<()> {
    release_ticket_with_budget(conn, seq, RELEASE_BUSY_MAX_RETRIES, RELEASE_BUSY_MAX_WAIT)
}

fn release_ticket_guarding_cancellation(
    conn: &mut Connection,
    seq: i64,
    expected_pid: i64,
) -> Result<OrdinaryReleaseOutcome> {
    release_ticket_with_budget_inner(
        conn,
        seq,
        RELEASE_BUSY_MAX_RETRIES,
        RELEASE_BUSY_MAX_WAIT,
        None,
        Some(expected_pid),
        None,
    )
}

fn release_ticket_after_confirmed_teardown_with_ws(
    ws: Option<&Workspace>,
    conn: &mut Connection,
    seq: i64,
    expected_pid: i64,
) -> Result<OrdinaryReleaseOutcome> {
    release_ticket_with_budget_inner(
        conn,
        seq,
        RELEASE_BUSY_MAX_RETRIES,
        RELEASE_BUSY_MAX_WAIT,
        Some(expected_pid),
        None,
        ws,
    )
}

#[cfg(test)]
fn release_ticket_after_confirmed_teardown(
    conn: &mut Connection,
    seq: i64,
    expected_pid: i64,
) -> Result<OrdinaryReleaseOutcome> {
    release_ticket_after_confirmed_teardown_with_ws(None, conn, seq, expected_pid)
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
        "DELETE FROM resource_partial_releases WHERE ticket_seq = ?1",
        params![seq],
    )?;
    reparent_nested_children_raw(conn, seq)?;
    conn.execute(
        "DELETE FROM resource_allocations WHERE ticket_seq = ?1",
        params![seq],
    )?;
    conn.execute(
        "UPDATE resource_tickets
            SET fenced_job_id = NULL,
                fence_reason = NULL,
                state = 'released',
                released_at = COALESCE(released_at, ?1),
                release_by_epoch = NULL
          WHERE seq = ?2 AND state != 'released'",
        params![now_iso(), seq],
    )?;
    Ok(())
}

/// Return `true` ONLY when ticket `seq` is still `state = 'held'` and owned by `expected_pid`.
/// Used throughout teardown verification (entry, every polling iteration, and immediately before
/// every `docker stop`) so a forcibly released ticket never touches the next owner's workload.
pub(crate) fn ticket_still_held_by_pid(
    conn: &Connection,
    seq: i64,
    expected_pid: i64,
) -> Result<bool> {
    crate::db::retry_sqlite_busy_bounded_with_sleep(
        TIMEOUT_CLEANUP_MAX_RETRIES,
        TIMEOUT_CLEANUP_MAX_WAIT,
        crate::db::SQLITE_BUSY_RETRY_BASE,
        crate::db::SQLITE_BUSY_RETRY_MAX,
        make_resource_retry_sleep(),
        || {
            let row: Option<(String, Option<i64>)> = conn
                .query_row(
                    "SELECT state, pid FROM resource_tickets WHERE seq = ?1",
                    params![seq],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?;
            Ok(matches!(row, Some((state, Some(pid))) if state == "held" && pid == expected_pid))
        },
    )
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RetiredContainer {
    pub name: String,
    pub ssh_host: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ContainerBinding<'a> {
    pub resource: Option<&'a str>,
    pub ssh_host: Option<&'a str>,
}

#[derive(Debug, Clone)]
struct PendingPartialRelease {
    token: String,
    dropping_resources: Vec<String>,
    corrupt: bool,
}

#[derive(Debug, Clone)]
struct TeardownFenceSnapshot {
    resources: Vec<String>,
    allocated_slots: BTreeMap<String, Vec<i64>>,
    partial_dropping_corrupt: bool,
    pending_partial_release: Option<PendingPartialRelease>,
    retired_containers: Vec<RetiredContainer>,
}

fn load_retired_containers_in_tx(
    ws: &Workspace,
    tx: &rusqlite::Transaction<'_>,
    seq: i64,
) -> Result<Vec<RetiredContainer>> {
    let mut stmt = tx.prepare(
        "SELECT details_json
           FROM events
          WHERE kind = 'resource.partial_release'
            AND json_extract(details_json, '$.ticket_seq') = ?1",
    )?;
    let mut out: Vec<RetiredContainer> = Vec::new();
    for row in stmt.query_map(params![seq], |r| r.get::<_, Option<String>>(0))? {
        let Some(raw) = row? else {
            continue;
        };
        let Ok(val) = serde_json::from_str::<serde_json::Value>(&raw) else {
            continue;
        };
        let Some(container) = val
            .get("container")
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        let has_explicit_hosts = val.get("retired_container_hosts").is_some()
            || val.get("retired_container_local").is_some();
        if has_explicit_hosts {
            if let Some(arr) = val
                .get("retired_container_hosts")
                .and_then(serde_json::Value::as_array)
            {
                for item in arr {
                    if let Some(h) = item.as_str().map(str::trim).filter(|s| !s.is_empty()) {
                        out.push(RetiredContainer {
                            name: container.to_string(),
                            ssh_host: Some(ws.canonicalize_host_name(h)),
                        });
                    }
                }
            }
            if val
                .get("retired_container_local")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false)
            {
                out.push(RetiredContainer {
                    name: container.to_string(),
                    ssh_host: None,
                });
            }
        } else if let Some(dropped) = val
            .get("dropped_resources")
            .and_then(serde_json::Value::as_array)
        {
            for item in dropped {
                if let Some(r) = item.as_str().map(str::trim).filter(|s| !s.is_empty()) {
                    out.push(RetiredContainer {
                        name: container.to_string(),
                        ssh_host: resource_owner_host(ws, r),
                    });
                }
            }
        }
    }
    Ok(out)
}

/// Atomically clear `release_by_epoch` and record the provisional `'teardown in progress'` fence
/// for a held ticket owned by `expected_pid`, while snapshotting its CURRENT live allocations
/// (never the original grant) inside the same `IMMEDIATE` transaction.
/// Returns:
/// - `Ok(Some(snapshot))` when fenced and snapshotted cleanly;
/// - `Ok(None)` when the ticket is no longer held by `expected_pid`;
/// - `Err(_)` on any DB/state/parse inconsistency (caller MUST fail closed and NEVER fall back to
///   the original grant vector).
fn mark_ticket_teardown_in_progress_and_snapshot(
    ws: &Workspace,
    conn: &mut Connection,
    seq: i64,
    expected_pid: i64,
) -> Result<Option<TeardownFenceSnapshot>> {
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
            let row: Option<(String, i64, Option<i64>, Option<String>)> = tx
                .query_row(
                    "SELECT state, pid, enclosing_gate_seq, granted_resources_json
                       FROM resource_tickets
                      WHERE seq = ?1",
                    params![seq],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                )
                .optional()?;
            let Some((state, pid, enclosing_gate_seq, granted_resources_json)) = row else {
                tx.commit()?;
                return Ok(None);
            };
            if state != "held" || pid != expected_pid {
                tx.commit()?;
                return Ok(None);
            }
            let changed = tx.execute(
                "UPDATE resource_tickets
                    SET release_by_epoch = NULL,
                        fence_reason = COALESCE(NULLIF(TRIM(fence_reason), ''), ?1)
                  WHERE seq = ?2 AND state = 'held' AND pid = ?3",
                params![TEARDOWN_IN_PROGRESS_FENCE, seq, expected_pid],
            )?;
            if changed != 1 {
                tx.commit()?;
                return Ok(None);
            }
            let allocated_slots = load_ticket_allocations_map_in_tx(&tx, seq)?;
            let partial_row: Option<(String, String)> = tx
                .query_row(
                    "SELECT token, dropping_resources_json FROM resource_partial_releases WHERE ticket_seq = ?1",
                    params![seq],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?;
            let pending_partial_release = partial_row.map(|(token, raw)| {
                match serde_json::from_str::<Vec<String>>(&raw) {
                    Ok(dropping_resources) => PendingPartialRelease {
                        token,
                        dropping_resources,
                        corrupt: false,
                    },
                    Err(_) => PendingPartialRelease {
                        token,
                        dropping_resources: Vec::new(),
                        corrupt: true,
                    },
                }
            });
            let partial_dropping_corrupt = pending_partial_release
                .as_ref()
                .is_some_and(|p| p.corrupt);
            let retired_containers = load_retired_containers_in_tx(ws, &tx, seq)?;

            let mut resources: Vec<String> = if !allocated_slots.is_empty() {
                allocated_slots.keys().cloned().collect()
            } else if enclosing_gate_seq.is_some() {
                let Some(granted_raw) = granted_resources_json.as_deref() else {
                    bail!(
                        "nested held ticket #{seq} is missing granted_resources_json for teardown snapshot"
                    );
                };
                let parsed: Vec<String> = serde_json::from_str(granted_raw).with_context(|| {
                    format!(
                        "nested held ticket #{seq} has corrupt granted_resources_json during teardown snapshot"
                    )
                })?;
                if parsed.is_empty() {
                    bail!(
                        "nested held ticket #{seq} has empty granted_resources_json during teardown snapshot"
                    );
                }
                parsed
            } else {
                bail!(
                    "held ticket #{seq} has no live resource_allocations rows to snapshot for teardown"
                );
            };
            ws.sort_concrete_resources(&mut resources);
            tx.commit()?;
            Ok(Some(TeardownFenceSnapshot {
                resources,
                allocated_slots,
                partial_dropping_corrupt,
                pending_partial_release,
                retired_containers,
            }))
        },
    )
}

/// Atomically clear `release_by_epoch` and record the provisional `'teardown in progress'` fence
/// for a held ticket owned by `expected_pid`. Returns `Ok(true)` if the ticket is still held by
/// `expected_pid`, or `Ok(false)` if it is no longer ours (e.g. forcibly released by an operator).
fn mark_ticket_teardown_in_progress(
    conn: &mut Connection,
    seq: i64,
    expected_pid: i64,
) -> Result<bool> {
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
            let changed = guard.conn().execute(
                "UPDATE resource_tickets
                    SET release_by_epoch = NULL,
                        fence_reason = COALESCE(NULLIF(TRIM(fence_reason), ''), ?1)
                  WHERE seq = ?2 AND state = 'held' AND pid = ?3",
                params![TEARDOWN_IN_PROGRESS_FENCE, seq, expected_pid],
            )?;
            Ok(changed > 0)
        },
    )
}

fn sanitize_fence_reason(raw: &str) -> String {
    let cleaned: String = raw
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    let trimmed = cleaned.trim();
    if trimmed.is_empty() {
        "teardown could not be confirmed".to_string()
    } else {
        trimmed.chars().take(500).collect()
    }
}

fn resolve_fence_alert_target(
    ws: &Workspace,
    conn: &Connection,
    job_id: Option<i64>,
    owner: &str,
) -> (String, Option<i64>) {
    if let Some(jid) = job_id {
        if let Ok(Some((peer_id, item_id))) = conn
            .query_row(
                "SELECT peer_id, item_id FROM jobs WHERE id = ?1",
                params![jid],
                |r| Ok((r.get::<_, Option<String>>(0)?, r.get::<_, Option<i64>>(1)?)),
            )
            .optional()
        {
            if let Some(peer) = peer_id.filter(|p| ws.config.peers.contains_key(p)) {
                return (peer, item_id);
            }
            return (ws.config.project.master.clone(), item_id);
        }
    }
    let lower = owner.trim().to_ascii_lowercase();
    for p in ws.config.peers.keys() {
        if lower == p.to_ascii_lowercase() {
            return (p.clone(), None);
        }
    }
    for p in ws.config.peers.keys() {
        let pl = p.to_ascii_lowercase();
        if lower
            .split(|c: char| !c.is_ascii_alphanumeric())
            .any(|tok| tok == pl)
        {
            return (p.clone(), None);
        }
    }
    (ws.config.project.master.clone(), None)
}

fn log_cleanup_pending_event(
    conn: &Connection,
    seq: i64,
    job_id: Option<i64>,
    fenced_job_id: Option<i64>,
    resources: &[String],
    reason: &str,
) -> Result<()> {
    let job_label = fenced_job_id
        .map(|jid| format!("Job #{jid}: "))
        .unwrap_or_default();
    let summary = format!(
        "{job_label}fenced ticket #{seq} ({}) after unconfirmed teardown: {reason}",
        resources.join(",")
    );
    log_event(
        conn,
        "resource.cleanup_pending",
        crate::mail::SYSTEM_SENDER,
        &summary,
        Some(&serde_json::json!({
            "ticket_seq": seq,
            "job_id": job_id,
            "fenced_job_id": fenced_job_id,
            "resources": resources,
            "reason": reason,
        })),
    )?;
    Ok(())
}

fn emit_unconfirmed_teardown_alert(
    ws: &Workspace,
    conn: &Connection,
    alert: &FenceAlertRecord,
    send_mail: bool,
) {
    let job_clause = alert
        .job_id
        .map(|jid| format!(" to local job #{jid}"))
        .unwrap_or_default();
    let resources_csv = alert.resources.join(", ");
    let body = format!(
        "Hardware/resource ticket #{} ({resources_csv}) remains held and fenced{job_clause} because cleanup after --max-run/stop could not be confirmed: {}. No automatic local-job fence reconciler will release this ticket. Before any release, an authorized operator must manually verify the job, process group, and any job-owned containers or GPU processes have ended on every host. Re-check that ticket #{} is still held and owned by this workload. Only after verification and explicit release authorization may the operator manually run:\n  peerswarm resource release {} --force",
        alert.seq, alert.reason, alert.seq, alert.seq
    );
    eprintln!("{body}");
    if !send_mail {
        return;
    }
    let subject = match alert.job_id {
        Some(jid) => format!(
            "Job #{jid}: resource ticket #{} fenced after unconfirmed teardown",
            alert.seq
        ),
        None => format!(
            "Resource ticket #{} fenced after unconfirmed teardown",
            alert.seq
        ),
    };
    let (to_target, item_id) = resolve_fence_alert_target(ws, conn, alert.job_id, &alert.owner);
    if let Err(err) = crate::mail::send_mail(
        ws,
        conn,
        crate::mail::SendMailInput {
            from_peer: crate::mail::SYSTEM_SENDER,
            to_target: &to_target,
            kind: "alert",
            priority: "high",
            subject: &subject,
            body: &body,
            item_id,
            tier_hint: None,
            thread_id: None,
            artifact_path: None,
            allow_nudge: true,
        },
    ) {
        let summary = format!(
            "Ticket #{} unconfirmed-teardown alert delivery failed: {err}",
            alert.seq
        );
        eprintln!("{summary}");
        if let Err(log_err) = log_event(
            conn,
            "resource.cleanup_alert_failed",
            crate::mail::SYSTEM_SENDER,
            &summary,
            None,
        ) {
            eprintln!("Failed recording cleanup alert error: {log_err}");
        }
    }
}

fn emit_orphaned_teardown_fence_alerts(
    ws: &Workspace,
    conn: &Connection,
    alerts: &[FenceAlertRecord],
) {
    for alert in alerts {
        emit_unconfirmed_teardown_alert(ws, conn, alert, true);
    }
}

/// Durably fence a held ticket when `--max-run`/stop teardown cannot be confirmed, preventing
/// premature release or dead-PID reaping, and emit the usual high-priority system alert.
fn fence_ticket_after_unconfirmed_teardown(
    ws: &Workspace,
    conn: &mut Connection,
    seq: i64,
    expected_pid: i64,
    resources: &[String],
    owner: &str,
    reason: &str,
) -> Result<()> {
    let clean_reason = sanitize_fence_reason(reason);
    let deadline = Instant::now() + RELEASE_BUSY_MAX_WAIT;
    let outcome: Option<(bool, Option<i64>, String)> = crate::db::retry_sqlite_busy_bounded_with_sleep(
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
            let row: Option<(String, Option<i64>, Option<i64>, Option<i64>, Option<String>)> = tx
                .query_row(
                    "SELECT state, pid, job_id, fenced_job_id, fence_reason FROM resource_tickets WHERE seq = ?1",
                    params![seq],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
                )
                .optional()?;
            let Some((state, pid, job_id, existing_fenced_job_id, existing_fence_reason)) = row else {
                tx.commit()?;
                return Ok(None);
            };
            if state != "held" || pid != Some(expected_pid) {
                tx.commit()?;
                return Ok(None);
            }
            let already_hard_fenced = existing_fenced_job_id.is_some()
                || existing_fence_reason.as_deref().is_some_and(|r| {
                    let t = r.trim();
                    !t.is_empty() && t != TEARDOWN_IN_PROGRESS_FENCE
                });
            let next_fence_reason = match existing_fence_reason.as_deref().map(str::trim) {
                None | Some("") | Some(TEARDOWN_IN_PROGRESS_FENCE) => clean_reason.clone(),
                Some(existing) => existing.to_string(),
            };
            let target_fenced_job_id = existing_fenced_job_id.or(job_id);
            tx.execute(
                "UPDATE resource_tickets
                    SET fenced_job_id = COALESCE(fenced_job_id, ?1),
                        fence_reason = ?2,
                        release_by_epoch = NULL
                  WHERE seq = ?3 AND state = 'held' AND pid = ?4",
                params![target_fenced_job_id, next_fence_reason, seq, expected_pid],
            )?;
            if !already_hard_fenced {
                log_cleanup_pending_event(
                    &tx,
                    seq,
                    job_id,
                    target_fenced_job_id,
                    resources,
                    &next_fence_reason,
                )?;
            }
            tx.commit()?;
            Ok(Some((!already_hard_fenced, target_fenced_job_id, next_fence_reason)))
        },
    )?;

    let Some((newly_fenced, job_id, recorded_reason)) = outcome else {
        return Ok(());
    };
    let alert = FenceAlertRecord {
        seq,
        job_id,
        owner: owner.to_string(),
        resources: resources.to_vec(),
        reason: recorded_reason,
    };
    emit_unconfirmed_teardown_alert(ws, conn, &alert, newly_fenced);
    Ok(())
}

#[derive(Debug, Clone)]
struct SuperviseOutcome {
    exit_code: i32,
    overran: bool,
    signaled: bool,
    escalated_sigkill: bool,
    pgid_confirmed_gone: bool,
    pgid_unconfirmed_reason: Option<String>,
}

#[derive(Debug, Clone)]
pub(crate) struct TeardownContext<'a> {
    pub ticket_seq: i64,
    pub owner_pid: i64,
    pub resources: &'a [String],
    pub allocated_slots: &'a BTreeMap<String, Vec<i64>>,
    pub container: Option<&'a str>,
    pub container_binding: Option<ContainerBinding<'a>>,
    pub retired_containers: &'a [RetiredContainer],
    pub has_pending_partial_release: bool,
    pub pending_partial_drop_resources: &'a [String],
    pub escalated_sigkill: bool,
    pub overran: bool,
    pub signaled: bool,
    pub verify_deadline: Instant,
}

#[derive(Debug, Clone, Copy)]
struct TicketOwnership<'a> {
    conn: &'a Connection,
    seq: i64,
    expected_pid: i64,
}

impl<'a> TicketOwnership<'a> {
    fn is_still_held(&self) -> std::result::Result<bool, String> {
        ticket_still_held_by_pid(self.conn, self.seq, self.expected_pid).map_err(|err| {
            format!(
                "failed verifying ownership of ticket #{} (pid {}): {err}",
                self.seq, self.expected_pid
            )
        })
    }
}

#[derive(Debug, Clone)]
struct TeardownTools {
    docker_bin: String,
    nvidia_smi_bin: String,
    ssh_bin: String,
    proc_root: PathBuf,
    path_override: Option<std::ffi::OsString>,
    skip_host_probe_isolation_guard: bool,
}

impl TeardownTools {
    fn system() -> Self {
        Self {
            docker_bin: "docker".to_string(),
            nvidia_smi_bin: "nvidia-smi".to_string(),
            ssh_bin: "ssh".to_string(),
            proc_root: PathBuf::from("/proc"),
            path_override: None,
            skip_host_probe_isolation_guard: false,
        }
    }

    #[cfg(test)]
    fn with_mock_dir(bin_dir: &Path, proc_root: PathBuf) -> Self {
        let base_path = std::env::var_os("PATH").unwrap_or_default();
        let mut combined = std::ffi::OsString::from(bin_dir.as_os_str());
        if !base_path.is_empty() {
            combined.push(":");
            combined.push(&base_path);
        }
        Self {
            docker_bin: bin_dir.join("docker").to_string_lossy().into_owned(),
            nvidia_smi_bin: bin_dir.join("nvidia-smi").to_string_lossy().into_owned(),
            ssh_bin: "ssh".to_string(),
            proc_root,
            path_override: Some(combined),
            skip_host_probe_isolation_guard: true,
        }
    }
}

#[derive(Debug)]
enum BoundedCmdError {
    NotFound,
    TimedOut,
    Failed(String),
}

fn run_teardown_cmd_bounded(
    program: &str,
    args: &[&str],
    clear_docker_env: bool,
    path_override: Option<&std::ffi::OsStr>,
    deadline: Instant,
) -> std::result::Result<Output, BoundedCmdError> {
    if Instant::now() >= deadline {
        return Err(BoundedCmdError::TimedOut);
    }
    let mut cmd = Command::new(program);
    cmd.args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if let Some(path) = path_override {
        cmd.env("PATH", path);
    }
    if clear_docker_env {
        cmd.env_remove("DOCKER_CONTEXT")
            .env_remove("DOCKER_HOST")
            .env_remove("DOCKER_TLS_VERIFY")
            .env_remove("DOCKER_CERT_PATH");
    }
    unsafe {
        cmd.pre_exec(|| {
            libc::setpgid(0, 0);
            Ok(())
        });
    }
    let child = match cmd.spawn() {
        Ok(c) => c,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return Err(BoundedCmdError::NotFound);
        }
        Err(err) => {
            return Err(BoundedCmdError::Failed(format!(
                "failed spawning '{program}': {err}"
            )));
        }
    };
    let pgid = child.id() as i32;
    match crate::jobs::wait_child_with_output_bounded_inner(
        child,
        pgid,
        deadline,
        Duration::from_millis(50),
        Duration::from_millis(25),
        Some(TEARDOWN_CMD_MAX_BYTES),
        None,
        true,
        false,
    ) {
        crate::jobs::BoundedSshOutcome::Output(o) => Ok(o),
        crate::jobs::BoundedSshOutcome::TimedOut => Err(BoundedCmdError::TimedOut),
        crate::jobs::BoundedSshOutcome::OutputExceeded { stream } => Err(BoundedCmdError::Failed(
            format!("'{program}' {stream} exceeded capture cap"),
        )),
        crate::jobs::BoundedSshOutcome::Interrupted(sig) => Err(BoundedCmdError::Failed(format!(
            "'{program}' interrupted by signal {sig}"
        ))),
        crate::jobs::BoundedSshOutcome::SpawnFailed(err) => Err(BoundedCmdError::Failed(format!(
            "failed running '{program}': {err}"
        ))),
    }
}

fn bounded_docker_stop_grace_secs(deadline: Instant) -> u64 {
    deadline
        .saturating_duration_since(Instant::now())
        .as_secs()
        .saturating_sub(2)
        .clamp(1, DOCKER_STOP_GRACE_MAX_SECS)
}

enum DockerStopOutcome {
    OwnershipLost,
    Attempted(std::result::Result<Output, BoundedCmdError>),
}

/// Issue a bounded `docker stop -t <grace> <target>` after re-verifying ticket ownership.
fn run_bounded_docker_stop(
    target: &str,
    ssh_host: Option<&str>,
    pin_local_socket: bool,
    deadline: Instant,
    ownership: Option<TicketOwnership<'_>>,
    tools: &TeardownTools,
) -> std::result::Result<DockerStopOutcome, String> {
    if let Some(own) = ownership {
        if !own.is_still_held()? {
            return Ok(DockerStopOutcome::OwnershipLost);
        }
    }
    let rem_str = bounded_docker_stop_grace_secs(deadline).to_string();
    let res = if let Some(host) = ssh_host {
        let remote_cmd = ["docker", "stop", "-t", &rem_str, target]
            .into_iter()
            .map(crate::tmux::shell_quote)
            .collect::<Vec<_>>()
            .join(" ");
        run_teardown_cmd_bounded(
            &tools.ssh_bin,
            &[
                "-n",
                "-o",
                "BatchMode=yes",
                "-o",
                "ConnectTimeout=5",
                "--",
                host,
                &remote_cmd,
            ],
            false,
            tools.path_override.as_deref(),
            deadline,
        )
    } else if pin_local_socket {
        run_teardown_cmd_bounded(
            &tools.docker_bin,
            &[
                "--host",
                "unix:///var/run/docker.sock",
                "stop",
                "-t",
                &rem_str,
                target,
            ],
            true,
            tools.path_override.as_deref(),
            deadline,
        )
    } else {
        run_teardown_cmd_bounded(
            &tools.docker_bin,
            &["stop", "-t", &rem_str, target],
            false,
            tools.path_override.as_deref(),
            deadline,
        )
    };
    Ok(DockerStopOutcome::Attempted(res))
}

/// Issue a bounded `docker kill <target>` fallback after re-verifying ticket ownership.
fn run_bounded_docker_kill(
    target: &str,
    ssh_host: Option<&str>,
    pin_local_socket: bool,
    deadline: Instant,
    ownership: Option<TicketOwnership<'_>>,
    tools: &TeardownTools,
) -> std::result::Result<DockerStopOutcome, String> {
    if let Some(own) = ownership {
        if !own.is_still_held()? {
            return Ok(DockerStopOutcome::OwnershipLost);
        }
    }
    let kill_deadline = deadline.min(Instant::now() + Duration::from_secs(5));
    let res = if let Some(host) = ssh_host {
        let remote_cmd = ["docker", "kill", target]
            .into_iter()
            .map(crate::tmux::shell_quote)
            .collect::<Vec<_>>()
            .join(" ");
        run_teardown_cmd_bounded(
            &tools.ssh_bin,
            &[
                "-n",
                "-o",
                "BatchMode=yes",
                "-o",
                "ConnectTimeout=5",
                "--",
                host,
                &remote_cmd,
            ],
            false,
            tools.path_override.as_deref(),
            kill_deadline,
        )
    } else if pin_local_socket {
        run_teardown_cmd_bounded(
            &tools.docker_bin,
            &["--host", "unix:///var/run/docker.sock", "kill", target],
            true,
            tools.path_override.as_deref(),
            kill_deadline,
        )
    } else {
        run_teardown_cmd_bounded(
            &tools.docker_bin,
            &["kill", target],
            false,
            tools.path_override.as_deref(),
            kill_deadline,
        )
    };
    Ok(DockerStopOutcome::Attempted(res))
}

/// Issue a bounded `docker wait <target>` so the container process exits before lease release.
/// Non-zero exit (e.g. already removed by `--rm`) is tolerated; callers confirm absence via `docker ps`.
fn run_bounded_docker_wait(
    target: &str,
    ssh_host: Option<&str>,
    pin_local_socket: bool,
    deadline: Instant,
    ownership: Option<TicketOwnership<'_>>,
    tools: &TeardownTools,
) -> std::result::Result<DockerStopOutcome, String> {
    if let Some(own) = ownership {
        if !own.is_still_held()? {
            return Ok(DockerStopOutcome::OwnershipLost);
        }
    }
    let wait_deadline = deadline.min(Instant::now() + Duration::from_secs(DOCKER_STOP_GRACE_MAX_SECS));
    let res = if let Some(host) = ssh_host {
        let remote_cmd = ["docker", "wait", target]
            .into_iter()
            .map(crate::tmux::shell_quote)
            .collect::<Vec<_>>()
            .join(" ");
        run_teardown_cmd_bounded(
            &tools.ssh_bin,
            &[
                "-n",
                "-o",
                "BatchMode=yes",
                "-o",
                "ConnectTimeout=5",
                "--",
                host,
                &remote_cmd,
            ],
            false,
            tools.path_override.as_deref(),
            wait_deadline,
        )
    } else if pin_local_socket {
        run_teardown_cmd_bounded(
            &tools.docker_bin,
            &["--host", "unix:///var/run/docker.sock", "wait", target],
            true,
            tools.path_override.as_deref(),
            wait_deadline,
        )
    } else {
        run_teardown_cmd_bounded(
            &tools.docker_bin,
            &["wait", target],
            false,
            tools.path_override.as_deref(),
            wait_deadline,
        )
    };
    Ok(DockerStopOutcome::Attempted(res))
}

fn local_gpu_index_for_resource(ws: &Workspace, res: &str, slots: &[i64]) -> Option<u32> {
    if slots.is_empty() || ws.resource_capacity(res) != 1 || resource_owner_host(ws, res).is_some()
    {
        return None;
    }
    ws.config
        .resources
        .definitions
        .get(res)
        .and_then(|d| d.device_id.as_deref())
        .and_then(|s| s.trim().parse::<u32>().ok())
        .or_else(|| res.strip_prefix("gpu").and_then(|rest| rest.parse::<u32>().ok()))
}

fn owned_local_gpu_indices(
    ws: &Workspace,
    allocated_slots: &BTreeMap<String, Vec<i64>>,
) -> Vec<u32> {
    let mut out = Vec::new();
    for (res, slots) in allocated_slots {
        if let Some(idx) = local_gpu_index_for_resource(ws, res, slots) {
            out.push(idx);
        }
    }
    out.sort_unstable();
    out.dedup();
    out
}

fn parse_nvidia_smi_gpu_uuids(stdout: &str) -> std::result::Result<HashMap<u32, String>, String> {
    let mut map = HashMap::new();
    for line in stdout.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let mut parts = trimmed.splitn(2, ',');
        let idx_raw = parts.next().unwrap_or("").trim();
        let uuid_raw = parts.next().unwrap_or("").trim();
        let idx = idx_raw
            .parse::<u32>()
            .map_err(|_| format!("malformed nvidia-smi GPU index {idx_raw:?}"))?;
        if uuid_raw.is_empty() || uuid_raw.eq_ignore_ascii_case("[n/a]") {
            return Err(format!("missing GPU UUID for GPU {idx}"));
        }
        map.insert(idx, uuid_raw.to_string());
    }
    Ok(map)
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct GpuComputeApp {
    gpu_uuid: String,
    pid: i64,
    used_mib: Option<u64>,
}

fn parse_nvidia_smi_compute_apps(stdout: &str) -> std::result::Result<Vec<GpuComputeApp>, String> {
    let mut out = Vec::new();
    for line in stdout.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let parts: Vec<&str> = trimmed.split(',').map(str::trim).collect();
        if parts.len() < 2 {
            return Err(format!("malformed nvidia-smi compute-apps row {trimmed:?}"));
        }
        let gpu_uuid = parts[0].to_string();
        if gpu_uuid.is_empty() {
            return Err(format!("empty GPU UUID in compute-apps row {trimmed:?}"));
        }
        let pid = parts[1]
            .parse::<i64>()
            .map_err(|_| format!("malformed PID {:?} in compute-apps row", parts[1]))?;
        let used_mib = parts.get(2).and_then(|s| s.parse::<u64>().ok());
        out.push(GpuComputeApp {
            gpu_uuid,
            pid,
            used_mib,
        });
    }
    Ok(out)
}

/// Strictly decide whether a Docker container holding a live GPU compute process on an
/// exclusively-owned GPU may be stopped automatically on `--max-run` timeout.
/// Refuses persistent WIP build-cache containers, auto-restarting containers, and any container
/// whose `DeviceRequests` attach an unowned GPU (or `--gpus all` on a multi-GPU host).
fn container_safe_to_stop_for_gpus(
    name: &str,
    restart_policy: &str,
    build_caches_label: &str,
    device_requests_json: &str,
    unowned_indices: &HashSet<u32>,
    unowned_uuids: &HashSet<String>,
) -> bool {
    let restart = restart_policy.trim().to_ascii_lowercase();
    if !restart.is_empty() && restart != "no" {
        return false;
    }
    if !build_caches_label.trim().is_empty() {
        return false;
    }
    let clean_name = name.trim().trim_start_matches('/');
    if clean_name.starts_with("cuteafd-coordinator-wip-") {
        return false;
    }
    if unowned_uuids.is_empty() && unowned_indices.is_empty() {
        return true;
    }
    let trimmed_json = device_requests_json.trim();
    if trimmed_json.is_empty() || trimmed_json == "null" {
        return true;
    }
    let Ok(val) = serde_json::from_str::<serde_json::Value>(trimmed_json) else {
        return false;
    };
    let Some(arr) = val.as_array() else {
        return false;
    };
    for req in arr {
        if req.get("Count").and_then(|v| v.as_i64()) == Some(-1) {
            return false;
        }
        if let Some(ids) = req.get("DeviceIDs").and_then(|v| v.as_array()) {
            for id_val in ids {
                let Some(raw) = id_val.as_str() else {
                    continue;
                };
                let token = raw
                    .trim()
                    .strip_prefix("nvidia.com/gpu=")
                    .unwrap_or(raw.trim());
                if token.eq_ignore_ascii_case("all") {
                    return false;
                }
                if unowned_uuids.contains(token) {
                    return false;
                }
                if let Ok(idx) = token.parse::<u32>() {
                    if unowned_indices.contains(&idx) {
                        return false;
                    }
                }
            }
        }
    }
    true
}

fn is_hex64(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResolvedJobIdentity {
    job_id: Option<i64>,
    unit_name: Option<String>,
    generation: Option<String>,
}

/// Resolve job container identity strictly from the ticket's own DB record
/// (`resource_tickets.job_id` -> `jobs.unit_name`), never from ambient caller env vars.
/// Used by `peerswarm resource drop` and pending-drop remote teardown verification so an
/// unrelated `--ready-file` helper's `PEERSWARM_JOB_ID`/`PEERSWARM_JOB_UNIT` can never supply
/// holder evidence for a jobless ticket (Review #6148 [BLOCKER 4]).
fn resolve_ticket_bound_job_container_identity(
    conn: &Connection,
    ticket_seq: i64,
) -> Option<ResolvedJobIdentity> {
    let job_id: Option<i64> = conn
        .query_row(
            "SELECT job_id FROM resource_tickets WHERE seq = ?1",
            params![ticket_seq],
            |r| r.get(0),
        )
        .optional()
        .ok()
        .flatten()
        .flatten()
        .filter(|&id| id > 0);
    let unit_name = job_id.and_then(|jid| {
        conn.query_row(
            "SELECT unit_name FROM jobs WHERE id = ?1",
            params![jid],
            |r| r.get::<_, String>(0),
        )
        .optional()
        .ok()
        .flatten()
        .map(|u| u.trim().to_string())
        .filter(|u| !u.is_empty())
    });
    if job_id.is_none() && unit_name.is_none() {
        return None;
    }
    let generation = unit_name
        .as_deref()
        .and_then(crate::ephemeral::generation)
        .map(str::to_string);
    Some(ResolvedJobIdentity {
        job_id,
        unit_name,
        generation,
    })
}

fn resolve_job_container_identity(
    conn: &Connection,
    ticket_seq: i64,
) -> Option<ResolvedJobIdentity> {
    let recorded_job_id: Option<i64> = conn
        .query_row(
            "SELECT job_id FROM resource_tickets WHERE seq = ?1",
            params![ticket_seq],
            |r| r.get(0),
        )
        .optional()
        .ok()
        .flatten()
        .flatten()
        .filter(|&id| id > 0);
    let job_id = recorded_job_id.or_else(|| {
        std::env::var("PEERSWARM_JOB_ID")
            .ok()
            .and_then(|s| s.trim().parse::<i64>().ok())
            .filter(|&id| id > 0)
    });
    let unit_name = job_id
        .and_then(|jid| {
            conn.query_row(
                "SELECT unit_name FROM jobs WHERE id = ?1",
                params![jid],
                |r| r.get::<_, String>(0),
            )
            .optional()
            .ok()
            .flatten()
            .map(|u| u.trim().to_string())
            .filter(|u| !u.is_empty())
        })
        .or_else(|| {
            std::env::var("PEERSWARM_JOB_UNIT")
                .ok()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
        });
    if job_id.is_none() && unit_name.is_none() {
        return None;
    }
    let generation = unit_name
        .as_deref()
        .and_then(crate::ephemeral::generation)
        .map(str::to_string);
    Some(ResolvedJobIdentity {
        job_id,
        unit_name,
        generation,
    })
}

enum EphemeralListOutcome {
    OwnershipLost,
    SkippedDockerUnavailable,
    Found(Vec<String>),
}

enum EphemeralInspectOutcome {
    OwnershipLost,
    SkippedDockerUnavailable,
    AlreadyGone,
    Foreign,
    Owned { running: bool },
}

fn requires_fail_closed_docker_teardown(
    ws: &Workspace,
    db_fail_closed: &DbFailClosedPolicy,
    ctx: &TeardownContext<'_>,
) -> bool {
    if ctx.container.is_some() {
        return true;
    }
    ctx.allocated_slots
        .keys()
        .chain(ctx.resources.iter())
        .any(|r| resource_requires_fail_closed_teardown_with_policy(ws, db_fail_closed, r))
}

#[cfg(test)]
fn stop_and_confirm_ephemeral_containers(
    ws_id: &str,
    job_identity: Option<&(i64, String, String)>,
    ticket_seq: i64,
    deadline: Instant,
    fail_closed_on_docker_err: bool,
    ownership: TicketOwnership<'_>,
    tools: &TeardownTools,
) -> std::result::Result<(), String> {
    let resolved = job_identity.map(|(jid, unit, gen)| ResolvedJobIdentity {
        job_id: (*jid > 0).then_some(*jid),
        unit_name: (!unit.trim().is_empty()).then_some(unit.clone()),
        generation: (!gen.trim().is_empty()).then_some(gen.clone()),
    });
    stop_and_confirm_labelled_job_containers(
        ws_id,
        resolved.as_ref(),
        ticket_seq,
        deadline,
        fail_closed_on_docker_err,
        ownership,
        tools,
    )
}

const EPHEMERAL_INSPECT_FMT: &str = "{{.Id}}|{{with .Config.Labels}}{{with index . \"io.peerswarm.managed\"}}{{.}}{{end}}{{end}}|{{with .Config.Labels}}{{with index . \"io.peerswarm.workspace\"}}{{.}}{{end}}{{end}}|{{with .Config.Labels}}{{with index . \"io.peerswarm.job_id\"}}{{.}}{{end}}{{end}}|{{with .Config.Labels}}{{with index . \"io.peerswarm.unit\"}}{{.}}{{end}}{{end}}|{{with .Config.Labels}}{{with index . \"io.peerswarm.generation\"}}{{.}}{{end}}{{end}}|{{with .Config.Labels}}{{with index . \"io.peerswarm.ticket_seq\"}}{{.}}{{end}}{{end}}|{{.HostConfig.RestartPolicy.Name}}|{{.State.Running}}";
const GPU_OWNER_INSPECT_FMT: &str = "{{.Name}}|{{.HostConfig.RestartPolicy.Name}}|{{with .Config.Labels}}{{with index . \"io.cuteafd.build-caches\"}}{{.}}{{end}}{{end}}|{{json .HostConfig.DeviceRequests}}";
const EXPLICIT_CONTAINER_INSPECT_FMT: &str = "{{.Id}}|{{.State.Running}}|{{with .Config.Labels}}{{with index . \"io.peerswarm.workspace\"}}{{.}}{{end}}{{end}}|{{with .Config.Labels}}{{with index . \"io.peerswarm.ticket_seq\"}}{{.}}{{end}}{{end}}";

fn stop_and_confirm_labelled_job_containers(
    ws_id: &str,
    job_identity: Option<&ResolvedJobIdentity>,
    ticket_seq: i64,
    deadline: Instant,
    fail_closed_on_docker_err: bool,
    ownership: TicketOwnership<'_>,
    tools: &TeardownTools,
) -> std::result::Result<(), String> {
    if !ownership.is_still_held()? {
        return Ok(());
    }

    let ticket_seq_str = ticket_seq.to_string();
    let ps_format = "{{.ID}}|{{.Label \"io.peerswarm.ticket_seq\"}}";
    let mut query_filters: Vec<Vec<String>> = Vec::new();
    if let Some(ident) = job_identity {
        if let Some(jid) = ident.job_id.filter(|&id| id > 0) {
            query_filters.push(vec![
                "--host".into(),
                "unix:///var/run/docker.sock".into(),
                "ps".into(),
                "--no-trunc".into(),
                "--filter".into(),
                format!("label=io.peerswarm.job_id={jid}"),
                "--format".into(),
                ps_format.into(),
            ]);
        }
        if let Some(unit) = ident.unit_name.as_deref().filter(|u| !u.is_empty()) {
            query_filters.push(vec![
                "--host".into(),
                "unix:///var/run/docker.sock".into(),
                "ps".into(),
                "--no-trunc".into(),
                "--filter".into(),
                format!("label=io.peerswarm.unit={unit}"),
                "--format".into(),
                ps_format.into(),
            ]);
        }
    }
    if ticket_seq > 0 {
        query_filters.push(vec![
            "--host".into(),
            "unix:///var/run/docker.sock".into(),
            "ps".into(),
            "--no-trunc".into(),
            "--filter".into(),
            "label=io.peerswarm.managed=ephemeral-job".into(),
            "--filter".into(),
            format!("label=io.peerswarm.workspace={ws_id}"),
            "--filter".into(),
            format!("label=io.peerswarm.ticket_seq={ticket_seq}"),
            "--format".into(),
            ps_format.into(),
        ]);
    }
    if query_filters.is_empty() {
        return Ok(());
    }

    let handle_docker_unavailable = |msg: String| -> std::result::Result<(), String> {
        if fail_closed_on_docker_err {
            Err(msg)
        } else {
            eprintln!(
                "peerswarm resource: warning: {msg} (not fencing CPU-only ticket #{ticket_seq})"
            );
            Ok(())
        }
    };

    let list_matching = |dl: Instant| -> std::result::Result<EphemeralListOutcome, String> {
        let mut ids = Vec::new();
        for argv in &query_filters {
            if !ownership.is_still_held()? {
                return Ok(EphemeralListOutcome::OwnershipLost);
            }
            let refs: Vec<&str> = argv.iter().map(String::as_str).collect();
            match run_teardown_cmd_bounded(
                &tools.docker_bin,
                &refs,
                true,
                tools.path_override.as_deref(),
                dl,
            ) {
                Ok(out) => {
                    if !out.status.success() {
                        let detail = String::from_utf8_lossy(&out.stderr);
                        let msg = format!(
                            "docker container inventory failed (exit {:?}): {}",
                            out.status.code(),
                            detail.trim()
                        );
                        handle_docker_unavailable(msg)?;
                        return Ok(EphemeralListOutcome::SkippedDockerUnavailable);
                    }
                    for line in String::from_utf8_lossy(&out.stdout).lines() {
                        let trimmed = line.trim();
                        if trimmed.is_empty() {
                            continue;
                        }
                        let (id_raw, label_ticket_raw) =
                            trimmed.split_once('|').unwrap_or((trimmed, ""));
                        let id = id_raw.trim();
                        let label_ticket = label_ticket_raw.trim();
                        if id.is_empty() {
                            continue;
                        }
                        if !is_hex64(id) {
                            return Err(format!("non-full Docker container ID {id:?}"));
                        }
                        if ticket_seq > 0
                            && !label_ticket.is_empty()
                            && label_ticket != ticket_seq_str
                        {
                            // Explicitly labeled for a different ticket of the same job; skip it.
                            continue;
                        }
                        if !ids.iter().any(|existing| existing == id) {
                            ids.push(id.to_string());
                        }
                    }
                }
                Err(BoundedCmdError::NotFound) => {
                    // Host has no `docker` binary installed -> clean no-op for label discovery.
                    return Ok(EphemeralListOutcome::SkippedDockerUnavailable);
                }
                Err(BoundedCmdError::TimedOut) => {
                    handle_docker_unavailable(
                        "timed out querying Docker for job-owned labelled containers".to_string(),
                    )?;
                    return Ok(EphemeralListOutcome::SkippedDockerUnavailable);
                }
                Err(BoundedCmdError::Failed(msg)) => {
                    handle_docker_unavailable(msg)?;
                    return Ok(EphemeralListOutcome::SkippedDockerUnavailable);
                }
            }
        }
        Ok(EphemeralListOutcome::Found(ids))
    };

    let fmt = EPHEMERAL_INSPECT_FMT;
    let inspect_container = |id: &str, dl: Instant| -> std::result::Result<EphemeralInspectOutcome, String> {
        if !ownership.is_still_held()? {
            return Ok(EphemeralInspectOutcome::OwnershipLost);
        }
        let out = match run_teardown_cmd_bounded(
            &tools.docker_bin,
            &[
                "--host",
                "unix:///var/run/docker.sock",
                "inspect",
                "--type",
                "container",
                "--format",
                fmt,
                id,
            ],
            true,
            tools.path_override.as_deref(),
            dl,
        ) {
            Ok(out) => out,
            Err(BoundedCmdError::NotFound) => {
                return Ok(EphemeralInspectOutcome::SkippedDockerUnavailable);
            }
            Err(err) => {
                handle_docker_unavailable(format!(
                    "failed inspecting job container {id}: {err:?}"
                ))?;
                return Ok(EphemeralInspectOutcome::SkippedDockerUnavailable);
            }
        };
        if !out.status.success() {
            // Container may have already exited and been removed by `--rm`; verify via `docker ps`.
            match list_matching(dl)? {
                EphemeralListOutcome::OwnershipLost => {
                    return Ok(EphemeralInspectOutcome::OwnershipLost);
                }
                EphemeralListOutcome::SkippedDockerUnavailable => {
                    return Ok(EphemeralInspectOutcome::SkippedDockerUnavailable);
                }
                EphemeralListOutcome::Found(cur) if !cur.iter().any(|c| c == id) => {
                    return Ok(EphemeralInspectOutcome::AlreadyGone);
                }
                EphemeralListOutcome::Found(_) => {
                    return Err(format!(
                        "docker inspect failed for still-running container {id}"
                    ));
                }
            }
        }
        let inspected = String::from_utf8_lossy(&out.stdout);
        let line = inspected.trim();
        let fields: Vec<&str> = line.split('|').collect();
        if fields.len() != 9 || fields[0] != id || (fields[8] != "true" && fields[8] != "false") {
            return Err(format!("job container {id} failed identity verification"));
        }
        let managed = fields[1].trim();
        let label_ws = fields[2].trim();
        let label_jid = fields[3].trim();
        let label_unit = fields[4].trim();
        let label_gen = fields[5].trim();
        let label_ticket = fields[6].trim();
        if !label_ws.is_empty() && label_ws != ws_id {
            // Explicitly belongs to a different workspace on the same Docker host.
            return Ok(EphemeralInspectOutcome::Foreign);
        }
        if ticket_seq > 0 && !label_ticket.is_empty() && label_ticket != ticket_seq_str {
            // Container explicitly belongs to another ticket of the same job — never stop or wait on it.
            return Ok(EphemeralInspectOutcome::Foreign);
        }
        if let Some(ident) = job_identity {
            if let Some(jid) = ident.job_id {
                if !label_jid.is_empty() && label_jid != jid.to_string() {
                    return Ok(EphemeralInspectOutcome::Foreign);
                }
            }
            if let Some(unit) = ident.unit_name.as_deref() {
                if !label_unit.is_empty() && label_unit != unit {
                    return Ok(EphemeralInspectOutcome::Foreign);
                }
            }
            if let Some(gen) = ident.generation.as_deref() {
                if !label_gen.is_empty() && label_gen != gen {
                    return Ok(EphemeralInspectOutcome::Foreign);
                }
            }
        }
        if managed == "ephemeral-job" && label_ws != ws_id {
            return Err(format!(
                "ephemeral container {id} failed identity verification"
            ));
        }
        let matches_job_id = job_identity
            .and_then(|i| i.job_id)
            .is_some_and(|jid| label_jid == jid.to_string());
        let matches_unit = job_identity
            .and_then(|i| i.unit_name.as_deref())
            .is_some_and(|unit| label_unit == unit);
        let matches_ticket = ticket_seq > 0
            && label_ticket == ticket_seq_str
            && (label_ws.is_empty() || label_ws == ws_id);
        if !matches_job_id && !matches_unit && !matches_ticket {
            return Err(format!("job container {id} label mismatch"));
        }
        let restart = fields[7].trim().to_ascii_lowercase();
        if !restart.is_empty() && restart != "no" {
            return Err(format!(
                "job container {id} has non-empty restart policy {restart:?}"
            ));
        }
        Ok(EphemeralInspectOutcome::Owned {
            running: fields[8] == "true",
        })
    };

    let stop_kill_wait = |id: &str,
                          stopped_once: &mut HashSet<String>,
                          killed_once: &mut HashSet<String>|
     -> std::result::Result<bool, String> {
        if stopped_once.insert(id.to_string()) {
            // Reserve room inside `deadline` for `docker kill` + `docker wait` + final `docker ps`
            // if `docker stop` hangs or times out.
            let rem = deadline.saturating_duration_since(Instant::now());
            let stop_dl = if rem >= Duration::from_secs(5) {
                deadline - Duration::from_secs(3)
            } else {
                deadline
            };
            if matches!(
                run_bounded_docker_stop(id, None, true, stop_dl, Some(ownership), tools)?,
                DockerStopOutcome::OwnershipLost
            ) {
                return Ok(false);
            }
        }
        let check_dl = deadline.max(Instant::now() + Duration::from_secs(2));
        let still_alive = match list_matching(check_dl)? {
            EphemeralListOutcome::OwnershipLost
            | EphemeralListOutcome::SkippedDockerUnavailable => return Ok(false),
            EphemeralListOutcome::Found(cur) => cur.iter().any(|c| c == id),
        };
        if still_alive
            && killed_once.insert(id.to_string())
            && matches!(
                run_bounded_docker_kill(id, None, true, deadline, Some(ownership), tools)?,
                DockerStopOutcome::OwnershipLost
            )
        {
            return Ok(false);
        }
        Ok(!matches!(
            run_bounded_docker_wait(id, None, true, deadline, Some(ownership), tools)?,
            DockerStopOutcome::OwnershipLost
        ))
    };

    let ids = match list_matching(deadline)? {
        EphemeralListOutcome::OwnershipLost | EphemeralListOutcome::SkippedDockerUnavailable => {
            return Ok(());
        }
        EphemeralListOutcome::Found(ids) => ids,
    };
    if ids.is_empty() {
        return Ok(());
    }

    let mut foreign_ids: HashSet<String> = HashSet::new();
    let mut verified_owned_ids: HashSet<String> = HashSet::new();
    let mut stopped_once: HashSet<String> = HashSet::new();
    let mut killed_once: HashSet<String> = HashSet::new();
    for id in &ids {
        match inspect_container(id, deadline)? {
            EphemeralInspectOutcome::OwnershipLost
            | EphemeralInspectOutcome::SkippedDockerUnavailable => return Ok(()),
            EphemeralInspectOutcome::AlreadyGone => continue,
            EphemeralInspectOutcome::Foreign => {
                foreign_ids.insert(id.clone());
                continue;
            }
            EphemeralInspectOutcome::Owned { running: false } => {
                verified_owned_ids.insert(id.clone());
                if matches!(
                    run_bounded_docker_wait(id, None, true, deadline, Some(ownership), tools)?,
                    DockerStopOutcome::OwnershipLost
                ) {
                    return Ok(());
                }
                continue;
            }
            EphemeralInspectOutcome::Owned { running: true } => {
                verified_owned_ids.insert(id.clone());
            }
        }
        if !stop_kill_wait(id, &mut stopped_once, &mut killed_once)? {
            return Ok(());
        }
    }

    let mut waited_exiting: HashSet<String> = HashSet::new();
    loop {
        if !ownership.is_still_held()? {
            return Ok(());
        }
        let check_dl = deadline.max(Instant::now() + Duration::from_secs(2));
        let raw_remaining = match list_matching(check_dl)? {
            EphemeralListOutcome::OwnershipLost
            | EphemeralListOutcome::SkippedDockerUnavailable => return Ok(()),
            EphemeralListOutcome::Found(list) => list,
        };
        let mut remaining = Vec::new();
        let mut acted = false;
        for id in raw_remaining {
            if foreign_ids.contains(&id) {
                continue;
            }
            if !verified_owned_ids.contains(&id) {
                match inspect_container(&id, check_dl)? {
                    EphemeralInspectOutcome::OwnershipLost
                    | EphemeralInspectOutcome::SkippedDockerUnavailable => return Ok(()),
                    EphemeralInspectOutcome::AlreadyGone => continue,
                    EphemeralInspectOutcome::Foreign => {
                        foreign_ids.insert(id);
                        continue;
                    }
                    EphemeralInspectOutcome::Owned { running } => {
                        verified_owned_ids.insert(id.clone());
                        if Instant::now() < deadline {
                            if running {
                                if !stop_kill_wait(&id, &mut stopped_once, &mut killed_once)? {
                                    return Ok(());
                                }
                                acted = true;
                                continue;
                            } else if waited_exiting.insert(id.clone()) {
                                if matches!(
                                    run_bounded_docker_wait(
                                        &id,
                                        None,
                                        true,
                                        deadline,
                                        Some(ownership),
                                        tools,
                                    )?,
                                    DockerStopOutcome::OwnershipLost
                                ) {
                                    return Ok(());
                                }
                                acted = true;
                                continue;
                            }
                        }
                    }
                }
            } else if !killed_once.contains(&id) && Instant::now() < deadline {
                if !stop_kill_wait(&id, &mut stopped_once, &mut killed_once)? {
                    return Ok(());
                }
                acted = true;
                continue;
            }
            remaining.push(id);
        }
        if acted {
            // Never report clean teardown after issuing stop/kill/wait without a fresh
            // `docker ps` inventory confirming no owned containers survive.
            continue;
        }
        if remaining.is_empty() {
            return Ok(());
        }
        if Instant::now() >= deadline {
            let short: Vec<String> = remaining
                .iter()
                .map(|id| id.chars().take(12).collect())
                .collect();
            return Err(format!(
                "job-owned labelled container(s) still running after stop deadline: {}",
                short.join(", ")
            ));
        }
        let sleep_dur = deadline
            .saturating_duration_since(Instant::now())
            .min(Duration::from_millis(200));
        thread::sleep(sleep_dur);
    }
}

fn stop_and_confirm_local_gpus_clear(
    owned_gpu_indices: &[u32],
    deadline: Instant,
    ownership: TicketOwnership<'_>,
    tools: &TeardownTools,
) -> std::result::Result<(), String> {
    if owned_gpu_indices.is_empty() {
        return Ok(());
    }
    if !ownership.is_still_held()? {
        return Ok(());
    }
    let gpu_map_out = run_teardown_cmd_bounded(
        &tools.nvidia_smi_bin,
        &["--query-gpu=index,uuid", "--format=csv,noheader"],
        false,
        tools.path_override.as_deref(),
        deadline.min(Instant::now() + Duration::from_secs(5)),
    )
    .map_err(|err| format!("failed querying nvidia-smi GPU list for {owned_gpu_indices:?}: {err:?}"))?;
    if !gpu_map_out.status.success() {
        return Err(format!(
            "nvidia-smi GPU list failed (exit {:?}): {}",
            gpu_map_out.status.code(),
            String::from_utf8_lossy(&gpu_map_out.stderr).trim()
        ));
    }
    let all_gpus = parse_nvidia_smi_gpu_uuids(&String::from_utf8_lossy(&gpu_map_out.stdout))?;
    let owned_indices_set: HashSet<u32> = owned_gpu_indices.iter().copied().collect();
    let mut owned_uuids = HashSet::new();
    let mut unowned_indices = HashSet::new();
    let mut unowned_uuids = HashSet::new();
    for &idx in owned_gpu_indices {
        let Some(uuid) = all_gpus.get(&idx) else {
            return Err(format!(
                "locked local GPU index {idx} not reported by nvidia-smi (cannot confirm GPU clear)"
            ));
        };
        owned_uuids.insert(uuid.clone());
    }
    for (&idx, uuid) in &all_gpus {
        if !owned_indices_set.contains(&idx) {
            unowned_indices.insert(idx);
            unowned_uuids.insert(uuid.clone());
        }
    }

    let mut stop_attempted: HashSet<String> = HashSet::new();
    loop {
        if !ownership.is_still_held()? {
            return Ok(());
        }
        let query_dl = deadline
            .min(Instant::now() + Duration::from_secs(5))
            .max(Instant::now() + Duration::from_secs(2));
        let apps_out = run_teardown_cmd_bounded(
            &tools.nvidia_smi_bin,
            &[
                "--query-compute-apps=gpu_uuid,pid,used_gpu_memory",
                "--format=csv,noheader,nounits",
            ],
            false,
            tools.path_override.as_deref(),
            query_dl,
        )
        .map_err(|err| {
            format!("failed querying nvidia-smi compute apps on GPU(s) {owned_gpu_indices:?}: {err:?}")
        })?;
        if !apps_out.status.success() {
            return Err(format!(
                "nvidia-smi compute-apps query failed (exit {:?}): {}",
                apps_out.status.code(),
                String::from_utf8_lossy(&apps_out.stderr).trim()
            ));
        }
        let all_apps =
            parse_nvidia_smi_compute_apps(&String::from_utf8_lossy(&apps_out.stdout))?;
        let owned_apps: Vec<&GpuComputeApp> = all_apps
            .iter()
            .filter(|a| owned_uuids.contains(&a.gpu_uuid))
            .collect();
        if owned_apps.is_empty() {
            return Ok(());
        }

        // Collect container IDs running compute apps on UNOWNED GPUs so we never touch them.
        let unowned_cids: HashSet<String> = all_apps
            .iter()
            .filter(|a| !owned_uuids.contains(&a.gpu_uuid))
            .filter_map(|a| {
                std::fs::read_to_string(tools.proc_root.join(format!("{}/cgroup", a.pid))).ok()
            })
            .filter_map(|cg| extract_docker_container_id(&cg))
            .collect();

        for app in &owned_apps {
            if !ownership.is_still_held()? {
                return Ok(());
            }
            let Ok(cg) = std::fs::read_to_string(tools.proc_root.join(format!("{}/cgroup", app.pid)))
            else {
                continue;
            };
            let Some(cid) = extract_docker_container_id(&cg) else {
                continue;
            };
            if unowned_cids.contains(&cid) || !stop_attempted.insert(cid.clone()) {
                continue;
            }
            let inspect_fmt = GPU_OWNER_INSPECT_FMT;
            let Ok(insp) = run_teardown_cmd_bounded(
                &tools.docker_bin,
                &[
                    "--host",
                    "unix:///var/run/docker.sock",
                    "inspect",
                    "--type",
                    "container",
                    "--format",
                    inspect_fmt,
                    &cid,
                ],
                true,
                tools.path_override.as_deref(),
                deadline.min(Instant::now() + Duration::from_secs(4)),
            ) else {
                continue;
            };
            if !insp.status.success() {
                continue;
            }
            let text = String::from_utf8_lossy(&insp.stdout);
            let parts: Vec<&str> = text.trim().splitn(4, '|').collect();
            if parts.len() != 4 {
                continue;
            }
            if container_safe_to_stop_for_gpus(
                parts[0],
                parts[1],
                parts[2],
                parts[3],
                &unowned_indices,
                &unowned_uuids,
            ) {
                if !ownership.is_still_held()? {
                    return Ok(());
                }
                eprintln!(
                    "peerswarm resource: stopping container {} ({}) still occupying locked GPU(s) {:?}",
                    parts[0].trim_start_matches('/'),
                    &cid[..12.min(cid.len())],
                    owned_gpu_indices
                );
                if matches!(
                    run_bounded_docker_stop(&cid, None, true, deadline, Some(ownership), tools)?,
                    DockerStopOutcome::OwnershipLost
                ) {
                    return Ok(());
                }
            }
        }

        if Instant::now() >= deadline {
            let desc: Vec<String> = owned_apps
                .iter()
                .map(|a| match a.used_mib {
                    Some(m) => format!("pid {} ({m} MiB)", a.pid),
                    None => format!("pid {}", a.pid),
                })
                .collect();
            return Err(format!(
                "locked GPU(s) {:?} still have {} active compute process(es) after teardown deadline: {}",
                owned_gpu_indices,
                owned_apps.len(),
                desc.join(", ")
            ));
        }
        let sleep_dur = deadline
            .saturating_duration_since(Instant::now())
            .min(Duration::from_millis(250));
        thread::sleep(sleep_dur);
    }
}

fn verify_and_stop_workload_teardown(
    ws: &Workspace,
    conn: &Connection,
    ctx: &TeardownContext<'_>,
) -> std::result::Result<(), String> {
    verify_and_stop_workload_teardown_with_tools(ws, conn, ctx, &TeardownTools::system())
}

fn run_remote_job_teardown_check(
    ws: &Workspace,
    host: &str,
    jid: i64,
    unit: &str,
    deadline: Instant,
    tools: &TeardownTools,
) -> crate::docker_teardown::DockerTeardownCheck {
    if tools.skip_host_probe_isolation_guard {
        match crate::docker_teardown::build_remote_job_teardown_command(ws, host, jid, unit, deadline)
        {
            Ok(remote_cmd) => match run_teardown_cmd_bounded(
                &tools.ssh_bin,
                &[
                    "-n",
                    "-o",
                    "BatchMode=yes",
                    "-o",
                    "ConnectTimeout=5",
                    "--",
                    host,
                    &remote_cmd,
                ],
                false,
                tools.path_override.as_deref(),
                deadline,
            ) {
                Ok(out) => crate::docker_teardown::parse_docker_teardown_output(&out),
                Err(BoundedCmdError::NotFound) => {
                    crate::docker_teardown::DockerTeardownCheck::Unknown {
                        reason: format!(
                            "ssh CLI '{}' not found during remote docker teardown on {host}",
                            tools.ssh_bin
                        ),
                    }
                }
                Err(BoundedCmdError::TimedOut) => {
                    crate::docker_teardown::DockerTeardownCheck::Unknown {
                        reason: format!(
                            "ssh timed out during remote docker teardown for job #{jid} on {host}"
                        ),
                    }
                }
                Err(BoundedCmdError::Failed(msg)) => {
                    crate::docker_teardown::DockerTeardownCheck::Unknown {
                        reason: format!(
                            "ssh failed during remote docker teardown for job #{jid} on {host}: {msg}"
                        ),
                    }
                }
            },
            Err(check) => check,
        }
    } else {
        crate::docker_teardown::stop_and_verify_remote_job_containers(
            ws, host, jid, unit, deadline,
        )
    }
}

fn verify_and_stop_workload_teardown_with_tools(
    ws: &Workspace,
    conn: &Connection,
    ctx: &TeardownContext<'_>,
    tools: &TeardownTools,
) -> std::result::Result<(), String> {
    let ownership = TicketOwnership {
        conn,
        seq: ctx.ticket_seq,
        expected_pid: ctx.owner_pid,
    };
    if !ownership.is_still_held()? {
        return Ok(());
    }

    let mut errors: Vec<String> = Vec::new();
    let ws_id = crate::ephemeral::workspace_id(ws);

    if let Some(container) = ctx.container {
        let owned_fallback_host: Option<String> = if ctx.container_binding.is_none() {
            ctx.resources.first().and_then(|r| resource_owner_host(ws, r))
        } else {
            None
        };
        let (bound_res, ssh_host) = match ctx.container_binding {
            Some(binding) => (binding.resource, binding.ssh_host),
            None => (
                ctx.resources.first().map(String::as_str),
                owned_fallback_host.as_deref(),
            ),
        };
        let trimmed_ctr = container.trim();
        let retired = ctx
            .retired_containers
            .iter()
            .any(|rc| rc.name == trimmed_ctr && rc.ssh_host.as_deref() == ssh_host);
        // Check against `ctx.resources` (not `ctx.allocated_slots`): owning tickets populate
        // `ctx.resources` from remaining allocations after partial drops, while undropped nested
        // pass-through holds carry their granted resources in `ctx.resources` with empty own
        // `allocated_slots` (Review #6153 [BLOCKER 1]).
        let bound_res_dropped =
            bound_res.is_some_and(|r| !ctx.resources.iter().any(|live| live == r));
        if !retired && !bound_res_dropped {
            if let Err(err) = stop_and_confirm_container(
                container,
                ssh_host,
                Some(&ws_id),
                ctx.verify_deadline,
                Some(ownership),
                tools,
            ) {
                errors.push(err);
            }
            if !ownership.is_still_held()? {
                return Ok(());
            }
        }
    }

    // Normal clean `resource hold` release without overrun/signal/pending drop only needs explicit `--container` cleanup.
    if !ctx.overran && !ctx.signaled && !ctx.has_pending_partial_release {
        return if errors.is_empty() {
            Ok(())
        } else {
            Err(errors.join("; "))
        };
    }

    // Never probe the host's live Docker socket or live GPUs during isolated unit/integration tests
    // unless explicitly wired to mock tools (real production jobs may be occupying GPUs on this host!).
    if !tools.skip_host_probe_isolation_guard
        && (crate::config::is_test_env_isolation_active()
            || crate::tmux::is_test_tmux_isolation_active())
    {
        return if errors.is_empty() {
            Ok(())
        } else {
            Err(errors.join("; "))
        };
    }

    let db_fail_closed = load_db_fail_closed_policy(conn);
    let fail_closed_docker = requires_fail_closed_docker_teardown(ws, &db_fail_closed, ctx);
    let job_identity = resolve_job_container_identity(conn, ctx.ticket_seq);
    if let Err(err) = stop_and_confirm_labelled_job_containers(
        &ws_id,
        job_identity.as_ref(),
        ctx.ticket_seq,
        ctx.verify_deadline,
        fail_closed_docker,
        ownership,
        tools,
    ) {
        errors.push(err);
    }
    if !ownership.is_still_held()? {
        return Ok(());
    }

    let owned_gpus = owned_local_gpu_indices(ws, ctx.allocated_slots);
    if !owned_gpus.is_empty() {
        if let Err(err) =
            stop_and_confirm_local_gpus_clear(&owned_gpus, ctx.verify_deadline, ownership, tools)
        {
            errors.push(err);
        }
        if !ownership.is_still_held()? {
            return Ok(());
        }
    }

    let is_remote_resource = |r: &str| {
        r == "sparks"
            || resource_owner_host(ws, r).is_some()
            || ws
                .config
                .resources
                .definitions
                .get(r)
                .is_some_and(|d| !d.hosts.is_empty())
            || (db_fail_closed.matches(r)
                && !ws.config.resources.definitions.contains_key(r)
                && !r.starts_with("gpu")
                && r != "export-mem")
    };
    if ctx.escalated_sigkill {
        let mut seen_res: HashSet<&str> = HashSet::new();
        let remote_fail_closed: Vec<&str> = ctx
            .allocated_slots
            .keys()
            .chain(ctx.pending_partial_drop_resources.iter())
            .map(String::as_str)
            .filter(|r| seen_res.insert(*r))
            .filter(|r| {
                resource_requires_fail_closed_teardown_with_policy(ws, &db_fail_closed, r)
                    && is_remote_resource(r)
            })
            .collect();
        if !remote_fail_closed.is_empty() {
            errors.push(format!(
                "lease holding remote fail-closed resource(s) [{}] required SIGKILL escalation; remote worker teardown cannot be confirmed",
                remote_fail_closed.join(", ")
            ));
        }
    }
    if ctx.has_pending_partial_release {
        // Pending partial release on ANY remote resource (including non-fail-closed remote build
        // locks such as `maxq-build` with explicit `--container`, Review #6148/#6153 [BLOCKER 3]):
        // never skip remote verification just because `escalated_sigkill == false` or
        // `fail_closed_teardown == false`.
        let mut seen_res: HashSet<&str> = HashSet::new();
        let remote_pending: Vec<&str> = ctx
            .resources
            .iter()
            .chain(ctx.pending_partial_drop_resources.iter())
            .map(String::as_str)
            .filter(|r| seen_res.insert(*r))
            .filter(|r| is_remote_resource(r))
            .collect();
        if !remote_pending.is_empty() {
            if ctx.escalated_sigkill {
                errors.push(format!(
                    "lease has active pending partial release on remote resource(s) [{}] and required SIGKILL escalation; remote worker teardown cannot be confirmed",
                    remote_pending.join(", ")
                ));
            } else {
                let bound_ident = resolve_ticket_bound_job_container_identity(conn, ctx.ticket_seq);
                let bound_probe = bound_ident.as_ref().and_then(|ident| {
                    let jid = ident.job_id.filter(|&id| id > 0).unwrap_or(0);
                    let unit = ident.unit_name.as_deref().map(str::trim).unwrap_or("");
                    if jid > 0 || !unit.is_empty() {
                        Some((jid, unit))
                    } else {
                        None
                    }
                });
                let mut probed_hosts: BTreeSet<String> = BTreeSet::new();
                let mut unverified_no_host: Vec<&str> = Vec::new();
                for r in &remote_pending {
                    if let Some(host) = resource_owner_host(ws, r) {
                        probed_hosts.insert(host);
                    } else {
                        unverified_no_host.push(*r);
                    }
                }
                if !unverified_no_host.is_empty() {
                    errors.push(format!(
                        "lease has active pending partial release on remote resource(s) [{}]; remote teardown cannot be confirmed",
                        unverified_no_host.join(", ")
                    ));
                }
                for host in probed_hosts {
                    if !ownership.is_still_held()? {
                        return Ok(());
                    }
                    if let Some((jid, unit)) = bound_probe {
                        match run_remote_job_teardown_check(
                            ws,
                            &host,
                            jid,
                            unit,
                            ctx.verify_deadline,
                            tools,
                        ) {
                            crate::docker_teardown::DockerTeardownCheck::ConfirmedClear {
                                ..
                            } => {}
                            crate::docker_teardown::DockerTeardownCheck::StillRunning {
                                reason,
                            } => {
                                errors.push(format!("{host}: {reason}"));
                            }
                            crate::docker_teardown::DockerTeardownCheck::Unknown { reason } => {
                                errors.push(format!("{host}: {reason}"));
                            }
                        }
                    } else {
                        errors.push(format!(
                            "{host}: lease has active pending partial release on remote resource(s) [{}]; remote teardown cannot be confirmed without ticket-bound job identity",
                            remote_pending.join(", ")
                        ));
                    }
                }
            }
        }
    }

    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors.join("; "))
    }
}

/// Full execution wrapper: preflight -> acquire FIFO/backfill locks -> run CMD in its own process group
/// -> forward SIGTERM/SIGINT/SIGHUP with teardown grace -> enforce --max-run -> confirm process group
/// and workload containers/GPUs are gone -> release locks (or durably fence + alert if unconfirmed).
pub fn exec_with_locks(ws: &Workspace, conn: &mut Connection, opts: ExecOptions<'_>) -> Result<i32> {
    install_signal_handlers();
    let verify_budget = Duration::from_secs(
        opts.stop_grace_secs
            .clamp(2, POST_STOP_VERIFY_MAX_WAIT.as_secs()),
    );
    exec_with_locks_with_teardown(
        ws,
        conn,
        opts,
        &RECEIVED_SIGNAL,
        SIGKILL_CONFIRM_TIMEOUT,
        verify_budget,
        |ws, conn, ctx| verify_and_stop_workload_teardown(ws, conn, ctx),
    )
}

#[allow(clippy::too_many_arguments)]
fn exec_with_locks_with_teardown<F>(
    ws: &Workspace,
    conn: &mut Connection,
    opts: ExecOptions<'_>,
    signal_flag: &AtomicI32,
    sigkill_confirm_timeout: Duration,
    post_stop_verify_budget: Duration,
    verify_teardown: F,
) -> Result<i32>
where
    F: FnMut(&Workspace, &Connection, &TeardownContext<'_>) -> std::result::Result<(), String>,
{
    if opts.command.is_empty() {
        bail!("no command specified after `--`");
    }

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
    let grant = match acquire_ticket_with_pool_options_deadline(
        ws,
        conn,
        &opts.locks,
        opts.prefer,
        &opts.pool_allow,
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
        opts.wait_fenced,
        opts.allow_drained,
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

    // Build environment for child strictly from current live grant + live ancestor allocations
    // (NEVER merging stale inherited `PEERSWARM_LOCKS_HELD`, `${compat_env_prefix}_LOCKS_HELD`,
    // or pool env vars like `PEERSWARM_SPARK_HOSTS` / `PEERSWARM_GPU_DEVICES` / `PEERSWARM_GPU_LOCKS`).
    let (locks_held_tokens, live_pool_env) = match compute_live_exec_env(ws, conn, seq, &grant) {
        Ok(env_pair) => env_pair,
        Err(err) => {
            let _ = release_ticket(conn, seq);
            return Err(err);
        }
    };
    let held_csv = locks_held_tokens.join(",");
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
    // Clear stale pool env vars when neither the current grant nor any live ancestor still holds
    // a member of that pool; prefer explicit `grant.env` over the wider ancestor `live_pool_env`.
    for (_, pool) in ws.allocatable_pools() {
        for var in pool
            .export_env
            .as_deref()
            .into_iter()
            .chain(pool.export_locks_env.as_deref())
        {
            if let Some(v) = grant.env.get(var) {
                cmd.env(var, v);
            } else if let Some(v) = live_pool_env.get(var) {
                cmd.env(var, v);
            } else {
                cmd.env_remove(var);
            }
        }
    }
    for (k, v) in &grant.env {
        cmd.env(k, v);
    }
    if let Some(max_jobs) = effective_default_build_jobs(ws, &grant.resources) {
        let existing = std::env::var("CARGO_BUILD_JOBS").ok();
        let eff = clamp_build_jobs(existing.as_deref(), max_jobs);
        cmd.env("CARGO_BUILD_JOBS", eff.to_string());
    }
    if !gate_env.is_empty() {
        cmd.env("PEERSWARM_GATE_TICKETS", &gate_env);
    }
    if let Some(prefix) = &ws.config.resources.compat_env_prefix {
        cmd.env(format!("{prefix}_LOCKS_HELD"), &held_csv);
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
    let child_pgid = child.id() as i32;

    let outcome = supervise_child_with_timeouts(
        &mut child,
        opts.max_run_secs,
        grant_instant,
        opts.stop_grace_secs,
        sigkill_confirm_timeout,
        signal_flag,
        None,
        || {
            if let Err(err) = mark_ticket_teardown_in_progress(conn, seq, grant.pid) {
                eprintln!(
                    "peerswarm resource: warning: failed marking ticket #{seq} teardown in progress: {err:#}"
                );
            }
        },
    )?;

    let late_sig = signal_flag.load(Ordering::SeqCst);
    let mut run_teardown = outcome.overran || outcome.signaled || late_sig != 0;
    let final_exit_code = if !outcome.overran && !outcome.signaled && late_sig != 0 {
        128 + late_sig
    } else {
        outcome.exit_code
    };
    let mut escalated_sigkill = outcome.escalated_sigkill;
    let mut pgid_confirmed_gone = outcome.pgid_confirmed_gone;
    let mut pgid_unconfirmed_reason = outcome.pgid_unconfirmed_reason;

    if !run_teardown {
        match release_ticket_guarding_cancellation(conn, seq, grant.pid) {
            Ok(OrdinaryReleaseOutcome::ReleasedOrPreserved) => {
                return Ok(final_exit_code);
            }
            Ok(OrdinaryReleaseOutcome::CancelledRequiresTeardown)
            | Ok(OrdinaryReleaseOutcome::PreservedActivePartialRelease) => {
                run_teardown = true;
            }
            Err(err) => {
                eprintln!("peerswarm resource: warning: failed releasing ticket #{seq}: {err:#}");
                return Ok(final_exit_code);
            }
        }
    }

    if run_teardown && !outcome.overran && !outcome.signaled && pgid_has_live_processes(child_pgid)
    {
        // A child that trapped SIGTERM and exited early before supervisor signal delivery may have
        // left surviving grandchildren in its process group; terminate and confirm PGID death.
        signal_process_group(child_pgid, libc::SIGTERM);
        let grace_dl = Instant::now() + Duration::from_secs(opts.stop_grace_secs);
        while Instant::now() < grace_dl && pgid_has_live_processes(child_pgid) {
            thread::sleep(Duration::from_millis(50));
        }
        if pgid_has_live_processes(child_pgid) {
            escalated_sigkill = true;
            signal_process_group(child_pgid, libc::SIGKILL);
            let kill_dl = Instant::now() + sigkill_confirm_timeout;
            let mut last_pulse = Instant::now();
            while Instant::now() < kill_dl && pgid_has_live_processes(child_pgid) {
                if last_pulse.elapsed() >= Duration::from_millis(200) {
                    signal_process_group(child_pgid, libc::SIGKILL);
                    last_pulse = Instant::now();
                }
                thread::sleep(Duration::from_millis(25));
            }
            if pgid_has_live_processes(child_pgid) {
                pgid_confirmed_gone = false;
                let survivors: Vec<String> = live_procs_in_pgid(child_pgid as i64)
                    .into_iter()
                    .map(|p| format!("{}({})", p.pid, p.comm))
                    .collect();
                pgid_unconfirmed_reason = Some(if !survivors.is_empty() {
                    format!(
                        "process group {child_pgid} still has live process(es) after SIGKILL ({}s confirm timeout): {}",
                        sigkill_confirm_timeout.as_secs(),
                        survivors.join(", ")
                    )
                } else {
                    format!(
                        "process group {child_pgid} could not be confirmed absent after SIGKILL ({}s confirm timeout)",
                        sigkill_confirm_timeout.as_secs()
                    )
                });
            }
        }
    }

    let extra_fence_reason = if pgid_confirmed_gone {
        None
    } else {
        Some(
            pgid_unconfirmed_reason
                .unwrap_or_else(|| "child process group could not be confirmed exited".to_string()),
        )
    };
    finalize_teardown_or_fence(
        ws,
        conn,
        TeardownSpec {
            ticket_seq: seq,
            owner_pid: grant.pid,
            owner: opts.owner,
            container: None,
            container_binding: None,
            escalated_sigkill,
            overran: outcome.overran,
            signaled: outcome.signaled || late_sig != 0 || !outcome.overran,
            verify_budget: post_stop_verify_budget,
            extra_fence_reason,
        },
        verify_teardown,
    );
    Ok(final_exit_code)
}

struct TeardownSpec<'a> {
    ticket_seq: i64,
    owner_pid: i64,
    owner: &'a str,
    container: Option<&'a str>,
    container_binding: Option<ContainerBinding<'a>>,
    escalated_sigkill: bool,
    overran: bool,
    signaled: bool,
    verify_budget: Duration,
    extra_fence_reason: Option<String>,
}

/// Shared overrun/stop teardown finalizer for both `resource exec` and `resource hold`:
/// 1. Atomically clears `release_by_epoch`, writes `'teardown in progress'` fence, and snapshots
///    the ticket's CURRENT live allocations inside one `IMMEDIATE` transaction (exiting
///    immediately if ownership was lost via `release --force`, and failing closed without ever
///    falling back to the original grant on any DB/state/parse error).
/// 2. Starts the verification deadline AFTER the DB write completes and runs teardown verification
///    strictly against the snapshotted remaining allocations (re-checking ownership throughout).
/// 3. Re-checks ownership; if lost during verification, exits without fencing or releasing.
/// 4. If teardown failed, upgrades `fence_reason` to the concrete reason and emits a single
///    high-priority alert; if confirmed clean, clears the provisional fence and releases.
fn finalize_teardown_or_fence<F>(
    ws: &Workspace,
    conn: &mut Connection,
    spec: TeardownSpec<'_>,
    mut verify_teardown: F,
) where
    F: FnMut(&Workspace, &Connection, &TeardownContext<'_>) -> std::result::Result<(), String>,
{
    let seq = spec.ticket_seq;
    let owner_pid = spec.owner_pid;
    let snap = match mark_ticket_teardown_in_progress_and_snapshot(ws, conn, seq, owner_pid) {
        Ok(None) => {
            // Ticket is no longer held by this supervisor (e.g. operator ran `release --force`).
            return;
        }
        Ok(Some(snap)) => snap,
        Err(err) => {
            // Fail closed: never fall back to the original grant vector after partial releases.
            eprintln!(
                "peerswarm resource: ERROR: failed fencing and snapshotting live allocations for ticket #{seq}; refusing to stop containers/GPUs or release: {err:#}"
            );
            return;
        }
    };

    // Start the verification deadline AFTER the provisional fence write finishes so a slow/busy
    // SQLite DB never consumes the verification window and causes a false fence (R2-N3).
    let pending_drop_resources: &[String] = snap
        .pending_partial_release
        .as_ref()
        .map(|p| p.dropping_resources.as_slice())
        .unwrap_or(&[]);
    let ctx = TeardownContext {
        ticket_seq: seq,
        owner_pid,
        resources: &snap.resources,
        allocated_slots: &snap.allocated_slots,
        container: spec.container,
        container_binding: spec.container_binding,
        retired_containers: &snap.retired_containers,
        has_pending_partial_release: snap.pending_partial_release.is_some(),
        pending_partial_drop_resources: pending_drop_resources,
        escalated_sigkill: spec.escalated_sigkill,
        overran: spec.overran,
        signaled: spec.signaled,
        verify_deadline: Instant::now() + spec.verify_budget,
    };
    let verify_res = verify_teardown(ws, conn, &ctx);

    match ticket_still_held_by_pid(conn, seq, owner_pid) {
        Ok(false) => {
            // Ticket was released/reassigned while verification was running; do not fence or release.
            return;
        }
        Ok(true) => {}
        Err(err) => {
            eprintln!(
                "peerswarm resource: ERROR: failed re-checking ownership of ticket #{seq} after teardown verification: {err:#}"
            );
            return;
        }
    }

    let mut fence_reasons = Vec::new();
    if snap.partial_dropping_corrupt {
        fence_reasons.push(
            "corrupt resource_partial_releases reservation observed during teardown".to_string(),
        );
    } else if let Some(ref pending) = snap.pending_partial_release {
        // Re-check whether a pending drop settled while teardown verification ran. If it is
        // still active (e.g. remote SSH stop blocked/in-flight, including on non-fail-closed
        // locks with explicit `--container` such as `maxq-build`), never clear the reservation
        // or allocations regardless of lock policy (Review #6148/#6153 [BLOCKER 3]).
        let still_active: std::result::Result<bool, rusqlite::Error> = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM resource_partial_releases WHERE ticket_seq = ?1)",
            params![seq],
            |r| r.get(0),
        );
        match still_active {
            Ok(true) => {
                fence_reasons.push(format!(
                    "unresolved partial release reservation (token {}) remained active during teardown",
                    pending.token
                ));
            }
            Ok(false) => {}
            Err(err) => {
                fence_reasons.push(format!(
                    "failed re-checking partial release reservation (token {}) during teardown: {err}",
                    pending.token
                ));
            }
        }
    }
    if let Some(reason) = spec.extra_fence_reason {
        fence_reasons.push(reason);
    }
    if let Err(err) = verify_res {
        fence_reasons.push(err);
    }
    if !fence_reasons.is_empty() {
        let combined = fence_reasons.join("; ");
        if let Err(err) = fence_ticket_after_unconfirmed_teardown(
            ws,
            conn,
            seq,
            owner_pid,
            &snap.resources,
            spec.owner,
            &combined,
        ) {
            eprintln!(
                "peerswarm resource: ERROR: failed fencing ticket #{seq} after unconfirmed teardown ({combined}): {err:#}"
            );
        }
        return;
    }

    match release_ticket_after_confirmed_teardown_with_ws(Some(ws), conn, seq, owner_pid) {
        Ok(OrdinaryReleaseOutcome::PreservedActivePartialRelease) => {
            let reason =
                "unresolved partial release reservation appeared during final release";
            if let Err(err) = fence_ticket_after_unconfirmed_teardown(
                ws,
                conn,
                seq,
                owner_pid,
                &snap.resources,
                spec.owner,
                reason,
            ) {
                eprintln!(
                    "peerswarm resource: ERROR: failed fencing ticket #{seq} after racing partial release: {err:#}"
                );
            }
        }
        Ok(_) => {}
        Err(err) => {
            eprintln!("peerswarm resource: warning: failed releasing ticket #{seq}: {err:#}");
        }
    }
}

fn supervise_child(
    child: &mut Child,
    max_run_secs: Option<u64>,
    grant_instant: Instant,
    stop_grace_secs: u64,
    parent_claim: Option<(&Path, &str)>,
) -> Result<SuperviseOutcome> {
    supervise_child_with_timeouts(
        child,
        max_run_secs,
        grant_instant,
        stop_grace_secs,
        SIGKILL_CONFIRM_TIMEOUT,
        &RECEIVED_SIGNAL,
        parent_claim,
        || {},
    )
}

#[allow(clippy::too_many_arguments)]
fn supervise_child_with_timeouts<F>(
    child: &mut Child,
    max_run_secs: Option<u64>,
    grant_instant: Instant,
    stop_grace_secs: u64,
    sigkill_confirm_timeout: Duration,
    signal_flag: &AtomicI32,
    parent_claim: Option<(&Path, &str)>,
    mut on_enter_teardown: F,
) -> Result<SuperviseOutcome>
where
    F: FnMut(),
{
    let pgid = child.id() as i32;
    let mut stopping_since: Option<Instant> = None;
    let mut stop_reason_sig: Option<i32> = None;
    let mut overran = false;
    let mut parent_revoked = false;
    let mut child_reaped = false;
    let mut last_claim_check = Instant::now();

    let compute_exit_code = |parent_revoked: bool,
                             overran: bool,
                             stop_reason_sig: Option<i32>,
                             status_code: Option<i32>|
     -> i32 {
        if parent_revoked {
            EXIT_WORKER_LEASE_REFUSED
        } else if overran {
            EXIT_MAX_RUN_OVERRAN
        } else if let Some(sig) = stop_reason_sig {
            128 + sig
        } else {
            status_code.unwrap_or(1)
        }
    };

    loop {
        if !child_reaped {
            if let Some(status) = child.try_wait()? {
                child_reaped = true;
                if stopping_since.is_none() {
                    let mut sig = signal_flag.load(Ordering::SeqCst);
                    if sig == 0
                        && matches!(
                            status.signal(),
                            Some(libc::SIGTERM | libc::SIGINT | libc::SIGHUP)
                        )
                    {
                        // Under systemd `KillMode=control-group`, the child can die from SIGTERM
                        // milliseconds before our supervisor signal handler runs; wait briefly so
                        // container/GPU teardown is never bypassed before lease release.
                        thread::sleep(Duration::from_millis(20));
                        sig = signal_flag.load(Ordering::SeqCst);
                    }
                    if sig != 0 {
                        stop_reason_sig = Some(sig);
                        signal_process_group(pgid, sig);
                        stopping_since = Some(Instant::now());
                        on_enter_teardown();
                    } else {
                        // Normal clean child exit (no overrun/signal/revocation): preserve signal
                        // exit codes (e.g. SIGKILL -> 137) rather than masking them as exit 1.
                        return Ok(SuperviseOutcome {
                            exit_code: status
                                .code()
                                .or_else(|| status.signal().map(|s| 128 + s))
                                .unwrap_or(1),
                            overran: false,
                            signaled: false,
                            escalated_sigkill: false,
                            pgid_confirmed_gone: true,
                            pgid_unconfirmed_reason: None,
                        });
                    }
                }
            }
        }

        if child_reaped && stopping_since.is_some() && !pgid_has_live_processes(pgid) {
            return Ok(SuperviseOutcome {
                exit_code: compute_exit_code(parent_revoked, overran, stop_reason_sig, None),
                overran,
                signaled: stop_reason_sig.is_some(),
                escalated_sigkill: false,
                pgid_confirmed_gone: true,
                pgid_unconfirmed_reason: None,
            });
        }

        if stopping_since.is_none() {
            let sig = signal_flag.load(Ordering::SeqCst);
            if sig != 0 {
                stop_reason_sig = Some(sig);
                // Signal the child process group BEFORE writing the provisional teardown fence so
                // a busy SQLite DB cannot delay stopping the workload (R2-N2).
                signal_process_group(pgid, sig);
                stopping_since = Some(Instant::now());
                on_enter_teardown();
            } else if let Some(max_s) = max_run_secs {
                if grant_instant.elapsed() >= Duration::from_secs(max_s) {
                    overran = true;
                    eprintln!(
                        "peerswarm resource: --max-run {}s exceeded; sending SIGTERM to process group {} (stop grace {}s)",
                        max_s, pgid, stop_grace_secs
                    );
                    signal_process_group(pgid, libc::SIGTERM);
                    stopping_since = Some(Instant::now());
                    on_enter_teardown();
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
                let kill_deadline = Instant::now() + sigkill_confirm_timeout;
                let mut last_kill_pulse = Instant::now();
                let mut pgid_gone = false;
                loop {
                    if !child_reaped && child.try_wait()?.is_some() {
                        child_reaped = true;
                    }
                    if child_reaped && !pgid_has_live_processes(pgid) {
                        pgid_gone = true;
                        break;
                    }
                    if Instant::now() >= kill_deadline {
                        break;
                    }
                    if last_kill_pulse.elapsed() >= SIGKILL_REPULSE_INTERVAL {
                        signal_process_group(pgid, libc::SIGKILL);
                        last_kill_pulse = Instant::now();
                    }
                    let sleep_dur = kill_deadline
                        .saturating_duration_since(Instant::now())
                        .min(Duration::from_millis(50));
                    if !sleep_dur.is_zero() {
                        thread::sleep(sleep_dur);
                    }
                }
                let unconfirmed_reason = if pgid_gone {
                    None
                } else {
                    let survivors: Vec<String> = live_procs_in_pgid(pgid as i64)
                        .into_iter()
                        .map(|p| format!("{}({})", p.pid, p.comm))
                        .collect();
                    let detail = if !survivors.is_empty() {
                        format!(
                            "process group {pgid} still has live process(es) after SIGKILL ({}s confirm timeout): {}",
                            sigkill_confirm_timeout.as_secs(),
                            survivors.join(", ")
                        )
                    } else if !child_reaped {
                        format!(
                            "direct child PID {pgid} was not reaped after SIGKILL ({}s confirm timeout)",
                            sigkill_confirm_timeout.as_secs()
                        )
                    } else {
                        format!(
                            "process group {pgid} could not be confirmed absent after SIGKILL ({}s confirm timeout)",
                            sigkill_confirm_timeout.as_secs()
                        )
                    };
                    Some(detail)
                };
                return Ok(SuperviseOutcome {
                    exit_code: compute_exit_code(
                        parent_revoked,
                        overran,
                        stop_reason_sig,
                        Some(137),
                    ),
                    overran,
                    signaled: stop_reason_sig.is_some(),
                    escalated_sigkill: true,
                    pgid_confirmed_gone: pgid_gone,
                    pgid_unconfirmed_reason: unconfirmed_reason,
                });
            }
        }

        let poll_sleep = if stopping_since.is_some() {
            Duration::from_millis(50)
        } else {
            Duration::from_millis(150)
        };
        thread::sleep(poll_sleep);
    }
}

/// Daemon lease holder (replaces `build-resource.py` long-lived leases and Python `with` locks).
/// On `--max-run`, keeps the lease held across `--stop-grace` while the caller tears down,
/// confirms owned container/GPU teardown, and durably fences with alert if cleanup cannot be
/// confirmed or the caller never releases within stop grace.
pub fn hold_locks(ws: &Workspace, conn: &mut Connection, opts: HoldOptions<'_>) -> Result<i32> {
    install_signal_handlers();
    let caller_signal_budget = Duration::from_secs(
        opts.stop_grace_secs
            .clamp(2, HOLD_SIGNAL_VERIFY_MAX_WAIT.as_secs()),
    );
    let overrun_budget = Duration::from_secs(
        opts.stop_grace_secs
            .clamp(2, POST_STOP_VERIFY_MAX_WAIT.as_secs()),
    );
    hold_locks_with_teardown(
        ws,
        conn,
        opts,
        &RECEIVED_SIGNAL,
        caller_signal_budget,
        overrun_budget,
        |ws, conn, ctx| verify_and_stop_workload_teardown(ws, conn, ctx),
    )
}

#[allow(clippy::too_many_arguments)]
fn hold_locks_with_teardown<F>(
    ws: &Workspace,
    conn: &mut Connection,
    opts: HoldOptions<'_>,
    signal_flag: &AtomicI32,
    caller_signal_verify_budget: Duration,
    overrun_verify_budget: Duration,
    verify_teardown: F,
) -> Result<i32>
where
    F: FnMut(&Workspace, &Connection, &TeardownContext<'_>) -> std::result::Result<(), String>,
{
    let resolved_locks = if let Some(pool) = opts.pool {
        if !opts.pool_allow.is_empty() {
            bail!("--pool-allow requires counted pool lock syntax (e.g. --locks sparks:1), not --pool");
        }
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
    let grant = match acquire_ticket_with_pool_options_deadline(
        ws,
        conn,
        &resolved_locks,
        if opts.pool.is_some() { None } else { opts.prefer },
        &opts.pool_allow,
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
        opts.wait_fenced,
        opts.allow_drained,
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
    let container_bound_resource = grant.granted_locks.first().cloned();
    let container_bound_ssh_host = container_bound_resource
        .as_deref()
        .and_then(|r| resource_owner_host(ws, r));
    let container_binding = opts.container.map(|_| ContainerBinding {
        resource: container_bound_resource.as_deref(),
        ssh_host: container_bound_ssh_host.as_deref(),
    });
    let mut exit_code = 0;
    let mut overran = false;
    let mut grace_started: Option<Instant> = None;
    let mut caller_released = false;

    loop {
        let sig = signal_flag.load(Ordering::SeqCst);
        if sig != 0 {
            caller_released = true;
            if !overran {
                exit_code = 128 + sig;
            }
            break;
        }
        if initial_ppid > 1 && unsafe { libc::getppid() } != initial_ppid {
            // Parent exited without signalling us; clean up automatically
            caller_released = true;
            break;
        }
        if let Some(started) = grace_started {
            if started.elapsed() >= Duration::from_secs(opts.stop_grace_secs) {
                eprintln!(
                    "peerswarm resource: stop grace {}s elapsed after --max-run for ticket #{} while caller PID {} did not release",
                    opts.stop_grace_secs, grant.ticket_seq, initial_ppid
                );
                break;
            }
        } else if let Some(max_s) = opts.max_run_secs {
            if grant_instant.elapsed() >= Duration::from_secs(max_s) {
                overran = true;
                exit_code = EXIT_MAX_RUN_OVERRAN;
                grace_started = Some(Instant::now());
                match mark_ticket_teardown_in_progress(conn, grant.ticket_seq, grant.pid) {
                    Ok(false) => {
                        // Ticket was already released/reassigned before overrun grace began.
                        break;
                    }
                    Ok(true) => {}
                    Err(err) => {
                        eprintln!(
                            "peerswarm resource: warning: failed marking ticket #{} teardown in progress: {err:#}",
                            grant.ticket_seq
                        );
                    }
                }
                eprintln!(
                    "peerswarm resource: --max-run {}s exceeded for ticket #{}; holding lease up to {}s stop grace while caller tears down",
                    max_s, grant.ticket_seq, opts.stop_grace_secs
                );
                if opts.stop_grace_secs == 0 {
                    break;
                }
            }
        }
        let poll_sleep = if grace_started.is_some() {
            Duration::from_millis(50)
        } else {
            Duration::from_millis(200)
        };
        thread::sleep(poll_sleep);
    }

    if overran || opts.container.is_some() {
        let budget = if caller_released {
            caller_signal_verify_budget
        } else {
            overrun_verify_budget
        };
        let extra_fence_reason = if overran && !caller_released {
            Some(format!(
                "hold caller PID {initial_ppid} remained alive after --max-run {}s + --stop-grace {}s without releasing",
                opts.max_run_secs.unwrap_or(0),
                opts.stop_grace_secs
            ))
        } else {
            None
        };
        finalize_teardown_or_fence(
            ws,
            conn,
            TeardownSpec {
                ticket_seq: grant.ticket_seq,
                owner_pid: grant.pid,
                owner: opts.owner,
                container: opts.container,
                container_binding,
                escalated_sigkill: overran && !caller_released,
                overran,
                signaled: false,
                verify_budget: budget,
                extra_fence_reason,
            },
            verify_teardown,
        );
        return Ok(exit_code);
    }

    match release_ticket_guarding_cancellation(conn, grant.ticket_seq, grant.pid) {
        Ok(OrdinaryReleaseOutcome::ReleasedOrPreserved)
        | Ok(OrdinaryReleaseOutcome::PreservedActivePartialRelease) => {}
        Ok(OrdinaryReleaseOutcome::CancelledRequiresTeardown) => {
            finalize_teardown_or_fence(
                ws,
                conn,
                TeardownSpec {
                    ticket_seq: grant.ticket_seq,
                    owner_pid: grant.pid,
                    owner: opts.owner,
                    container: opts.container,
                    container_binding,
                    escalated_sigkill: false,
                    overran: false,
                    signaled: true,
                    verify_budget: caller_signal_verify_budget,
                    extra_fence_reason: None,
                },
                verify_teardown,
            );
        }
        Err(err) => {
            eprintln!(
                "peerswarm resource: warning: failed releasing ticket #{}: {err:#}",
                grant.ticket_seq
            );
        }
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
    let pool_prefer = match opts.prefer {
        Some(raw) => parse_pool_prefer_arg(raw)?,
        None => Vec::new(),
    };
    let pool_allow = parse_pool_allow_args(&opts.pool_allow)?;
    if let Err(reason) = check_worker_pool_allow(ws, &lease.held_locks, &pool_allow) {
        eprintln!("peerswarm resource: worker mode refused lock: {reason}");
        return Ok(EXIT_WORKER_LEASE_REFUSED);
    }
    check_worker_pool_prefer(ws, &pool_prefer, &pool_allow)?;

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

    let outcome = supervise_child(
        &mut child,
        opts.max_run_secs,
        grant_instant,
        opts.stop_grace_secs,
        Some((&lease.claim_dir, &lease.fence_id)),
    )?;
    if !outcome.pgid_confirmed_gone {
        eprintln!(
            "peerswarm resource: warning: worker-mode process group teardown unconfirmed: {}",
            outcome
                .pgid_unconfirmed_reason
                .as_deref()
                .unwrap_or("unknown")
        );
    }
    Ok(outcome.exit_code)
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
    let pool_prefer = match opts.prefer {
        Some(raw) => parse_pool_prefer_arg(raw)?,
        None => Vec::new(),
    };
    let pool_allow = parse_pool_allow_args(&opts.pool_allow)?;
    if let Err(reason) = check_worker_pool_allow(ws, &lease.held_locks, &pool_allow) {
        eprintln!("peerswarm resource: worker mode refused hold: {reason}");
        return Ok(EXIT_WORKER_LEASE_REFUSED);
    }
    check_worker_pool_prefer(ws, &pool_prefer, &pool_allow)?;

    let (pool_grants, env) = build_grant_pool_metadata(ws, &lease.held_locks, &[]);
    let grant = GrantInfo {
        ticket_seq: lease.ticket_seq,
        host: Some(lease.worker_host.clone()),
        resources: lease.held_locks.clone(),
        granted_locks: lease.held_locks.clone(),
        locks_held: lease.held_locks.clone(),
        pool_grants,
        env,
        legacy_bare_aliases: Vec::new(),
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
        let dl = Instant::now() + HOLD_SIGNAL_VERIFY_MAX_WAIT;
        if let Err(err) =
            stop_and_confirm_container(container, None, None, dl, None, &TeardownTools::system())
        {
            eprintln!("peerswarm resource: warning: failed confirming worker container '{container}' stopped: {err}");
        }
    }

    Ok(exit_code)
}

fn stop_and_confirm_container(
    container: &str,
    ssh_host: Option<&str>,
    expected_ws_id: Option<&str>,
    deadline: Instant,
    ownership: Option<TicketOwnership<'_>>,
    tools: &TeardownTools,
) -> std::result::Result<(), String> {
    let trimmed = container.trim();
    if trimmed.is_empty() || trimmed.chars().any(char::is_control) {
        return Err(format!("invalid container identifier {container:?}"));
    }
    if let Some(own) = ownership {
        if !own.is_still_held()? {
            return Ok(());
        }
    }

    let run_docker = |docker_args: &[&str], dl: Instant| -> std::result::Result<Output, BoundedCmdError> {
        if let Some(host) = ssh_host {
            let remote_cmd = std::iter::once("docker")
                .chain(docker_args.iter().copied())
                .map(crate::tmux::shell_quote)
                .collect::<Vec<_>>()
                .join(" ");
            run_teardown_cmd_bounded(
                &tools.ssh_bin,
                &[
                    "-n",
                    "-o",
                    "BatchMode=yes",
                    "-o",
                    "ConnectTimeout=5",
                    "--",
                    host,
                    &remote_cmd,
                ],
                false,
                tools.path_override.as_deref(),
                dl,
            )
        } else {
            run_teardown_cmd_bounded(
                &tools.docker_bin,
                docker_args,
                false,
                tools.path_override.as_deref(),
                dl,
            )
        }
    };

    let target_name = trimmed.trim_start_matches('/');
    let inspect_fmt = EXPLICIT_CONTAINER_INSPECT_FMT;

    let check_ps_present = |match_target: &str, match_by_name: bool, dl: Instant| -> std::result::Result<bool, String> {
        match run_docker(&["ps", "--no-trunc", "--format", "{{.ID}}|{{.Names}}"], dl) {
            Ok(ps_out) if ps_out.status.success() => {
                let present = String::from_utf8_lossy(&ps_out.stdout)
                    .lines()
                    .any(|line| {
                        let mut parts = line.trim().splitn(2, '|');
                        let id = parts.next().unwrap_or("").trim();
                        let name = parts.next().unwrap_or("").trim().trim_start_matches('/');
                        (!id.is_empty() && (id == match_target || id.starts_with(match_target)))
                            || (match_by_name && name == target_name)
                    });
                Ok(present)
            }
            Ok(ps_out) => Err(format!(
                "cannot confirm container '{trimmed}' stopped: docker ps failed (exit {:?}): {}",
                ps_out.status.code(),
                String::from_utf8_lossy(&ps_out.stderr).trim()
            )),
            Err(err) => Err(format!(
                "cannot confirm container '{trimmed}' stopped: docker ps error ({err:?})"
            )),
        }
    };

    // Inspect container identity and ownership labels BEFORE issuing `docker stop` so we never
    // stop a same-name container owned by another ticket or workspace, and stop by immutable ID
    // whenever Docker returns one (Review #6148 [BLOCKER 1]).
    let (stop_target, pinned_id) = loop {
        if let Some(own) = ownership {
            if !own.is_still_held()? {
                return Ok(());
            }
        }
        let check_dl = deadline
            .min(Instant::now() + Duration::from_secs(5))
            .max(Instant::now() + Duration::from_secs(2));
        match run_docker(
            &["inspect", "--type", "container", "--format", inspect_fmt, trimmed],
            check_dl,
        ) {
            Ok(out) if out.status.success() => {
                let stdout = String::from_utf8_lossy(&out.stdout);
                let line = stdout.trim();
                if line.contains('|') {
                    let mut parts = line.splitn(4, '|');
                    let id = parts.next().unwrap_or("").trim();
                    let running = parts.next().unwrap_or("").trim();
                    let ws_label = parts.next().unwrap_or("").trim();
                    let ticket_label = parts.next().unwrap_or("").trim();
                    if let Some(own) = ownership {
                        if !ticket_label.is_empty() && ticket_label != own.seq.to_string() {
                            return Err(format!(
                                "refusing to stop container '{trimmed}': labeled for ticket #{ticket_label}, not ticket #{}",
                                own.seq
                            ));
                        }
                    }
                    if let Some(exp_ws) = expected_ws_id.filter(|s| !s.trim().is_empty()) {
                        if !ws_label.is_empty() && ws_label != exp_ws.trim() {
                            return Err(format!(
                                "refusing to stop container '{trimmed}': labeled for workspace '{ws_label}', not '{}'",
                                exp_ws.trim()
                            ));
                        }
                    }
                    if running == "false" {
                        return Ok(());
                    }
                    if !id.is_empty() {
                        break (id.to_string(), true);
                    }
                    break (trimmed.to_string(), false);
                }
                if line == "false" {
                    return Ok(());
                }
                break (trimmed.to_string(), false);
            }
            Ok(_) => {
                if !check_ps_present(target_name, true, check_dl)? {
                    return Ok(());
                }
                if Instant::now() >= deadline {
                    return Err(format!(
                        "cannot inspect running container '{trimmed}' before teardown deadline; refusing unverified docker stop"
                    ));
                }
                let sleep_dur = deadline
                    .saturating_duration_since(Instant::now())
                    .min(Duration::from_millis(200));
                thread::sleep(sleep_dur);
            }
            Err(BoundedCmdError::NotFound) => {
                return Err(format!(
                    "failed inspecting container '{trimmed}': docker/ssh CLI not found"
                ));
            }
            Err(BoundedCmdError::TimedOut) => {
                return Err(format!(
                    "timed out inspecting container '{trimmed}' before teardown deadline"
                ));
            }
            Err(BoundedCmdError::Failed(msg)) => {
                return Err(format!("failed inspecting container '{trimmed}': {msg}"));
            }
        }
    };

    // Issue bounded graceful stop against the inspected target (re-checking ticket ownership
    // immediately beforehand).
    match run_bounded_docker_stop(&stop_target, ssh_host, false, deadline, ownership, tools)? {
        DockerStopOutcome::OwnershipLost => return Ok(()),
        DockerStopOutcome::Attempted(Ok(_)) => {}
        DockerStopOutcome::Attempted(Err(BoundedCmdError::NotFound)) => {
            return Err(format!(
                "failed stopping container '{trimmed}': docker/ssh CLI not found"
            ));
        }
        DockerStopOutcome::Attempted(Err(BoundedCmdError::TimedOut)) => {
            return Err(format!(
                "timed out stopping container '{trimmed}' before teardown deadline"
            ));
        }
        DockerStopOutcome::Attempted(Err(BoundedCmdError::Failed(msg))) => {
            return Err(format!("failed stopping container '{trimmed}': {msg}"));
        }
    }

    loop {
        if let Some(own) = ownership {
            if !own.is_still_held()? {
                return Ok(());
            }
        }
        let check_dl = deadline
            .min(Instant::now() + Duration::from_secs(5))
            .max(Instant::now() + Duration::from_secs(2));
        match run_docker(
            &[
                "inspect",
                "--type",
                "container",
                "--format",
                "{{.State.Running}}",
                &stop_target,
            ],
            check_dl,
        ) {
            Ok(out) if out.status.success() => {
                let running = String::from_utf8_lossy(&out.stdout);
                if running.trim() == "false" {
                    return Ok(());
                }
            }
            Ok(_) => {
                // Container may have been auto-removed (`--rm`), or Docker daemon may be unreachable.
                // Confirm absence authoritatively via `docker ps` without parsing localized error text.
                match check_ps_present(
                    if pinned_id {
                        &stop_target
                    } else {
                        target_name
                    },
                    !pinned_id,
                    check_dl,
                ) {
                    Ok(false) => return Ok(()),
                    Ok(true) => {}
                    Err(err) => {
                        if Instant::now() >= deadline {
                            return Err(err);
                        }
                    }
                }
            }
            Err(err) => {
                if Instant::now() >= deadline {
                    return Err(format!(
                        "cannot confirm container '{trimmed}' stopped: docker inspect error ({err:?})"
                    ));
                }
            }
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "container '{trimmed}' is still running after teardown deadline"
            ));
        }
        let sleep_dur = deadline
            .saturating_duration_since(Instant::now())
            .min(Duration::from_millis(200));
        thread::sleep(sleep_dur);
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
            let row: Option<(String, i64, i64, Option<i64>, Option<String>, String)> = tx
                .query_row(
                    "SELECT state, pid, pid_start_ticks, fenced_job_id, fence_reason, resources_json FROM resource_tickets WHERE seq = ?1",
                    params![seq],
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
            let Some((state, pid, ticks, fenced_job_id, fence_reason, resources_json)) = row else {
                bail!("resource ticket #{seq} not found");
            };
            if state == "released" {
                tx.commit()?;
                return Ok(());
            }
            if is_ticket_fenced(fenced_job_id, fence_reason.as_deref()) && !force {
                let job_part = fenced_job_id
                    .map(|jid| format!(" to job #{jid}"))
                    .unwrap_or_default();
                let reason_part = fence_reason
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(|r| format!(" ({r})"))
                    .unwrap_or_default();
                bail!(
                    "ticket #{seq} is durably fenced{job_part}{reason_part}; verify cleanup before authorizing a forced release"
                );
            }
            let partial_row: Option<(String, i64, String)> = tx
                .query_row(
                    "SELECT token, caller_pid, started_at FROM resource_partial_releases WHERE ticket_seq = ?1",
                    params![seq],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .optional()?;
            if let Some((_, caller_pid, started_at)) = &partial_row {
                if !force {
                    bail!(
                        "ticket #{seq} has an active partial release in progress (caller PID {caller_pid}, started {started_at}); wait for it to finish or verify cleanup before passing --force"
                    );
                }
            }
            if is_process_alive(pid, ticks) && !force {
                bail!(
                    "ticket #{seq} is still owned by live PID {pid}; pass --force to forcibly release"
                );
            }
            tx.execute(
                "DELETE FROM resource_partial_releases WHERE ticket_seq = ?1",
                params![seq],
            )?;
            reparent_nested_children_raw(&tx, seq)?;
            tx.execute("DELETE FROM resource_allocations WHERE ticket_seq = ?1", params![seq])?;
            tx.execute(
                "UPDATE resource_tickets SET fenced_job_id = NULL, fence_reason = NULL, state = 'released', released_at = ?1, release_by_epoch = NULL WHERE seq = ?2",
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
                    "fence_reason": fence_reason,
                    "partial_release_token": partial_row.as_ref().map(|(tok, _, _)| tok.as_str()),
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

/// Options for [`drop_ticket_locks`] (`peerswarm resource drop`).
#[derive(Debug)]
pub struct DropOptions<'a> {
    pub seq: i64,
    pub locks: Vec<String>,
    pub ready_file: Option<&'a Path>,
    pub container: Option<&'a str>,
    /// Explicit cooperative revocation: waives missing-evidence refusal when dropping locks
    /// without positive scoped teardown evidence (requires holder PID, ancestor PID, or matching
    /// `--ready-file`; incompatible with `--container`; safe concrete probes still execute).
    pub surrender: bool,
    pub force: bool,
    pub verify_budget: Duration,
}

/// Result of an atomic partial release (`peerswarm resource drop`).
#[derive(Debug, Clone, Serialize)]
pub struct DropResult {
    pub ticket_seq: i64,
    pub dropped_locks: Vec<String>,
    pub remaining_locks: Vec<String>,
    pub authorized_by: String,
    pub teardown_checked: bool,
    pub surrendered: bool,
}

#[derive(Debug, Clone)]
pub(crate) struct DropTeardownContext<'a> {
    pub ticket_seq: i64,
    pub owner_pid: i64,
    #[cfg_attr(not(test), allow(dead_code))]
    pub dropped_resources: &'a [String],
    #[cfg_attr(not(test), allow(dead_code))]
    pub dropped_slots: &'a BTreeMap<String, Vec<i64>>,
    #[cfg_attr(not(test), allow(dead_code))]
    pub remaining_resources: &'a [String],
    pub container: Option<&'a str>,
    pub remote_container_hosts: &'a [String],
    pub remote_fail_closed_hosts: &'a [String],
    pub local_has_container_target: bool,
    pub local_fail_closed: bool,
    pub local_fail_closed_remains: bool,
    pub local_gpu_indices: &'a [u32],
    pub local_non_gpu_fail_closed_locks: &'a [String],
    pub cooperative_surrender: bool,
    pub ws_id: &'a str,
    pub job_identity: Option<&'a ResolvedJobIdentity>,
    pub verify_deadline: Instant,
}

fn verify_drop_workload_teardown(
    ws: &Workspace,
    conn: &Connection,
    ctx: &DropTeardownContext<'_>,
) -> std::result::Result<(), String> {
    verify_drop_workload_teardown_with_tools(ws, conn, ctx, &TeardownTools::system())
}

fn verify_drop_workload_teardown_with_tools(
    ws: &Workspace,
    conn: &Connection,
    ctx: &DropTeardownContext<'_>,
    tools: &TeardownTools,
) -> std::result::Result<(), String> {
    let ownership = TicketOwnership {
        conn,
        seq: ctx.ticket_seq,
        expected_pid: ctx.owner_pid,
    };
    if !ownership.is_still_held()? {
        return Ok(());
    }

    let mut errors: Vec<String> = Vec::new();
    let mut remote_confirmed_hosts: HashSet<&str> = HashSet::new();
    let mut local_container_confirmed = false;
    if let Some(container) = ctx.container {
        for host in ctx.remote_container_hosts {
            match stop_and_confirm_container(
                container,
                Some(host.as_str()),
                Some(ctx.ws_id),
                ctx.verify_deadline,
                Some(ownership),
                tools,
            ) {
                Ok(()) => {
                    remote_confirmed_hosts.insert(host.as_str());
                }
                Err(err) => {
                    errors.push(format!("{host}: {err}"));
                }
            }
            if !ownership.is_still_held()? {
                return Ok(());
            }
        }
        if ctx.local_has_container_target {
            match stop_and_confirm_container(
                container,
                None,
                Some(ctx.ws_id),
                ctx.verify_deadline,
                Some(ownership),
                tools,
            ) {
                Ok(()) => {
                    local_container_confirmed = true;
                }
                Err(err) => {
                    errors.push(err);
                }
            }
            if !ownership.is_still_held()? {
                return Ok(());
            }
        }
    }

    // Never probe the host's live Docker socket, SSH remotes, or live GPUs during isolated unit
    // tests unless explicitly wired to mock tools.
    if !tools.skip_host_probe_isolation_guard
        && (crate::config::is_test_env_isolation_active()
            || crate::tmux::is_test_tmux_isolation_active())
    {
        return if errors.is_empty() {
            Ok(())
        } else {
            Err(errors.join("; "))
        };
    }

    let job_probe_identity = ctx.job_identity.and_then(|ident| {
        let jid = ident.job_id.filter(|&id| id > 0).unwrap_or(0);
        let unit = ident.unit_name.as_deref().map(str::trim).unwrap_or("");
        if jid > 0 || !unit.is_empty() {
            Some((jid, unit))
        } else {
            None
        }
    });
    for host in ctx.remote_fail_closed_hosts {
        if !ownership.is_still_held()? {
            return Ok(());
        }
        if let Some((jid, unit)) = job_probe_identity {
            let check =
                run_remote_job_teardown_check(ws, host, jid, unit, ctx.verify_deadline, tools);
            match check {
                crate::docker_teardown::DockerTeardownCheck::ConfirmedClear { .. } => {
                    remote_confirmed_hosts.insert(host.as_str());
                }
                crate::docker_teardown::DockerTeardownCheck::StillRunning { reason } => {
                    errors.push(format!("{host}: {reason}"));
                }
                crate::docker_teardown::DockerTeardownCheck::Unknown { reason } => {
                    errors.push(format!("{host}: {reason}"));
                }
            }
        } else {
            let container_attempted = ctx.container.is_some()
                && ctx.remote_container_hosts.iter().any(|h| h == host);
            if !remote_confirmed_hosts.contains(host.as_str())
                && !container_attempted
                && !ctx.cooperative_surrender
            {
                errors.push(format!(
                    "{host}: refusing unverified remote partial release without positive scoped teardown evidence; pass --container <name>, run under a durable job with container labels, or pass --surrender for explicit cooperative revocation"
                ));
            }
        }
    }
    if !ownership.is_still_held()? {
        return Ok(());
    }

    if !ctx.local_gpu_indices.is_empty() {
        if let Err(err) = stop_and_confirm_local_gpus_clear(
            ctx.local_gpu_indices,
            ctx.verify_deadline,
            ownership,
            tools,
        ) {
            errors.push(err);
        }
        if !ownership.is_still_held()? {
            return Ok(());
        }
    }

    // Only check local labelled job containers when no other local fail-closed resource remains
    // held on the ticket, avoiding stopping containers owned by a retained local resource (e.g.
    // holding `gpu0,gpu1` and dropping `gpu0`, or holding `gpu0,export-mem` and dropping `export-mem`).
    // When a local non-GPU fail-closed lock (e.g. `export-mem`) is dropped while another local
    // fail-closed lock remains held, positive scoped `--container` verification or explicit
    // cooperative `--surrender` is required (never silently return `Ok`).
    if ctx.local_fail_closed && !ctx.local_fail_closed_remains {
        if let Err(err) = stop_and_confirm_labelled_job_containers(
            ctx.ws_id,
            ctx.job_identity,
            ctx.ticket_seq,
            ctx.verify_deadline,
            true,
            ownership,
            tools,
        ) {
            errors.push(err);
        }
    } else if !ctx.local_non_gpu_fail_closed_locks.is_empty() && ctx.local_fail_closed_remains {
        let local_container_attempted = ctx.container.is_some() && ctx.local_has_container_target;
        if !local_container_confirmed && !local_container_attempted && !ctx.cooperative_surrender {
            errors.push(format!(
                "refusing unverified partial release of [{}] while other local fail-closed resource(s) remain held: cannot safely probe shared job containers without affecting retained resources; pass --container <name> for positive scoped verification or --surrender for explicit cooperative revocation",
                ctx.local_non_gpu_fail_closed_locks.join(", ")
            ));
        }
    }

    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors.join("; "))
    }
}

fn verify_drop_ready_file(ready_file: &Path, seq: i64, expected_pid: i64) -> Result<()> {
    let raw = std::fs::read_to_string(ready_file).with_context(|| {
        format!(
            "failed reading --ready-file {} for ticket #{seq}",
            ready_file.display()
        )
    })?;
    let val: serde_json::Value = serde_json::from_str(&raw).with_context(|| {
        format!(
            "invalid JSON in --ready-file {} for ticket #{seq}",
            ready_file.display()
        )
    })?;
    let file_seq = val.get("ticket_seq").and_then(serde_json::Value::as_i64);
    let file_pid = val.get("pid").and_then(serde_json::Value::as_i64);
    if file_seq != Some(seq) {
        bail!(
            "--ready-file {} matches ticket_seq {:?}, not ticket #{seq}",
            ready_file.display(),
            file_seq
        );
    }
    if file_pid != Some(expected_pid) {
        bail!(
            "--ready-file {} matches holder PID {:?}, not current holder PID {expected_pid} of ticket #{seq}",
            ready_file.display(),
            file_pid
        );
    }
    Ok(())
}

fn authorize_drop_caller(
    seq: i64,
    holder_pid: i64,
    holder_ticks: i64,
    ready_file: Option<&Path>,
    force: bool,
) -> Result<&'static str> {
    if let Some(rf) = ready_file {
        match verify_drop_ready_file(rf, seq, holder_pid) {
            Ok(()) => return Ok("ready_file"),
            Err(err) if !force => return Err(err),
            Err(_) => return Ok("force"),
        }
    }
    let (my_pid, my_ticks) = current_pid_and_ticks();
    if my_pid == holder_pid && my_ticks == holder_ticks {
        return Ok("holder_pid");
    }
    if ancestor_pids(my_pid)
        .into_iter()
        .any(|(p, t)| p == holder_pid && t == holder_ticks)
    {
        return Ok("ancestor_pid");
    }
    if force {
        return Ok("force");
    }
    bail!(
        "unauthorized partial release on ticket #{seq} (held by PID {holder_pid}): caller PID {my_pid} is not the holder or descendant; pass --ready-file matching ticket #{seq} or --force for operator recovery"
    );
}

fn load_ticket_allocations_map_in_tx(
    tx: &rusqlite::Transaction<'_>,
    seq: i64,
) -> Result<BTreeMap<String, Vec<i64>>> {
    let mut stmt = tx.prepare(
        "SELECT resource, slot_index FROM resource_allocations
          WHERE ticket_seq = ?1
          ORDER BY resource ASC, slot_index ASC",
    )?;
    let mut out: BTreeMap<String, Vec<i64>> = BTreeMap::new();
    for row in stmt.query_map(params![seq], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))
    })? {
        let (res, slot) = row?;
        out.entry(res).or_default().push(slot);
    }
    Ok(out)
}

fn clear_partial_release_reservation(
    conn: &mut Connection,
    seq: i64,
    token: &str,
) -> Result<()> {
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
            tx.execute(
                "DELETE FROM resource_partial_releases WHERE ticket_seq = ?1 AND token = ?2",
                params![seq, token],
            )?;
            tx.commit()?;
            Ok(())
        },
    )
}

#[allow(clippy::too_many_arguments)]
fn commit_partial_release_tx(
    ws: &Workspace,
    tx: &rusqlite::Transaction<'_>,
    seq: i64,
    dropped_locks: &[String],
    remaining_locks: &[String],
    reservation_token: Option<&str>,
    owner: &str,
    authorized_by: &str,
    force: bool,
    surrendered: bool,
    container: Option<&str>,
    teardown_checked: bool,
) -> Result<()> {
    for res in dropped_locks {
        tx.execute(
            "DELETE FROM resource_allocations WHERE ticket_seq = ?1 AND resource = ?2",
            params![seq, res],
        )?;
    }
    let granted_json = serde_json::to_string(remaining_locks)?;
    let updated = tx.execute(
        "UPDATE resource_tickets
            SET granted_resources_json = ?1
          WHERE seq = ?2 AND state = 'held'",
        params![granted_json, seq],
    )?;
    if updated != 1 {
        bail!("ticket #{seq} changed state before partial release commit");
    }
    if let Some(tok) = reservation_token {
        tx.execute(
            "DELETE FROM resource_partial_releases WHERE ticket_seq = ?1 AND token = ?2",
            params![seq, tok],
        )?;
    }
    let actor = std::env::var("PEERSWARM_PEER")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| {
            if force {
                "operator".to_string()
            } else if !owner.trim().is_empty() {
                owner.to_string()
            } else {
                "operator".to_string()
            }
        });
    let summary = format!(
        "Partially released [{}] from ticket #{seq} (remaining: [{}]){}",
        dropped_locks.join(", "),
        remaining_locks.join(", "),
        if surrendered {
            " [cooperative surrender]"
        } else {
            ""
        }
    );
    let (retired_container_hosts, retired_container_local) = if container.is_some() {
        let mut hosts: BTreeSet<String> = BTreeSet::new();
        let mut has_local = false;
        for r in dropped_locks {
            if let Some(host) = resource_owner_host(ws, r) {
                hosts.insert(host);
            } else {
                has_local = true;
            }
        }
        (hosts.into_iter().collect::<Vec<String>>(), has_local)
    } else {
        (Vec::new(), false)
    };
    log_event(
        tx,
        "resource.partial_release",
        &actor,
        &summary,
        Some(&serde_json::json!({
            "ticket_seq": seq,
            "dropped_resources": dropped_locks,
            "remaining_resources": remaining_locks,
            "authorized_by": authorized_by,
            "forced": force,
            "cooperative_surrender": surrendered,
            "container": container,
            "retired_container_hosts": retired_container_hosts,
            "retired_container_local": retired_container_local,
            "teardown_checked": teardown_checked,
        })),
    )?;
    Ok(())
}

/// Atomically release a subset of locks from a held ticket (`peerswarm resource drop`).
///
/// Enforces RFC #1719 §2.1 & §6 Codex [BLOCKER 2]:
/// 1. Validates ticket state (`held`), non-fenced status (`!is_ticket_fenced`), authorization
///    (holder PID, ancestor PID, matching `--ready-file`, or `--force`), member+companion closure
///    (refusing partial-slot and companion-only drops), and non-empty remainder inside an
///    `IMMEDIATE` transaction, writing a guarded reservation in `resource_partial_releases`.
/// 2. Releases the SQLite writer lock before running fail-closed container/GPU teardown checks
///    for any dropped resource with `fail_closed_teardown = true` (or `--container`).
/// 3. Re-enters an `IMMEDIATE` transaction to revalidate ownership, `state = 'held'`, non-fenced
///    status, reservation token, and exact still-held allocations before deleting the dropped
///    allocations, updating `granted_resources_json`, clearing the reservation, and logging
///    `resource.partial_release`.
pub fn drop_ticket_locks(
    ws: &Workspace,
    conn: &mut Connection,
    opts: DropOptions<'_>,
) -> Result<DropResult> {
    drop_ticket_locks_with_teardown(ws, conn, opts, |ws, conn, ctx| {
        verify_drop_workload_teardown(ws, conn, ctx)
    })
}

pub(crate) fn drop_ticket_locks_with_teardown<F>(
    ws: &Workspace,
    conn: &mut Connection,
    opts: DropOptions<'_>,
    mut verify_teardown: F,
) -> Result<DropResult>
where
    F: FnMut(&Workspace, &Connection, &DropTeardownContext<'_>) -> std::result::Result<(), String>,
{
    let seq = opts.seq;
    if opts.surrender && opts.container.is_some() {
        bail!(
            "--surrender cannot be combined with --container on ticket #{seq} (use --container for positive scoped teardown verification, or --surrender alone for explicit cooperative revocation)"
        );
    }
    let mut requested: Vec<String> = Vec::new();
    let mut seen_raw: HashSet<String> = HashSet::new();
    for raw in &opts.locks {
        let trimmed = raw.trim().trim_end_matches(".lock");
        if trimmed.is_empty() {
            bail!("invalid empty lock name in resource drop request");
        }
        if trimmed.contains(':') {
            bail!(
                "counted pool token '{trimmed}' is not valid for resource drop; specify concrete lock name(s)"
            );
        }
        if !seen_raw.insert(trimmed.to_string()) {
            bail!("duplicate lock '{trimmed}' in resource drop request for ticket #{seq}");
        }
        requested.push(trimmed.to_string());
    }
    if requested.is_empty() {
        bail!("at least one lock must be specified for resource drop");
    }
    let requested_set: HashSet<&str> = requested.iter().map(String::as_str).collect();

    struct Phase1Snapshot {
        pid: i64,
        pid_start_ticks: i64,
        owner: String,
        authorized_by: String,
        token: Option<String>,
        snap_allocs: BTreeMap<String, Vec<i64>>,
        dropped_locks: Vec<String>,
        dropped_slots: BTreeMap<String, Vec<i64>>,
        remaining_locks: Vec<String>,
        remote_container_hosts: Vec<String>,
        remote_fail_closed_hosts: Vec<String>,
        local_has_container_target: bool,
        local_fail_closed: bool,
        local_fail_closed_remains: bool,
        local_gpu_indices: Vec<u32>,
        local_non_gpu_fail_closed_locks: Vec<String>,
        job_identity: Option<ResolvedJobIdentity>,
        needs_teardown_check: bool,
    }

    let phase1_deadline = Instant::now() + RELEASE_BUSY_MAX_WAIT;
    let snap: Phase1Snapshot = crate::db::retry_sqlite_busy_bounded_with_sleep(
        RELEASE_BUSY_MAX_RETRIES,
        RELEASE_BUSY_MAX_WAIT,
        crate::db::SQLITE_BUSY_RETRY_BASE,
        crate::db::SQLITE_BUSY_RETRY_MAX,
        make_resource_retry_sleep(),
        || {
            let remaining = phase1_deadline.saturating_duration_since(Instant::now());
            let mut guard = crate::db::BusyTimeoutGuard::clamp(conn, remaining);
            let tx = guard
                .conn()
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            let row: Option<(
                String,
                i64,
                i64,
                Option<i64>,
                Option<String>,
                Option<i64>,
                String,
                String,
                Option<String>,
            )> = tx
                .query_row(
                    "SELECT state, pid, pid_start_ticks, fenced_job_id, fence_reason,
                            enclosing_gate_seq, owner, resources_json, granted_resources_json
                       FROM resource_tickets
                      WHERE seq = ?1",
                    params![seq],
                    |r| {
                        Ok((
                            r.get(0)?,
                            r.get(1)?,
                            r.get(2)?,
                            r.get(3)?,
                            r.get(4)?,
                            r.get(5)?,
                            r.get(6)?,
                            r.get(7)?,
                            r.get(8)?,
                        ))
                    },
                )
                .optional()?;
            let Some((
                state,
                pid,
                pid_start_ticks,
                fenced_job_id,
                fence_reason,
                enclosing_gate_seq,
                owner,
                resources_json,
                granted_resources_json,
            )) = row
            else {
                bail!("resource ticket #{seq} not found");
            };
            if state != "held" {
                bail!("cannot drop locks from ticket #{seq}: state is '{state}', expected 'held'");
            }
            if is_ticket_fenced(fenced_job_id, fence_reason.as_deref()) {
                let job_part = fenced_job_id
                    .map(|jid| format!(" to job #{jid}"))
                    .unwrap_or_default();
                let reason_part = fence_reason
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(|r| format!(" ({r})"))
                    .unwrap_or_default();
                bail!(
                    "refusing partial release on fenced ticket #{seq}{job_part}{reason_part}; verify cleanup and use 'peerswarm resource release {seq} --force' if operator recovery is authorized"
                );
            }
            let authorized_by =
                authorize_drop_caller(seq, pid, pid_start_ticks, opts.ready_file, opts.force)?;
            if opts.surrender
                && !matches!(authorized_by, "holder_pid" | "ancestor_pid" | "ready_file")
            {
                bail!(
                    "refusing --surrender on ticket #{seq}: explicit cooperative revocation requires holder PID, ancestor PID, or matching --ready-file authorization (authorized_by={authorized_by}; --force alone is not permitted)"
                );
            }

            let existing_res: Option<(String, i64, i64, String)> = tx
                .query_row(
                    "SELECT token, caller_pid, caller_pid_start_ticks, started_at
                       FROM resource_partial_releases
                      WHERE ticket_seq = ?1",
                    params![seq],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                )
                .optional()?;
            if let Some((_, caller_pid, caller_ticks, started_at)) = existing_res {
                if is_process_alive(caller_pid, caller_ticks) {
                    bail!(
                        "partial release already in progress for ticket #{seq} (caller PID {caller_pid}, started {started_at})"
                    );
                }
                if !opts.force {
                    bail!(
                        "stale partial release reservation exists for ticket #{seq} from dead caller PID {caller_pid} (started {started_at}); verify teardown and retry with --force"
                    );
                }
                tx.execute(
                    "DELETE FROM resource_partial_releases WHERE ticket_seq = ?1",
                    params![seq],
                )?;
            }

            let snap_allocs = load_ticket_allocations_map_in_tx(&tx, seq)?;
            if snap_allocs.is_empty() {
                if let Some(gate_seq) = enclosing_gate_seq {
                    bail!(
                        "cannot partially release nested pass-through ticket #{seq}: it owns no allocations (drop from owning ticket #{gate_seq})"
                    );
                }
                bail!("ticket #{seq} holds no resource allocations to drop");
            }

            let orig_tokens: Vec<String> =
                serde_json::from_str::<Vec<String>>(&resources_json).unwrap_or_default();
            let granted_tokens: Vec<String> = granted_resources_json
                .as_deref()
                .and_then(|s| serde_json::from_str::<Vec<String>>(s).ok())
                .unwrap_or_default();
            for r in &requested {
                let is_defined = ws.config.resources.definitions.is_empty()
                    || ws.config.resources.definitions.contains_key(r)
                    || ws.config.resources.order.iter().any(|o| o == r);
                if !is_defined && !snap_allocs.contains_key(r) {
                    bail!("unknown or invalid resource '{r}' in resource drop for ticket #{seq}");
                }
                if !snap_allocs.contains_key(r) {
                    if orig_tokens.iter().any(|o| o == r)
                        || granted_tokens.iter().any(|g| g == r)
                    {
                        bail!(
                            "resource '{r}' is not currently held on ticket #{seq} (already freed or never granted)"
                        );
                    }
                    bail!("resource '{r}' is not held on ticket #{seq}");
                }
            }

            // Atomic member + companion closure; refuse partial-slot and companion-only drops.
            let mut drop_set: BTreeSet<String> = BTreeSet::new();
            for r in &requested {
                if let Some((_, pool)) = ws.pool_for_member(r) {
                    let cap = ws.resource_capacity(r);
                    let expected_slots: Vec<i64> = (0..cap as i64).collect();
                    let held_slots = snap_allocs.get(r).expect("validated held");
                    if held_slots != &expected_slots {
                        bail!(
                            "refusing partial-slot drop of pool member '{r}' on ticket #{seq}: holds {held_slots:?}, expected all {cap} slot(s) (0..{cap})"
                        );
                    }
                    drop_set.insert(r.clone());
                    if let Some(comps) = pool.member_companions.get(r) {
                        for c in comps {
                            let c_cap = ws.resource_capacity(c);
                            let c_expected: Vec<i64> = (0..c_cap as i64).collect();
                            let Some(c_held) = snap_allocs.get(c) else {
                                bail!(
                                    "refusing drop of pool member '{r}' on ticket #{seq}: required companion '{c}' is missing from ticket allocations"
                                );
                            };
                            if c_held != &c_expected {
                                bail!(
                                    "refusing drop of pool member '{r}' on ticket #{seq}: companion '{c}' holds {c_held:?}, expected all {c_cap} slot(s) (0..{c_cap})"
                                );
                            }
                            drop_set.insert(c.clone());
                        }
                    }
                } else if let Some((_, _, owner_member)) = ws.pool_member_for_companion(r) {
                    if snap_allocs.contains_key(owner_member)
                        && !requested_set.contains(owner_member)
                    {
                        bail!(
                            "refusing companion-only drop of '{r}' on ticket #{seq} while pool member '{owner_member}' remains held; drop '{owner_member}' instead (drops member and companion atomically)"
                        );
                    }
                    drop_set.insert(r.clone());
                } else {
                    drop_set.insert(r.clone());
                }
            }

            let mut dropped_locks: Vec<String> = drop_set.iter().cloned().collect();
            ws.sort_concrete_resources(&mut dropped_locks);
            let mut remaining_locks: Vec<String> = snap_allocs
                .keys()
                .filter(|k| !drop_set.contains(*k))
                .cloned()
                .collect();
            ws.sort_concrete_resources(&mut remaining_locks);
            if remaining_locks.is_empty() {
                bail!(
                    "cannot drop all remaining locks [{}] from ticket #{seq}; use 'peerswarm resource release {seq}' for full release",
                    dropped_locks.join(", ")
                );
            }

            let borrowers = find_overlapping_nested_borrowers_in_tx(ws, &tx, seq, &drop_set)?;
            if !borrowers.is_empty() {
                let desc: Vec<String> = borrowers
                    .iter()
                    .map(|(bseq, hits)| format!("#{bseq} ({})", hits.join(", ")))
                    .collect();
                bail!(
                    "refusing partial release of [{}] from ticket #{seq}: held nested borrower(s) still borrow overlapping resource(s): {}",
                    dropped_locks.join(", "),
                    desc.join("; ")
                );
            }
            check_partial_drop_handoff_credit_in_tx(
                ws,
                &tx,
                seq,
                &snap_allocs,
                &dropped_locks,
                &remaining_locks,
            )?;

            let db_fail_closed = load_db_fail_closed_policy(&tx);
            let mut remote_container_hosts_set: BTreeSet<String> = BTreeSet::new();
            let mut remote_fail_closed_hosts_set: BTreeSet<String> = BTreeSet::new();
            let mut local_has_container_target = false;
            let mut local_fail_closed = false;
            let mut dropped_slots: BTreeMap<String, Vec<i64>> = BTreeMap::new();
            let mut local_non_gpu_fail_closed_locks: Vec<String> = Vec::new();
            for r in &dropped_locks {
                if let Some(slots) = snap_allocs.get(r) {
                    dropped_slots.insert(r.clone(), slots.clone());
                }
                let is_fc = resource_requires_fail_closed_teardown_with_policy(
                    ws,
                    &db_fail_closed,
                    r,
                );
                if let Some(host) = resource_owner_host(ws, r) {
                    remote_container_hosts_set.insert(host.clone());
                    if is_fc {
                        remote_fail_closed_hosts_set.insert(host);
                    }
                } else {
                    local_has_container_target = true;
                    if is_fc {
                        local_fail_closed = true;
                        let is_local_gpu = dropped_slots
                            .get(r)
                            .and_then(|s| local_gpu_index_for_resource(ws, r, s))
                            .is_some();
                        if !is_local_gpu {
                            local_non_gpu_fail_closed_locks.push(r.clone());
                        }
                    }
                }
            }
            let local_fail_closed_remains = remaining_locks.iter().any(|r| {
                resource_owner_host(ws, r).is_none()
                    && resource_requires_fail_closed_teardown_with_policy(ws, &db_fail_closed, r)
            });
            let local_gpu_indices = owned_local_gpu_indices(ws, &dropped_slots);
            let needs_teardown_check = opts.container.is_some()
                || local_fail_closed
                || !remote_fail_closed_hosts_set.is_empty();

            let token = if needs_teardown_check {
                let tok = uuid::Uuid::new_v4().to_string();
                let (caller_pid, caller_ticks) = current_pid_and_ticks();
                let dropping_json = serde_json::to_string(&dropped_locks)?;
                tx.execute(
                    "INSERT INTO resource_partial_releases
                        (ticket_seq, token, dropping_resources_json, caller_pid, caller_pid_start_ticks, started_at)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                    params![seq, tok, dropping_json, caller_pid, caller_ticks, now_iso()],
                )?;
                Some(tok)
            } else {
                // Pure CPU-only drop with no `--container`: commit atomically in one transaction.
                commit_partial_release_tx(
                    ws,
                    &tx,
                    seq,
                    &dropped_locks,
                    &remaining_locks,
                    None,
                    &owner,
                    authorized_by,
                    opts.force,
                    opts.surrender,
                    opts.container,
                    false,
                )?;
                None
            };

            let job_identity = if needs_teardown_check {
                resolve_ticket_bound_job_container_identity(&tx, seq)
            } else {
                None
            };
            tx.commit()?;
            Ok(Phase1Snapshot {
                pid,
                pid_start_ticks,
                owner,
                authorized_by: authorized_by.to_string(),
                token,
                snap_allocs,
                dropped_locks,
                dropped_slots,
                remaining_locks,
                remote_container_hosts: remote_container_hosts_set.into_iter().collect(),
                remote_fail_closed_hosts: remote_fail_closed_hosts_set.into_iter().collect(),
                local_has_container_target,
                local_fail_closed,
                local_fail_closed_remains,
                local_gpu_indices,
                local_non_gpu_fail_closed_locks,
                job_identity,
                needs_teardown_check,
            })
        },
    )?;

    let Some(token) = snap.token else {
        return Ok(DropResult {
            ticket_seq: seq,
            dropped_locks: snap.dropped_locks,
            remaining_locks: snap.remaining_locks,
            authorized_by: snap.authorized_by,
            teardown_checked: false,
            surrendered: opts.surrender,
        });
    };

    // SQLite writer lock is released before running remote/local teardown verification.
    let ws_id = crate::ephemeral::workspace_id(ws);
    let ctx = DropTeardownContext {
        ticket_seq: seq,
        owner_pid: snap.pid,
        dropped_resources: &snap.dropped_locks,
        dropped_slots: &snap.dropped_slots,
        remaining_resources: &snap.remaining_locks,
        container: opts.container,
        remote_container_hosts: &snap.remote_container_hosts,
        remote_fail_closed_hosts: &snap.remote_fail_closed_hosts,
        local_has_container_target: snap.local_has_container_target,
        local_fail_closed: snap.local_fail_closed,
        local_fail_closed_remains: snap.local_fail_closed_remains,
        local_gpu_indices: &snap.local_gpu_indices,
        local_non_gpu_fail_closed_locks: &snap.local_non_gpu_fail_closed_locks,
        cooperative_surrender: opts.surrender,
        ws_id: &ws_id,
        job_identity: snap.job_identity.as_ref(),
        verify_deadline: Instant::now() + opts.verify_budget,
    };
    if let Err(reason) = verify_teardown(ws, conn, &ctx) {
        if let Err(clear_err) = clear_partial_release_reservation(conn, seq, &token) {
            eprintln!(
                "peerswarm resource: warning: failed clearing partial release reservation on ticket #{seq}: {clear_err:#}"
            );
        }
        bail!(
            "partial release of [{}] from ticket #{seq} aborted (locks remain held): {reason}",
            snap.dropped_locks.join(", ")
        );
    }

    // Phase 2: re-enter IMMEDIATE tx, revalidate ownership/state/non-fenced/token/allocations,
    // then commit the drop or clear only our reservation fail-closed.
    let phase2_deadline = Instant::now() + RELEASE_BUSY_MAX_WAIT;
    let drop_set: BTreeSet<String> = snap.dropped_locks.iter().cloned().collect();
    let final_remaining: Vec<String> = crate::db::retry_sqlite_busy_bounded_with_sleep(
        RELEASE_BUSY_MAX_RETRIES,
        RELEASE_BUSY_MAX_WAIT,
        crate::db::SQLITE_BUSY_RETRY_BASE,
        crate::db::SQLITE_BUSY_RETRY_MAX,
        make_resource_retry_sleep(),
        || {
            let remaining = phase2_deadline.saturating_duration_since(Instant::now());
            let mut guard = crate::db::BusyTimeoutGuard::clamp(conn, remaining);
            let tx = guard
                .conn()
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            let row: Option<(String, i64, i64, Option<i64>, Option<String>)> = tx
                .query_row(
                    "SELECT state, pid, pid_start_ticks, fenced_job_id, fence_reason
                       FROM resource_tickets
                      WHERE seq = ?1",
                    params![seq],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
                )
                .optional()?;
            let cur_token: Option<String> = tx
                .query_row(
                    "SELECT token FROM resource_partial_releases WHERE ticket_seq = ?1",
                    params![seq],
                    |r| r.get(0),
                )
                .optional()?;

            let abort = |tx: rusqlite::Transaction<'_>, msg: String| -> Result<Vec<String>> {
                tx.execute(
                    "DELETE FROM resource_partial_releases WHERE ticket_seq = ?1 AND token = ?2",
                    params![seq, token],
                )?;
                tx.commit()?;
                bail!("{msg}");
            };

            let Some((state, pid, pid_start_ticks, fenced_job_id, fence_reason)) = row else {
                return abort(
                    tx,
                    format!("partial release aborted: ticket #{seq} disappeared during teardown verification"),
                );
            };
            if state != "held" {
                return abort(
                    tx,
                    format!("partial release aborted: ticket #{seq} is no longer held (state='{state}')"),
                );
            }
            if pid != snap.pid || pid_start_ticks != snap.pid_start_ticks {
                return abort(
                    tx,
                    format!("partial release aborted: ticket #{seq} ownership changed during teardown verification"),
                );
            }
            if is_ticket_fenced(fenced_job_id, fence_reason.as_deref()) {
                return abort(
                    tx,
                    format!("partial release aborted: ticket #{seq} became fenced during teardown verification (locks remain held)"),
                );
            }
            if cur_token.as_deref() != Some(token.as_str()) {
                return abort(
                    tx,
                    format!("partial release aborted: reservation for ticket #{seq} was cleared or replaced during teardown verification"),
                );
            }
            let now_allocs = load_ticket_allocations_map_in_tx(&tx, seq)?;
            if now_allocs != snap.snap_allocs {
                return abort(
                    tx,
                    format!("partial release aborted: allocations on ticket #{seq} changed during teardown verification"),
                );
            }
            let borrowers = find_overlapping_nested_borrowers_in_tx(ws, &tx, seq, &drop_set)?;
            if !borrowers.is_empty() {
                let desc: Vec<String> = borrowers
                    .iter()
                    .map(|(bseq, hits)| format!("#{bseq} ({})", hits.join(", ")))
                    .collect();
                return abort(
                    tx,
                    format!(
                        "partial release aborted: held nested borrower(s) appeared during teardown verification: {}",
                        desc.join("; ")
                    ),
                );
            }
            let mut remaining_locks: Vec<String> = now_allocs
                .keys()
                .filter(|k| !drop_set.contains(*k))
                .cloned()
                .collect();
            ws.sort_concrete_resources(&mut remaining_locks);
            if remaining_locks.is_empty() {
                return abort(
                    tx,
                    format!("partial release aborted: no locks would remain on ticket #{seq}"),
                );
            }
            if let Err(err) = check_partial_drop_handoff_credit_in_tx(
                ws,
                &tx,
                seq,
                &now_allocs,
                &snap.dropped_locks,
                &remaining_locks,
            ) {
                return abort(tx, format!("partial release aborted: {err}"));
            }
            let teardown_checked = snap.needs_teardown_check && !opts.surrender;
            commit_partial_release_tx(
                ws,
                &tx,
                seq,
                &snap.dropped_locks,
                &remaining_locks,
                Some(&token),
                &snap.owner,
                &snap.authorized_by,
                opts.force,
                opts.surrender,
                opts.container,
                teardown_checked,
            )?;
            tx.commit()?;
            Ok(remaining_locks)
        },
    )?;

    Ok(DropResult {
        ticket_seq: seq,
        dropped_locks: snap.dropped_locks,
        remaining_locks: final_remaining,
        authorized_by: snap.authorized_by,
        teardown_checked: snap.needs_teardown_check && !opts.surrender,
        surrendered: opts.surrender,
    })
}

/// Derive exported `PEERSWARM_LOCKS_HELD` / `${compat_env_prefix}_LOCKS_HELD` tokens and
/// fallback pool env vars (`PEERSWARM_SPARK_HOSTS`, `PEERSWARM_GPU_DEVICES`, `PEERSWARM_GPU_LOCKS`)
/// strictly from `grant` plus live `resource_allocations` of held ancestor tickets (excluding any
/// resources currently reserved in `resource_partial_releases`). NEVER reads inherited lock env
/// vars so dropped seed/build/GPU names cannot leak into child commands.
fn compute_live_exec_env(
    ws: &Workspace,
    conn: &mut Connection,
    current_seq: i64,
    grant: &GrantInfo,
) -> Result<(Vec<String>, BTreeMap<String, String>)> {
    let my_pid = std::process::id() as i64;
    let ancestors: HashSet<(i64, i64)> = ancestor_pids(my_pid).into_iter().collect();
    let legacy_spark_members: Vec<&str> = ws
        .allocatable_pool("sparks")
        .filter(|p| !p.legacy_bare_members.is_empty())
        .map(|p| p.legacy_bare_members.iter().map(String::as_str).collect())
        .unwrap_or_else(|| vec!["ostrich", "dodo", "emu", "kiwi"]);

    let tx = conn.transaction_with_behavior(TransactionBehavior::Deferred)?;
    let held_tickets = load_tickets_by_state_in_tx(&tx, "held")?;
    let allocs = load_allocations_in_tx(&tx)?;
    let pending_drops = load_partial_release_dropping_in_tx(&tx)?;
    tx.commit()?;

    let mut live_concrete: Vec<String> = Vec::new();
    let mut live_legacy_aliases: Vec<String> = Vec::new();

    for t in &held_tickets {
        if t.seq == current_seq || !ancestors.contains(&(t.pid, t.pid_start_ticks)) {
            continue;
        }
        let backing = resolve_backing_ticket_and_allocations(t, &held_tickets, &allocs);
        let backing_allocs = backing.map(|(_, m)| m);

        let mut pending_set: HashSet<String> = HashSet::new();
        let mut chain_cur = t;
        let mut chain_visited = HashSet::new();
        loop {
            if !chain_visited.insert(chain_cur.seq) {
                bail!(
                    "cycle detected in enclosing gate chain at ticket #{} while computing live lock env",
                    chain_cur.seq
                );
            }
            if let Some(entry) = pending_drops.get(&chain_cur.seq) {
                match entry {
                    Ok(set) => {
                        pending_set.extend(set.iter().cloned());
                    }
                    Err(parse_err) => {
                        bail!("cannot compute live lock env: {parse_err}");
                    }
                }
            }
            if backing.is_some_and(|(bt, _)| bt.seq == chain_cur.seq) {
                break;
            }
            let Some(next_seq) = chain_cur.enclosing_gate_seq else {
                break;
            };
            let Some(next_t) = held_tickets.iter().find(|h| h.seq == next_seq) else {
                break;
            };
            chain_cur = next_t;
        }

        let mut live_for_t: Vec<String> = if t.enclosing_gate_seq.is_some()
            && allocs.get(&t.seq).is_none_or(HashMap::is_empty)
        {
            let mut inherited = outer_ticket_concrete_resources(t, &allocs);
            match backing_allocs {
                Some(b) => inherited.retain(|r| b.contains_key(r.as_str())),
                None => inherited.clear(),
            }
            inherited
        } else {
            allocs
                .get(&t.seq)
                .map(|m| {
                    let mut keys: Vec<String> = m.keys().cloned().collect();
                    ws.sort_concrete_resources(&mut keys);
                    keys
                })
                .unwrap_or_default()
        };
        if !pending_set.is_empty() {
            live_for_t.retain(|r| !pending_set.contains(r.as_str()));
        }

        let has_literal_sparks = live_for_t.iter().any(|r| r == "sparks");
        let declared_legacy_sparks = t
            .granted_resources
            .as_ref()
            .is_some_and(|g| g.iter().any(|r| r == "sparks"))
            || t.resources.iter().any(|r| r == "sparks");
        let all_legacy_members_live = !legacy_spark_members.is_empty()
            && legacy_spark_members
                .iter()
                .all(|lm| live_for_t.iter().any(|r| r == lm));
        if has_literal_sparks {
            if !live_legacy_aliases.iter().any(|a| a == "sparks") {
                live_legacy_aliases.push("sparks".to_string());
            }
            for lm in &legacy_spark_members {
                if !pending_set.contains(*lm) && !live_concrete.iter().any(|x| x == lm) {
                    live_concrete.push((*lm).to_string());
                }
            }
        } else if declared_legacy_sparks
            && all_legacy_members_live
            && !pending_set.contains("sparks")
            && !live_legacy_aliases.iter().any(|a| a == "sparks")
        {
            live_legacy_aliases.push("sparks".to_string());
        }

        for r in live_for_t {
            if r != "sparks" && !live_concrete.contains(&r) {
                live_concrete.push(r);
            }
        }
    }

    for alias in &grant.legacy_bare_aliases {
        if !live_legacy_aliases.contains(alias) {
            live_legacy_aliases.push(alias.clone());
        }
    }
    for lock in &grant.granted_locks {
        if !live_concrete.contains(lock) {
            live_concrete.push(lock.clone());
        }
    }

    let tokens = locks_held_export_tokens(ws, &live_concrete, &live_legacy_aliases);
    let (_, pool_env) = build_grant_pool_metadata(ws, &live_concrete, &live_legacy_aliases);
    Ok((tokens, pool_env))
}

fn check_worker_pool_allow(
    ws: &Workspace,
    held_locks: &[String],
    pool_allow: &BTreeMap<String, Vec<String>>,
) -> std::result::Result<(), String> {
    for (pool_name, allow) in pool_allow {
        let Some(pool) = ws.allocatable_pool(pool_name) else {
            return Err(format!("pool '{pool_name}' in --pool-allow is not allocatable"));
        };
        for m in allow {
            if !pool.members.iter().any(|pm| pm == m) {
                return Err(format!(
                    "unknown member '{m}' for pool '{pool_name}' in --pool-allow"
                ));
            }
        }
        for lock in held_locks {
            if let Some((pn, _, member)) = ws.pool_owning_resource(lock) {
                if pn == pool_name && !allow.iter().any(|a| a == member) {
                    return Err(format!(
                        "parent lease holds member '{member}' outside --pool-allow {pool_name}={}",
                        allow.join(",")
                    ));
                }
            }
        }
    }
    Ok(())
}

fn check_worker_pool_prefer(
    ws: &Workspace,
    prefer: &[String],
    pool_allow: &BTreeMap<String, Vec<String>>,
) -> Result<()> {
    for m in prefer {
        for (pool_name, allow) in pool_allow {
            if ws
                .allocatable_pool(pool_name)
                .is_some_and(|p| p.members.iter().any(|pm| pm == m))
                && !allow.iter().any(|a| a == m)
            {
                bail!(
                    "preferred member '{}' is outside --pool-allow {}={}",
                    m,
                    pool_name,
                    allow.join(",")
                );
            }
        }
    }
    Ok(())
}

fn load_active_tickets(conn: &Connection) -> Result<Vec<ResourceTicket>> {
    let mut stmt = conn.prepare(
        "SELECT seq, resources_json, exclusive, is_gate, state, pid, pid_start_ticks,
                owner, command, max_run_secs, stop_grace_secs, release_by_epoch,
                backfilled_ahead_of, enclosing_gate_seq, fenced_job_id, fence_reason,
                job_id, task, branch, sha,
                created_at, granted_at, released_at, no_backfill, granted_resources_json,
                pool_prefer_json, pool_allow_json
         FROM resource_tickets WHERE state IN ('queued', 'held') ORDER BY seq ASC",
    )?;
    let mut out = Vec::new();
    for r in stmt.query_map([], map_ticket)? {
        out.push(r?);
    }
    Ok(out)
}

fn load_active_tickets_in_tx(tx: &rusqlite::Transaction<'_>) -> Result<Vec<ResourceTicket>> {
    load_active_tickets(tx)
}

fn load_tickets_by_state_in_tx(
    tx: &rusqlite::Transaction<'_>,
    state: &str,
) -> Result<Vec<ResourceTicket>> {
    let mut stmt = tx.prepare(
        "SELECT seq, resources_json, exclusive, is_gate, state, pid, pid_start_ticks,
                owner, command, max_run_secs, stop_grace_secs, release_by_epoch,
                backfilled_ahead_of, enclosing_gate_seq, fenced_job_id, fence_reason,
                job_id, task, branch, sha,
                created_at, granted_at, released_at, no_backfill, granted_resources_json,
                pool_prefer_json, pool_allow_json
         FROM resource_tickets WHERE state = ?1 ORDER BY seq ASC",
    )?;
    let mut out = Vec::new();
    for r in stmt.query_map(params![state], map_ticket)? {
        out.push(r?);
    }
    Ok(out)
}

fn load_ticket_pool_allow_in_tx(
    tx: &rusqlite::Transaction<'_>,
    seq: i64,
) -> Result<BTreeMap<String, Vec<String>>> {
    let raw: Option<String> = tx
        .query_row(
            "SELECT pool_allow_json FROM resource_tickets WHERE seq = ?1",
            params![seq],
            |r| r.get(0),
        )
        .optional()?
        .flatten();
    match raw {
        None => Ok(BTreeMap::new()),
        Some(s) => serde_json::from_str::<BTreeMap<String, Vec<String>>>(&s)
            .with_context(|| format!("corrupt pool_allow_json on ticket #{seq}")),
    }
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

fn should_warn_corrupt_ticket_field(seq: i64, field: &'static str, err: &str) -> bool {
    static WARNED: std::sync::OnceLock<std::sync::Mutex<HashSet<(i64, &'static str, String)>>> =
        std::sync::OnceLock::new();
    let set = WARNED.get_or_init(|| std::sync::Mutex::new(HashSet::new()));
    let mut guard = set.lock().unwrap_or_else(|e| e.into_inner());
    guard.insert((seq, field, err.to_string()))
}

fn map_ticket(r: &rusqlite::Row<'_>) -> rusqlite::Result<ResourceTicket> {
    let seq: i64 = r.get(0)?;
    let res_json: String = r.get(1)?;
    let resources: Vec<String> = serde_json::from_str(&res_json).unwrap_or_default();
    let granted_json: Option<String> = r.get(24)?;
    let granted_resources: Option<Vec<String>> = granted_json
        .as_deref()
        .and_then(|s| serde_json::from_str::<Vec<String>>(s).ok());
    let pool_prefer_json: Option<String> = r.get(25)?;
    let pool_prefer: Vec<String> = match pool_prefer_json.as_deref() {
        None => Vec::new(),
        Some(s) => match serde_json::from_str::<Vec<String>>(s) {
            Ok(v) => v,
            Err(e) => {
                let err_msg = e.to_string();
                if should_warn_corrupt_ticket_field(seq, "pool_prefer_json", &err_msg) {
                    eprintln!(
                        "peerswarm resource: warning: ignoring corrupt pool_prefer_json on ticket #{seq} ({err_msg}); falling back to default pool order"
                    );
                }
                Vec::new()
            }
        },
    };
    let pool_allow_json: Option<String> = r.get(26)?;
    let (pool_allow, pool_allow_corrupt_reason) = match pool_allow_json.as_deref() {
        None => (BTreeMap::new(), None),
        Some(s) => match serde_json::from_str::<BTreeMap<String, Vec<String>>>(s) {
            Ok(m) => (m, None),
            Err(e) => {
                let err_msg = e.to_string();
                let reason = format!("corrupt pool_allow_json on ticket #{seq}: {err_msg}");
                if should_warn_corrupt_ticket_field(seq, "pool_allow_json", &err_msg) {
                    eprintln!("peerswarm resource: warning: {reason}; treating ticket as infeasible");
                }
                (BTreeMap::new(), Some(reason))
            }
        },
    };
    Ok(ResourceTicket {
        seq,
        resources,
        granted_resources,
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
        fence_reason: r.get(15)?,
        pool_prefer,
        pool_allow,
        pool_allow_corrupt_reason,
        job_id: r.get(16)?,
        task: r.get(17)?,
        branch: r.get(18)?,
        sha: r.get(19)?,
        created_at: r.get(20)?,
        granted_at: r.get(21)?,
        released_at: r.get(22)?,
        no_backfill: r.get::<_, i64>(23)? != 0,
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
        ).unwrap().0.is_none());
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
                true,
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
        {
            let tx = locker.transaction().unwrap();
            let queued = load_tickets_by_state_in_tx(&tx, "queued").unwrap();
            assert!(queued.iter().any(|t| t.seq == waiter_seq && t.no_backfill));
        }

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
        assert_eq!(reap_dead_tickets(&ws, &mut ro_conn).unwrap(), 0);

        // Kill holder while BEGIN IMMEDIATE is still held -> reap_dead_tickets retries SQLITE_BUSY
        // and reaps the dead ticket as soon as the writer commits.
        child.kill_and_wait();
        let db_path_reap = ws.db_path.clone();
        let ws_reap = ws.clone();
        let (tx_reap, rx_reap) = std::sync::mpsc::channel();
        let reap_handle = thread::spawn(move || {
            let mut rconn = open_short_busy_conn(&db_path_reap, 25);
            let _ = tx_reap.send(reap_dead_tickets(&ws_reap, &mut rconn));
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
            .expect("idle can_ticket_grant_now must not take a write lock")
            .0);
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
            .0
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
        assert!(grant.0.is_none(), "grant must never commit once deadline has expired");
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
            no_backfill: false,
            resources: resources.iter().map(|s| (*s).to_string()).collect(),
            granted_resources: None,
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
            fence_reason: None,
            pool_prefer: Vec::new(),
            pool_allow: BTreeMap::new(),
            pool_allow_corrupt_reason: None,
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

        // (e) Incident 3 (#626, refined in #876 & Review #3136): build (cap=5) + export-mem (cap=1):
        //     Part 1: #1 holds export-mem ONLY (not build, rel_in=7h); #2, #3 queued on
        //     build+export-mem -> they serialize on export-mem (cap=1) and reserve 1 free build
        //     slot (not 2!), leaving 4 surplus slots (slots 0..3). Once 4/5 build slots are held
        //     (1 free == 1 reserved), unbounded build MUST block, while bounded build CAN backfill.
        let h1_em_only = make_ticket(
            1,
            &["export-mem"],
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

        let mut held = vec![
            h1_em_only,
            make_ticket(10, &["build"], false, "held", "b0", None, 80, None),
        ];
        let mut allocs = HashMap::new();
        alloc_slots(&mut allocs, 1, "export-mem", vec![0]);
        alloc_slots(&mut allocs, 10, "build", vec![0]);

        // Unbounded T (#4) granted on surplus slot 1 (leaves 3 free >= 1 reserved)!
        let (slots4, bf4, rel4) = evaluate_grant_eligibility_at(
            &ws, 4, &["build".into()], false, false, None, false, 80,
            &HashSet::new(), &held, &[q2.clone(), q3.clone(), q4], &allocs, now,
        )
        .expect("surplus build slot must grant immediately even without --max-run");
        assert_eq!(slots4.get("build"), Some(&vec![1]));
        assert_eq!(bf4, None, "surplus grant does not borrow from earlier waiters");
        assert_eq!(rel4, None);

        // Commit #4 as held, then unbounded #5 fits on surplus slot 2 (leaves 2 free >= 1 reserved)!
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

        // Commit #5 as held -> 3/5 held (2 free > 1 reserved for #2/#3 serialized on export-mem).
        // Unbounded #6 ALSO grants on surplus slot 3 (leaves 1 free == 1 reserved)!
        held.push(make_ticket(5, &["build"], false, "held", "agy", None, 80, None));
        alloc_slots(&mut allocs, 5, "build", vec![2]);
        let q6 = make_ticket(6, &["build"], false, "queued", "agy", None, 80, None);
        let (slots6, bf6, _) = evaluate_grant_eligibility_at(
            &ws, 6, &["build".into()], false, false, None, false, 80,
            &HashSet::new(), &held, &[q2.clone(), q3.clone(), q6], &allocs, now,
        )
        .expect("third surplus build slot must grant when #2/#3 share export-mem (cap=1)");
        assert_eq!(slots6.get("build"), Some(&vec![3]));
        assert_eq!(bf6, None);

        // Commit #6 as held -> now 4/5 held (1 free == 1 reserved for #2).
        // Unbounded #7 MUST BE BLOCKED so #2's reserved build slot stays protected!
        held.push(make_ticket(6, &["build"], false, "held", "agy", None, 80, None));
        alloc_slots(&mut allocs, 6, "build", vec![3]);
        let q7 = make_ticket(7, &["build"], false, "queued", "agy", None, 80, None);
        assert!(
            evaluate_grant_eligibility_at(
                &ws, 7, &["build".into()], false, false, None, false, 80,
                &HashSet::new(), &held, &[q2.clone(), q3.clone(), q7.clone()], &allocs, now,
            )
            .is_none(),
            "unbounded build request MUST block once only the 1 reserved slot remains"
        );

        // Yet a bounded #8 (--max-run 1800) CAN still backfill into slot 4 because export-mem
        // won't free for 7h!
        let q8 = make_ticket(8, &["build"], false, "queued", "codex", Some(1800), 80, None);
        let (slots8, bf8, _) = evaluate_grant_eligibility_at(
            &ws, 8, &["build".into()], false, false, Some(1800), false, 80,
            &HashSet::new(), &held, &[q2.clone(), q3.clone(), q8], &allocs, now,
        )
        .expect("bounded build request must backfill into reserved slot while export-mem is held 7h");
        assert_eq!(slots8.get("build"), Some(&vec![4]));
        assert_eq!(bf8, Some(2));

        // Part 2 (Review #3136): When #1 holds BOTH build AND export-mem, #1's own build slot
        // hands straight to #2 upon release -> 0 extra build slots need to sit idle, so #7 CAN
        // take the 5th slot (5/5 utilization), and releasing #1 immediately frees slot 0 +
        // export-mem while locking out any younger build waiter!
        let h1_both = make_ticket(
            1,
            &["build", "export-mem"],
            false,
            "held",
            "claude",
            Some(25200),
            80,
            Some(now + 25200.0),
        );
        let mut held_both = vec![
            h1_both,
            make_ticket(4, &["build"], false, "held", "agy", None, 80, None),
            make_ticket(5, &["build"], false, "held", "agy", None, 80, None),
            make_ticket(6, &["build"], false, "held", "agy", None, 80, None),
        ];
        let mut allocs_both = HashMap::new();
        alloc_slots(&mut allocs_both, 1, "build", vec![0]);
        alloc_slots(&mut allocs_both, 1, "export-mem", vec![0]);
        alloc_slots(&mut allocs_both, 4, "build", vec![1]);
        alloc_slots(&mut allocs_both, 5, "build", vec![2]);
        alloc_slots(&mut allocs_both, 6, "build", vec![3]);
        let (slots7_both, bf7_both, _) = evaluate_grant_eligibility_at(
            &ws, 7, &["build".into()], false, false, None, false, 80,
            &HashSet::new(), &held_both, &[q2.clone(), q3.clone(), q7], &allocs_both, now,
        )
        .expect("when holder owns BOTH build+export-mem, 5th build slot is usable (0 extra reserved)");
        assert_eq!(slots7_both.get("build"), Some(&vec![4]));
        assert_eq!(bf7_both, None);
        // Commit #7 (5/5 held), then release #1 -> slot 0 + export-mem free atomically; younger
        // #9 (build) MUST block (1 reserved now that held_both=0) and #2 starts immediately!
        held_both.push(make_ticket(7, &["build"], false, "held", "agy", None, 80, None));
        alloc_slots(&mut allocs_both, 7, "build", vec![4]);
        held_both.retain(|t| t.seq != 1);
        allocs_both.remove(&1);
        let q9 = make_ticket(9, &["build"], false, "queued", "late-build", None, 80, None);
        assert!(
            evaluate_grant_eligibility_at(
                &ws, 9, &["build".into()], false, false, None, false, 80,
                &HashSet::new(), &held_both, &[q2.clone(), q3.clone(), q9.clone()], &allocs_both, now,
            )
            .is_none(),
            "once build+export-mem holder releases, younger build MUST NOT steal its handed-off slot"
        );
        let (slots2_handoff, _, _) = evaluate_grant_eligibility_at(
            &ws, 2, &["build".into(), "export-mem".into()], false, false, None, false, 80,
            &HashSet::new(), &held_both, &[q2, q3, q9], &allocs_both, now,
        )
        .expect("#2 must immediately inherit slot 0 + export-mem when #1 releases");
        assert_eq!(slots2_handoff.get("build"), Some(&vec![0]));
        assert_eq!(slots2_handoff.get("export-mem"), Some(&vec![0]));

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

        // kakapo (0/3): HOL-blocked by #3 waiting on sparks (1 reserved, #4 exclusive queued -> 0 bypass)
        let kakapo_hol = by_name["kakapo"].hol_blocked.as_ref().expect("kakapo must report HOL-blocked");
        assert_eq!(kakapo_hol.head_seq, 3);
        assert_eq!(kakapo_hol.waiting_on, vec!["sparks".to_string()]);
        assert_eq!(kakapo_hol.blocked_behind, 1);
        assert!(kakapo_hol.earliest_start_epoch.is_some());
        assert_eq!(kakapo_hol.reserved_slots, 1);
        assert_eq!(kakapo_hol.bypass_free_slots, 0);

        // gpu0 (0/1): HOL-blocked by #5 waiting on sparks, 0 queued behind
        let gpu0_hol = by_name["gpu0"].hol_blocked.as_ref().expect("gpu0 must report HOL-blocked");
        assert_eq!(gpu0_hol.head_seq, 5);
        assert_eq!(gpu0_hol.waiting_on, vec!["sparks".to_string()]);
        assert_eq!(gpu0_hol.blocked_behind, 0);
        assert!(gpu0_hol.earliest_start_epoch.is_some());
        assert_eq!(gpu0_hol.reserved_slots, 1);
        assert_eq!(gpu0_hol.bypass_free_slots, 0);

        // build (1/5): #2 holds BOTH build+export-mem, so #2's build slot hands straight to #6 ->
        // 0 extra slots reserved and all 4 free slots open for bypass (Review #3136)!
        let build_hol = by_name["build"].hol_blocked.as_ref().expect("build must report reservation/HOL info");
        assert_eq!(build_hol.head_seq, 6);
        assert_eq!(build_hol.waiting_on, vec!["export-mem".to_string()]);
        assert_eq!(build_hol.earliest_start_epoch, None);
        assert_eq!(build_hol.reserved_slots, 0);
        assert_eq!(build_hol.bypass_free_slots, 4);

        // Full or single-resource queues must NOT report HOL-blocked!
        assert!(by_name["sparks"].hol_blocked.is_none());
        assert!(by_name["export-mem"].hol_blocked.is_none());
        assert!(by_name["gpu1"].hol_blocked.is_none());
    }

    fn make_swarm876_workspace() -> (tempfile::TempDir, Workspace) {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        std::fs::create_dir_all(repo.join("peerswarm.state/work")).unwrap();
        std::fs::write(
            repo.join("peerswarm.toml"),
            r#"
[project]
name = "swarm876-unit"
master = "agy"

[telemetry]
host_aliases = { local = "raptor" }

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"

[resources]
order = ["sparks", "gpu0", "gpu1", "rhea", "moa", "kakapo", "cassowary", "maxq", "maxq-build", "build", "export-mem", "cpu-gate"]

[resources.definitions.sparks]
capacity = 1

[resources.definitions.gpu0]
capacity = 1

[resources.definitions.gpu1]
capacity = 1

[resources.definitions.rhea]
capacity = 1
ssh_host = "rhea"

[resources.definitions.moa]
capacity = 1
ssh_host = "moa"

[resources.definitions.kakapo]
capacity = 3
ssh_host = "kakapo"

[resources.definitions.cassowary]
capacity = 3
ssh_host = "cassowary"

[resources.definitions.maxq]
capacity = 1
ssh_host = "maxq"

[resources.definitions.maxq-build]
capacity = 2
ssh_host = "maxq"

[resources.definitions.build]
capacity = 5

[resources.definitions.export-mem]
capacity = 1

[resources.definitions.cpu-gate]
capacity = 3
"#,
        )
        .unwrap();
        let ws = Workspace::load_from_root(repo).unwrap();
        (tmp, ws)
    }

    #[test]
    fn swarm876_effective_reserved_slots_co_resource_bounds_and_monotonicity() {
        let (_tmp, ws) = make_swarm876_workspace();
        let no_held: Vec<&HashMap<String, Vec<i64>>> = Vec::new();

        // 1..5 non-exclusive build+export-mem waiters serialize on export-mem (cap=1) -> always 1!
        let em: Vec<ResourceTicket> = (1..=5)
            .map(|seq| make_ticket(seq, &["build", "export-mem"], false, "queued", "w", None, 80, None))
            .collect();
        for k in 1..=5 {
            let slice: Vec<&ResourceTicket> = em.iter().take(k).collect();
            assert_eq!(
                effective_reserved_slots_on_res(&ws, "build", 5, &slice, &no_held),
                1,
                "{k} build+export-mem waiters must reserve exactly 1 build slot when export-mem holder has no build"
            );
        }

        // Review #3136 [BLOCKER]: when a running ticket holds BOTH build and export-mem, it will
        // hand its build slot straight to the next build+export-mem waiter -> 0 extra slots!
        let mut h_both = HashMap::new();
        h_both.insert("build".to_string(), vec![0]);
        h_both.insert("export-mem".to_string(), vec![0]);
        for k in 1..=5 {
            let slice: Vec<&ResourceTicket> = em.iter().take(k).collect();
            assert_eq!(
                effective_reserved_slots_on_res(&ws, "build", 5, &slice, &[&h_both]),
                0,
                "{k} build+export-mem waiters need 0 extra free build slots while a running ticket holds both"
            );
        }

        // Disjoint cap=1 bottlenecks (export-mem + gpu0) can unblock simultaneously -> reserve 2
        // without co-holders, or 1 if export-mem+build is already held.
        let t_em1 = make_ticket(1, &["build", "export-mem"], false, "queued", "a", None, 80, None);
        let t_em2 = make_ticket(2, &["build", "export-mem"], false, "queued", "b", None, 80, None);
        let t_g0_1 = make_ticket(3, &["build", "gpu0"], false, "queued", "c", None, 80, None);
        let t_g0_2 = make_ticket(4, &["build", "gpu0"], false, "queued", "d", None, 80, None);
        assert_eq!(
            effective_reserved_slots_on_res(&ws, "build", 5, &[&t_em1, &t_em2, &t_g0_1, &t_g0_2], &no_held),
            2
        );
        assert_eq!(
            effective_reserved_slots_on_res(&ws, "build", 5, &[&t_em1, &t_em2, &t_g0_1, &t_g0_2], &[&h_both]),
            1
        );

        // Multi-group co-holder conservation: a SINGLE running ticket holding build+export-mem+gpu0
        // releases only 1 build slot when it finishes, while unblocking BOTH export-mem AND gpu0 ->
        // must NOT double-credit that 1 build slot across both groups (must reserve 1, not 0)!
        let mut h_triple = HashMap::new();
        h_triple.insert("build".to_string(), vec![0]);
        h_triple.insert("export-mem".to_string(), vec![0]);
        h_triple.insert("gpu0".to_string(), vec![0]);
        assert_eq!(
            effective_reserved_slots_on_res(&ws, "build", 5, &[&t_em1, &t_g0_1], &[&h_triple]),
            1,
            "single holder of build+export-mem+gpu0 hands off only 1 build slot to 2 unblocked groups"
        );
        // Whereas if only gpu0 waiters exist, h_triple hands off its 1 build slot directly -> 0!
        assert_eq!(
            effective_reserved_slots_on_res(&ws, "build", 5, &[&t_g0_1, &t_g0_2], &[&h_triple]),
            0
        );

        // Multi-lock with mixed caps picks narrowest co-resource (export-mem cap=1 < cpu-gate cap=3).
        let t_mixed = make_ticket(5, &["build", "export-mem", "cpu-gate"], false, "queued", "m", None, 80, None);
        assert_eq!(
            effective_reserved_slots_on_res(&ws, "build", 5, &[&t_mixed, &t_em1, &t_em2], &no_held),
            1
        );

        // Wider counting co-resource (cpu-gate cap=3): 4 waiters reserve 3 without co-holders,
        // or 2 when 1 running ticket holds build+cpu-gate.
        let cg: Vec<ResourceTicket> = (10..14)
            .map(|seq| make_ticket(seq, &["build", "cpu-gate"], false, "queued", "cg", None, 80, None))
            .collect();
        let cg_refs: Vec<&ResourceTicket> = cg.iter().collect();
        assert_eq!(effective_reserved_slots_on_res(&ws, "build", 5, &cg_refs[..2], &no_held), 2);
        assert_eq!(effective_reserved_slots_on_res(&ws, "build", 5, &cg_refs[..3], &no_held), 3);
        assert_eq!(effective_reserved_slots_on_res(&ws, "build", 5, &cg_refs, &no_held), 3);
        let mut h_bcg = HashMap::new();
        h_bcg.insert("build".to_string(), vec![0]);
        h_bcg.insert("cpu-gate".to_string(), vec![0]);
        assert_eq!(effective_reserved_slots_on_res(&ws, "build", 5, &cg_refs, &[&h_bcg]), 2);

        // Pure single-resource build waiters add +1 each, clamped at cap=5.
        let pure: Vec<ResourceTicket> = (20..27)
            .map(|seq| make_ticket(seq, &["build"], false, "queued", "b", None, 80, None))
            .collect();
        let pure_refs: Vec<&ResourceTicket> = pure.iter().collect();
        assert_eq!(effective_reserved_slots_on_res(&ws, "build", 5, &[&t_em1, &t_em2, pure_refs[0]], &no_held), 2);
        assert_eq!(effective_reserved_slots_on_res(&ws, "build", 5, &pure_refs, &no_held), 5);

        // Any --exclusive waiter reserves the entire pool (cap=5), even with co-holders.
        let t_excl = make_ticket(30, &["build", "export-mem"], true, "queued", "x", None, 80, None);
        assert_eq!(effective_reserved_slots_on_res(&ws, "build", 5, &[&t_excl, &t_em1], &[&h_both]), 5);

        // Subset monotonicity check in `waiters` AND time monotonicity (`free - reserved`
        // non-decreasing when any holder finishes) across overlapping multi-lock combinations!
        let t_ab = make_ticket(40, &["build", "export-mem", "gpu0"], false, "queued", "u", None, 80, None);
        let t_ac = make_ticket(41, &["build", "export-mem", "gpu1"], false, "queued", "v", None, 80, None);
        let t_b = make_ticket(42, &["build", "gpu0"], false, "queued", "w", None, 80, None);
        let t_c = make_ticket(43, &["build", "gpu1"], false, "queued", "x", None, 80, None);
        let universe = [&t_ab, &t_ac, &t_b, &t_c, &t_em1, pure_refs[0]];
        let held_configs: Vec<Vec<&HashMap<String, Vec<i64>>>> = vec![
            vec![],
            vec![&h_both],
            vec![&h_triple],
            vec![&h_bcg],
            vec![&h_triple, &h_bcg],
        ];
        for h_cfg in &held_configs {
            for mask_sub in 0usize..(1 << universe.len()) {
                let sub: Vec<&ResourceTicket> = universe
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| (mask_sub & (1 << i)) != 0)
                    .map(|(_, t)| *t)
                    .collect();
                let r_sub = effective_reserved_slots_on_res(&ws, "build", 5, &sub, h_cfg);
                for add_idx in 0..universe.len() {
                    if (mask_sub & (1 << add_idx)) != 0 {
                        continue;
                    }
                    let mut sup = sub.clone();
                    sup.push(universe[add_idx]);
                    let r_sup = effective_reserved_slots_on_res(&ws, "build", 5, &sup, h_cfg);
                    assert!(
                        r_sup >= r_sub,
                        "subset monotonicity violated: sub={r_sub} > sup={r_sup} (mask={mask_sub:#b}, add={add_idx})"
                    );
                }
                // Dropping any holder `h` from `h_cfg` frees `s_res(h)` slots; reserved must rise
                // by at most `s_res(h)` so `free - reserved` is monotonically non-decreasing!
                for drop_idx in 0..h_cfg.len() {
                    let s_res = h_cfg[drop_idx].get("build").map(Vec::len).unwrap_or(0);
                    let mut h_after = h_cfg.clone();
                    h_after.remove(drop_idx);
                    let r_after = effective_reserved_slots_on_res(&ws, "build", 5, &sub, &h_after);
                    assert!(
                        r_after <= r_sub + s_res,
                        "time monotonicity violated: r_sub={r_sub}, r_after={r_after}, s_res={s_res}"
                    );
                }
            }
        }
    }

    #[test]
    fn swarm876_build_bypasses_multiple_export_mem_waiters_preserves_fifo_and_zero_starvation() {
        let (_tmp, ws) = make_swarm876_workspace();
        let now = 1_800_000_000.0;

        // Part A: export-mem held WITHOUT build (#1 holds export-mem only, #2 and #20 hold build ->
        // 2/5 build held, 3 free), THREE build+export-mem waiters (#3, #4, #5) ahead of pure build
        // tickets (#6, #7, #8, #9). #3..#5 reserve exactly 1 free build slot -> #6 and #7 bypass to
        // 4/5 (strict FIFO: #8 cannot pass #7 when free=2), #8/#9 stop at free=1 (slot 4 reserved!).
        let h1 = make_ticket(1, &["export-mem"], false, "held", "em-only", None, 80, None);
        let h2 = make_ticket(2, &["build"], false, "held", "wip-rust-a", None, 80, None);
        let h20 = make_ticket(20, &["build"], false, "held", "wip-rust-b", None, 80, None);
        let q3 = make_ticket(3, &["build", "export-mem"], false, "queued", "em-1", None, 80, None);
        let q4 = make_ticket(4, &["build", "export-mem"], false, "queued", "em-2", None, 80, None);
        let q5 = make_ticket(5, &["build", "export-mem"], false, "queued", "em-3", None, 80, None);
        let q6 = make_ticket(6, &["build"], false, "queued", "cpu-gate-cargo", Some(7200), 80, None);
        let q7 = make_ticket(7, &["build"], false, "queued", "claude-1", Some(1700), 80, None);
        let q8 = make_ticket(8, &["build"], false, "queued", "claude-2", None, 80, None);
        let q9 = make_ticket(9, &["build"], false, "queued", "wip-rust-2", None, 80, None);

        let mut held = vec![h1.clone(), h2.clone(), h20.clone()];
        let mut allocs = HashMap::new();
        alloc_slots(&mut allocs, 1, "export-mem", vec![0]);
        alloc_slots(&mut allocs, 2, "build", vec![0]);
        alloc_slots(&mut allocs, 20, "build", vec![1]);

        // #6 (pure build) bypasses #3, #4, #5 (free=3, reserved=1 -> 3 >= 1+1) -> takes slot 2!
        let (slots6, bf6, _) = evaluate_grant_eligibility_at(
            &ws, 6, &["build".into()], false, false, Some(7200), false, 80,
            &HashSet::new(), &held, &[q3.clone(), q4.clone(), q5.clone(), q6.clone(), q7.clone(), q8.clone(), q9.clone()],
            &allocs, now,
        )
        .expect("#6 pure build must bypass 3 export-mem waiters when 3 build slots are free");
        assert_eq!(slots6.get("build"), Some(&vec![2]));
        assert_eq!(bf6, None);

        // Commit #6 -> now 3/5 held (free=2, reserved=1).
        held.push(make_ticket(6, &["build"], false, "held", "cpu-gate-cargo", Some(7200), 80, None));
        alloc_slots(&mut allocs, 6, "build", vec![2]);

        // Strict FIFO among pure build tickets: with free=2 (1 unreserved slot left), #8 MUST NOT
        // jump ahead of #7!
        assert!(
            evaluate_grant_eligibility_at(
                &ws, 8, &["build".into()], false, false, None, false, 80,
                &HashSet::new(), &held, &[q3.clone(), q4.clone(), q5.clone(), q7.clone(), q8.clone(), q9.clone()],
                &allocs, now,
            )
            .is_none(),
            "pure build #8 MUST NOT jump ahead of older pure build #7 when only 1 unreserved slot is free"
        );

        // #7 (older pure build) grants on slot 3 -> leaves free=1 == 1 reserved!
        let (slots7, bf7, _) = evaluate_grant_eligibility_at(
            &ws, 7, &["build".into()], false, false, Some(1700), false, 80,
            &HashSet::new(), &held, &[q3.clone(), q4.clone(), q5.clone(), q7.clone(), q8.clone(), q9.clone()],
            &allocs, now,
        )
        .expect("pure build #7 must take the 4th slot while leaving the 5th slot reserved");
        assert_eq!(slots7.get("build"), Some(&vec![3]));
        assert_eq!(bf7, None);

        // Commit #7 -> now 4/5 held (free=1).
        held.push(make_ticket(7, &["build"], false, "held", "claude-1", Some(1700), 80, None));
        alloc_slots(&mut allocs, 7, "build", vec![3]);

        // With free=1 (last slot strictly reserved for #3): neither unbounded #8 nor bounded #9
        // (with unbounded export-mem holder #1) may bypass!
        assert!(
            evaluate_grant_eligibility_at(
                &ws, 8, &["build".into()], false, false, None, false, 80,
                &HashSet::new(), &held, &[q3.clone(), q4.clone(), q5.clone(), q8.clone(), q9.clone()],
                &allocs, now,
            )
            .is_none(),
            "pure build #8 MUST block when only the 1 reserved build slot remains"
        );
        assert!(
            evaluate_grant_eligibility_at(
                &ws, 9, &["build".into()], false, false, Some(60), false, 80,
                &HashSet::new(), &held, &[q3.clone(), q4.clone(), q5.clone(), q8.clone(), q9.clone()],
                &allocs, now,
            )
            .is_none(),
            "pure build #9 MUST block when export-mem holder is unbounded and only 1 slot remains"
        );

        // Release export-mem-only holder #1 -> export-mem frees, free(build)=1:
        // #8 MUST NOT steal the final reserved slot from #3; #4 MUST wait for #3 on export-mem;
        // #3 IMMEDIATELY acquires BOTH export-mem and its reserved build slot 4!
        held.retain(|t| t.seq != 1);
        allocs.remove(&1);
        assert!(
            evaluate_grant_eligibility_at(
                &ws, 8, &["build".into()], false, false, None, false, 80,
                &HashSet::new(), &held, &[q3.clone(), q4.clone(), q5.clone(), q8.clone(), q9.clone()],
                &allocs, now,
            )
            .is_none(),
            "#8 MUST NOT steal #3's reserved slot when export-mem frees"
        );
        assert!(
            evaluate_grant_eligibility_at(
                &ws, 4, &["build".into(), "export-mem".into()], false, false, None, false, 80,
                &HashSet::new(), &held, &[q3.clone(), q4.clone(), q5.clone(), q8.clone(), q9.clone()],
                &allocs, now,
            )
            .is_none(),
            "#4 MUST wait for #3 in strict FIFO order on export-mem"
        );
        let (slots3, bf3, _) = evaluate_grant_eligibility_at(
            &ws, 3, &["build".into(), "export-mem".into()], false, false, None, false, 80,
            &HashSet::new(), &held, &[q3.clone(), q4.clone(), q5.clone(), q8.clone(), q9.clone()],
            &allocs, now,
        )
        .expect("#3 MUST immediately acquire export-mem + its reserved build slot");
        assert_eq!(slots3.get("export-mem"), Some(&vec![0]));
        assert_eq!(slots3.get("build"), Some(&vec![4]));
        assert_eq!(bf3, None);

        // Part B: Commit #3 (now 5/5 build held, 1/1 export-mem held by #3 holding BOTH), then
        // release #3 -> free(build)=1, free(export-mem)=1, held_both drops 1->0 so #4 immediately
        // reserves slot 4: #8/#9 STILL blocked, #5 blocked behind #4, #4 IMMEDIATELY grants!
        held.push(make_ticket(3, &["build", "export-mem"], false, "held", "em-1", None, 80, None));
        alloc_slots(&mut allocs, 3, "build", vec![4]);
        alloc_slots(&mut allocs, 3, "export-mem", vec![0]);
        held.retain(|t| t.seq != 3);
        allocs.remove(&3);

        assert!(
            evaluate_grant_eligibility_at(
                &ws, 8, &["build".into()], false, false, None, false, 80,
                &HashSet::new(), &held, &[q4.clone(), q5.clone(), q8.clone(), q9.clone()],
                &allocs, now,
            )
            .is_none(),
            "#8 MUST NOT steal #4's handed-off slot when #3 releases"
        );
        assert!(
            evaluate_grant_eligibility_at(
                &ws, 5, &["build".into(), "export-mem".into()], false, false, None, false, 80,
                &HashSet::new(), &held, &[q4.clone(), q5.clone(), q8.clone(), q9.clone()],
                &allocs, now,
            )
            .is_none(),
            "#5 MUST wait for #4 in strict FIFO order on export-mem"
        );
        let (slots4, _, _) = evaluate_grant_eligibility_at(
            &ws, 4, &["build".into(), "export-mem".into()], false, false, None, false, 80,
            &HashSet::new(), &held, &[q4.clone(), q5.clone(), q8.clone(), q9.clone()],
            &allocs, now,
        )
        .expect("#4 MUST immediately acquire export-mem + build when #3 finishes");
        assert_eq!(slots4.get("export-mem"), Some(&vec![0]));
        assert_eq!(slots4.get("build"), Some(&vec![4]));

        // Part C: Intervening export-mem-ONLY ticket (#4b) queued between #4 (build+export-mem)
        // and #5 (build+export-mem). When #4 finishes and #4b takes export-mem ONLY, #4's released
        // build slot 4 stays free and held_both=0 -> #8 CANNOT steal slot 4 while #4b runs, and #5
        // starts IMMEDIATELY when #4b finishes!
        let q4b = make_ticket(4, &["export-mem"], false, "held", "em-only-mid", None, 80, None);
        let mut held_c = held.clone();
        held_c.push(q4b);
        let mut allocs_c = allocs.clone();
        alloc_slots(&mut allocs_c, 4, "export-mem", vec![0]);
        assert!(
            evaluate_grant_eligibility_at(
                &ws, 8, &["build".into()], false, false, None, false, 80,
                &HashSet::new(), &held_c, &[q5.clone(), q8.clone()], &allocs_c, now,
            )
            .is_none(),
            "#8 MUST NOT steal #5's reserved build slot while intervening export-mem-only ticket runs"
        );
        held_c.retain(|t| t.seq != 4);
        allocs_c.remove(&4);
        let (slots5, _, _) = evaluate_grant_eligibility_at(
            &ws, 5, &["build".into(), "export-mem".into()], false, false, None, false, 80,
            &HashSet::new(), &held_c, &[q5, q8], &allocs_c, now,
        )
        .expect("#5 must immediately start on slot 4 + export-mem when intervening export-mem-only finishes");
        assert_eq!(slots5.get("build"), Some(&vec![4]));
        assert_eq!(slots5.get("export-mem"), Some(&vec![0]));
    }

    #[test]
    fn swarm876_exclusive_gpu_sparks_gates_cpu_gate_and_backfill_soundness_preserved() {
        let (_tmp, ws) = make_swarm876_workspace();
        let now = 1_800_000_000.0;

        // 1. Exclusive (cap=1) locks and multi-lock GPU+Spark bundles (gpu0 + gpu1 + sparks)
        //    never allow unbounded bypass!
        let h_sparks = make_ticket(1, &["sparks"], false, "held", "claude", None, 80, None);
        let mut allocs = HashMap::new();
        alloc_slots(&mut allocs, 1, "sparks", vec![0]);
        let q_bundle1 = make_ticket(2, &["sparks", "gpu0", "gpu1"], false, "queued", "agy-1", None, 80, None);
        let q_bundle2 = make_ticket(3, &["sparks", "gpu0", "gpu1"], false, "queued", "agy-2", None, 80, None);
        let q_gpu0 = make_ticket(4, &["gpu0"], false, "queued", "codex", None, 80, None);
        let q_gpu01 = make_ticket(5, &["gpu0", "gpu1"], false, "queued", "codex", None, 80, None);
        assert!(
            evaluate_grant_eligibility_at(
                &ws, 4, &["gpu0".into()], false, false, None, false, 80,
                &HashSet::new(), &[h_sparks.clone()], &[q_bundle1.clone(), q_bundle2.clone(), q_gpu0],
                &allocs, now,
            )
            .is_none(),
            "gpu0 (cap=1) MUST NOT allow unbounded bypass behind sparks+gpu0+gpu1"
        );
        assert!(
            evaluate_grant_eligibility_at(
                &ws, 5, &["gpu0".into(), "gpu1".into()], false, false, None, false, 80,
                &HashSet::new(), &[h_sparks.clone()], &[q_bundle1.clone(), q_bundle2.clone(), q_gpu01],
                &allocs, now,
            )
            .is_none(),
            "gpu0+gpu1 bundle MUST NOT allow unbounded bypass behind sparks+gpu0+gpu1"
        );

        // 2. --exclusive candidates on counting pools (kakapo/cassowary/build) NEVER bypass without
        //    bounded backfill, and --exclusive older waiters reserve the entire pool.
        let q_sk1 = make_ticket(2, &["sparks", "kakapo"], false, "queued", "dist-1", None, 80, None);
        let q_sk2 = make_ticket(3, &["sparks", "kakapo"], false, "queued", "dist-2", None, 80, None);
        let q_k_excl = make_ticket(4, &["kakapo"], true, "queued", "umbrella", None, 80, None);
        assert!(
            evaluate_grant_eligibility_at(
                &ws, 4, &["kakapo".into()], true, false, None, false, 80,
                &HashSet::new(), &[h_sparks.clone()], &[q_sk1.clone(), q_sk2.clone(), q_k_excl],
                &allocs, now,
            )
            .is_none(),
            "kakapo --exclusive MUST NOT bypass sparks+kakapo waiters without bounded backfill"
        );
        // Non-exclusive cassowary behind --exclusive sparks+cassowary waiter MUST block.
        let q_sc_excl = make_ticket(2, &["sparks", "cassowary"], true, "queued", "umbrella", None, 80, None);
        let q_c_shared = make_ticket(3, &["cassowary"], false, "queued", "build", None, 80, None);
        assert!(
            evaluate_grant_eligibility_at(
                &ws, 3, &["cassowary".into()], false, false, None, false, 80,
                &HashSet::new(), &[h_sparks.clone()], &[q_sc_excl, q_c_shared],
                &allocs, now,
            )
            .is_none(),
            "older --exclusive waiter on cassowary reserves all 3 slots"
        );

        // 3. --gate and --no-backfill MUST NOT backfill into the last reserved build slot (free=1)
        //    when export-mem is held WITHOUT build (so slot 4 is reserved for #5)!
        let h_em_bounded_only = make_ticket(1, &["export-mem"], false, "held", "em", Some(3600), 80, Some(now + 3600.0));
        let b0 = make_ticket(10, &["build"], false, "held", "b0", None, 80, None);
        let b1 = make_ticket(2, &["build"], false, "held", "b1", None, 80, None);
        let b2 = make_ticket(3, &["build"], false, "held", "b2", None, 80, None);
        let b3 = make_ticket(4, &["build"], false, "held", "b3", None, 80, None);
        let mut allocs_f1 = HashMap::new();
        alloc_slots(&mut allocs_f1, 1, "export-mem", vec![0]);
        alloc_slots(&mut allocs_f1, 10, "build", vec![0]);
        alloc_slots(&mut allocs_f1, 2, "build", vec![1]);
        alloc_slots(&mut allocs_f1, 3, "build", vec![2]);
        alloc_slots(&mut allocs_f1, 4, "build", vec![3]);
        let qw1 = make_ticket(5, &["build", "export-mem"], false, "queued", "em-w1", None, 80, None);
        let qw2 = make_ticket(6, &["build", "export-mem"], false, "queued", "em-w2", None, 80, None);
        let q_gate = make_ticket(7, &["build"], false, "queued", "gate", Some(60), 80, None);
        assert!(
            evaluate_grant_eligibility_at(
                &ws, 7, &["build".into()], false, true, Some(60), false, 80,
                &HashSet::new(), &[h_em_bounded_only.clone(), b0.clone(), b1.clone(), b2.clone(), b3.clone()],
                &[qw1.clone(), qw2.clone(), q_gate.clone()], &allocs_f1, now,
            )
            .is_none(),
            "--gate MUST NOT backfill into the last reserved build slot"
        );
        assert!(
            evaluate_grant_eligibility_at(
                &ws, 7, &["build".into()], false, false, Some(60), true, 80,
                &HashSet::new(), &[h_em_bounded_only, b0, b1, b2, b3],
                &[qw1, qw2, q_gate], &allocs_f1, now,
            )
            .is_none(),
            "--no-backfill MUST NOT backfill into the last reserved build slot"
        );

        let h_em_bounded = make_ticket(1, &["build", "export-mem"], false, "held", "em", Some(3600), 80, Some(now + 3600.0));

        // 4. cpu-gate (cap=3) keeps strict FIFO among pure cpu-gate tickets.
        let h_cg1 = make_ticket(1, &["cpu-gate"], false, "held", "g1", None, 80, None);
        let h_cg2 = make_ticket(2, &["cpu-gate"], false, "held", "g2", None, 80, None);
        let mut allocs_cg = HashMap::new();
        alloc_slots(&mut allocs_cg, 1, "cpu-gate", vec![0]);
        alloc_slots(&mut allocs_cg, 2, "cpu-gate", vec![1]);
        let q_cg1 = make_ticket(3, &["cpu-gate"], false, "queued", "g3", None, 80, None);
        let q_cg2 = make_ticket(4, &["cpu-gate"], false, "queued", "g4", None, 80, None);
        assert!(
            evaluate_grant_eligibility_at(
                &ws, 4, &["cpu-gate".into()], false, false, None, false, 80,
                &HashSet::new(), &[h_cg1.clone(), h_cg2.clone()], &[q_cg1.clone(), q_cg2],
                &allocs_cg, now,
            )
            .is_none(),
            "pure cpu-gate #4 MUST wait behind older pure cpu-gate #3 when 1 slot is free"
        );
        assert!(
            evaluate_grant_eligibility_at(
                &ws, 3, &["cpu-gate".into()], false, false, None, false, 80,
                &HashSet::new(), &[h_cg1, h_cg2], &[q_cg1], &allocs_cg, now,
            )
            .is_some(),
            "older pure cpu-gate #3 must grant on the free slot"
        );

        // 5. compute_blocking_deadlines soundness with 4 build+export-mem waiters:
        //    #1 holds build+export-mem (3600s); build has 4 free slots, gpu0 is free.
        //    #2..#5 queued on build+export-mem (reserve only 1 build slot!).
        //    #6 queued on build+gpu0 (immediately runnable right now since free(build)=4 >= 1+1!).
        //    #7 (gpu0, max_run=1800) MUST NOT falsely think #6 is blocked by #2..#5 and steal gpu0!
        let mut allocs_bf = HashMap::new();
        alloc_slots(&mut allocs_bf, 1, "build", vec![0]);
        alloc_slots(&mut allocs_bf, 1, "export-mem", vec![0]);
        let q_em2 = make_ticket(2, &["build", "export-mem"], false, "queued", "em2", Some(600), 80, None);
        let q_em3 = make_ticket(3, &["build", "export-mem"], false, "queued", "em3", Some(600), 80, None);
        let q_em4 = make_ticket(4, &["build", "export-mem"], false, "queued", "em4", Some(600), 80, None);
        let q_em5 = make_ticket(5, &["build", "export-mem"], false, "queued", "em5", Some(600), 80, None);
        let q_bg6 = make_ticket(6, &["build", "gpu0"], false, "queued", "bg6", None, 80, None);
        let q_g7 = make_ticket(7, &["gpu0"], false, "queued", "g7", Some(1800), 80, None);
        let w = compute_blocking_deadlines(
            &ws,
            &[h_em_bounded.clone()],
            &[q_em2.clone(), q_em3.clone(), q_em4.clone(), q_em5.clone(), q_bg6.clone(), q_g7.clone()],
            &allocs_bf,
            7,
            now,
        );
        assert_eq!(
            w.get(&6),
            Some(&None),
            "W(#6) MUST be None because #6 (build+gpu0) is runnable now behind 4 export-mem waiters"
        );
        assert!(
            evaluate_grant_eligibility_at(
                &ws, 7, &["gpu0".into()], false, false, Some(1800), false, 80,
                &HashSet::new(), &[h_em_bounded],
                &[q_em2, q_em3, q_em4, q_em5, q_bg6, q_g7], &allocs_bf, now,
            )
            .is_none(),
            "bounded gpu0 #7 MUST NOT steal gpu0 from runnable #6 (build+gpu0)"
        );
    }

    #[test]
    fn swarm876_hol_status_distinguishes_reserved_bypass_open_from_hol_blocked() {
        let (_tmp, ws) = make_swarm876_workspace();
        let now = 1_800_000_000.0;

        // Case A (co-holder running): #1 holds build+export-mem, #2 holds build (2/5, free=3),
        // 3 build+export-mem waiters -> 0 extra slots reserved (since #1 hands off slot 0), 3 open!
        let h1_both = make_ticket(1, &["build", "export-mem"], false, "held", "em", None, 80, None);
        let h2 = make_ticket(2, &["build"], false, "held", "b1", None, 80, None);
        let q3 = make_ticket(3, &["build", "export-mem"], false, "queued", "em1", None, 80, None);
        let q4 = make_ticket(4, &["build", "export-mem"], false, "queued", "em2", None, 80, None);
        let q5 = make_ticket(5, &["build", "export-mem"], false, "queued", "em3", None, 80, None);

        let mut allocs_both = HashMap::new();
        alloc_slots(&mut allocs_both, 1, "build", vec![0]);
        alloc_slots(&mut allocs_both, 1, "export-mem", vec![0]);
        alloc_slots(&mut allocs_both, 2, "build", vec![1]);
        let hol_both = compute_hol_blockers(
            &ws,
            &[h1_both, h2.clone()],
            &[q3.clone(), q4.clone(), q5.clone()],
            &allocs_both,
            now,
        );
        let b_both = hol_both.get("build").expect("build status with co-holder");
        assert_eq!(b_both.head_seq, 3);
        assert_eq!(b_both.reserved_slots, 0);
        assert_eq!(b_both.bypass_free_slots, 3);
        assert_eq!(b_both.blocked_behind, 2);

        // Case B (export-mem held WITHOUT build): 2/5 build held (free=3), 3 build+export-mem
        // waiters -> 1 reserved, 2 open for bypass!
        let h1_em = make_ticket(1, &["export-mem"], false, "held", "em-only", None, 80, None);
        let h2b = make_ticket(20, &["build"], false, "held", "b0", None, 80, None);
        let mut held = vec![h1_em, h2, h2b];
        let mut allocs = HashMap::new();
        alloc_slots(&mut allocs, 1, "export-mem", vec![0]);
        alloc_slots(&mut allocs, 2, "build", vec![0]);
        alloc_slots(&mut allocs, 20, "build", vec![1]);

        let hol1 = compute_hol_blockers(&ws, &held, &[q3.clone(), q4.clone(), q5.clone()], &allocs, now);
        let b1 = hol1.get("build").expect("build status entry");
        assert_eq!(b1.head_seq, 3);
        assert_eq!(b1.waiting_on, vec!["export-mem".to_string()]);
        assert_eq!(b1.reserved_slots, 1);
        assert_eq!(b1.bypass_free_slots, 2);
        assert_eq!(b1.blocked_behind, 2);

        // Fill slots 2 and 3 (4/5 held, free=1) and queue pure build #8 -> now 1 reserved, 0 bypass!
        held.push(make_ticket(6, &["build"], false, "held", "b2", None, 80, None));
        held.push(make_ticket(7, &["build"], false, "held", "b3", None, 80, None));
        alloc_slots(&mut allocs, 6, "build", vec![2]);
        alloc_slots(&mut allocs, 7, "build", vec![3]);
        let q8 = make_ticket(8, &["build"], false, "queued", "b4", None, 80, None);

        let hol2 = compute_hol_blockers(&ws, &held, &[q3, q4, q5, q8], &allocs, now);
        let b2 = hol2.get("build").expect("build status entry at 4/5");
        assert_eq!(b2.head_seq, 3);
        assert_eq!(b2.reserved_slots, 1);
        assert_eq!(b2.bypass_free_slots, 0);
        assert_eq!(b2.blocked_behind, 3);
    }

    #[test]
    fn swarm876_review3136_blocker_co_held_handoff_does_not_delay_older_gpu0_build() {
        let (_tmp, ws) = make_swarm876_workspace();
        let now = 1_800_000_000.0;

        // Exact Review #3136 [BLOCKER] sequence:
        // 1. Two build slots in use (#100, #101). #1 holds export-mem + cpu-gate, #2 holds gpu0.
        // 2. Queue in order: #10 and #11 (build+export-mem), #12 (gpu0+build), #13 (build).
        let h1 = make_ticket(1, &["export-mem", "cpu-gate"], false, "held", "h1", None, 80, None);
        let h2 = make_ticket(2, &["gpu0"], false, "held", "h2", None, 80, None);
        let hb1 = make_ticket(100, &["build"], false, "held", "hb1", None, 80, None);
        let hb2 = make_ticket(101, &["build"], false, "held", "hb2", None, 80, None);
        let q10 = make_ticket(10, &["build", "export-mem"], false, "queued", "q10", None, 80, None);
        let q11 = make_ticket(11, &["build", "export-mem"], false, "queued", "q11", None, 80, None);
        let q12 = make_ticket(12, &["gpu0", "build"], false, "queued", "q12", None, 80, None);
        let q13 = make_ticket(13, &["build"], false, "queued", "q13", None, 80, None);

        let mut held = vec![h1, h2, hb1, hb2];
        let mut allocs = HashMap::new();
        alloc_slots(&mut allocs, 1, "export-mem", vec![0]);
        alloc_slots(&mut allocs, 1, "cpu-gate", vec![0]);
        alloc_slots(&mut allocs, 2, "gpu0", vec![0]);
        alloc_slots(&mut allocs, 100, "build", vec![0]);
        alloc_slots(&mut allocs, 101, "build", vec![1]);

        // 3. #13 is granted: 3 free, reserved 2 (export-mem group 1, gpu0 group 1) -> takes slot 2!
        let (s13, bf13, _) = evaluate_grant_eligibility_at(
            &ws, 13, &["build".into()], false, false, None, false, 80,
            &HashSet::new(), &held, &[q10.clone(), q11.clone(), q12.clone(), q13],
            &allocs, now,
        )
        .expect("step 3: #13 grants on 3rd build slot (3 free >= 1 + 2 reserved)");
        assert_eq!(s13.get("build"), Some(&vec![2]));
        assert_eq!(bf13, None);
        held.push(make_ticket(13, &["build"], false, "held", "q13", None, 80, None));
        alloc_slots(&mut allocs, 13, "build", vec![2]);

        // 4. #1 ends -> #10 starts (takes build slot 3 + export-mem), leaving 1 free build slot!
        held.retain(|t| t.seq != 1);
        allocs.remove(&1);
        let (s10, _, _) = evaluate_grant_eligibility_at(
            &ws, 10, &["build".into(), "export-mem".into()], false, false, None, false, 80,
            &HashSet::new(), &held, &[q10, q11.clone(), q12.clone()], &allocs, now,
        )
        .expect("step 4: #10 starts immediately when #1 ends");
        held.push(make_ticket(10, &["build", "export-mem"], false, "held", "q10", None, 80, None));
        alloc_slots(&mut allocs, 10, "build", s10["build"].clone());
        alloc_slots(&mut allocs, 10, "export-mem", vec![0]);

        // 5. #2 ends -> gpu0 is free and 1 build slot is free. Because #10 holds BOTH build and
        //    export-mem, #11 reserves 0 extra build slots, so #12 (gpu0+build) MUST start at once!
        held.retain(|t| t.seq != 2);
        allocs.remove(&2);
        let (s12, bf12, _) = evaluate_grant_eligibility_at(
            &ws, 12, &["gpu0".into(), "build".into()], false, false, None, false, 80,
            &HashSet::new(), &held, &[q11.clone(), q12.clone()], &allocs, now,
        )
        .expect("step 5: #12 (gpu0+build) MUST start immediately while #10 holds build+export-mem");
        assert_eq!(s12.get("gpu0"), Some(&vec![0]));
        assert_eq!(s12.get("build").map(Vec::len), Some(1));
        assert_eq!(bf12, None);

        // Also check compute_blocking_deadlines consistency when #10 is bounded 3600s and a
        // younger bounded gpu0 ticket (#14) arrives before #12 polls: W(#12) MUST be None so #14
        // CANNOT steal gpu0 from runnable #12!
        let mut held_bounded = held.clone();
        for t in &mut held_bounded {
            if t.seq == 10 {
                t.max_run_secs = Some(3600);
                t.release_by_epoch = Some(now + 3600.0);
            } else {
                t.max_run_secs = Some(1800);
                t.release_by_epoch = Some(now + 1800.0);
            }
        }
        let q14_gpu = make_ticket(14, &["gpu0"], false, "queued", "q14", Some(600), 80, None);
        let w = compute_blocking_deadlines(
            &ws, &held_bounded, &[q11.clone(), q12.clone(), q14_gpu.clone()], &allocs, 14, now,
        );
        assert_eq!(
            w.get(&12),
            Some(&None),
            "W(#12) must be None because #12 is runnable right now while #10 holds build+export-mem"
        );
        assert!(
            evaluate_grant_eligibility_at(
                &ws, 14, &["gpu0".into()], false, false, Some(600), false, 80,
                &HashSet::new(), &held_bounded, &[q11.clone(), q12, q14_gpu], &allocs, now,
            )
            .is_none(),
            "#14 must NOT steal gpu0 from runnable #12"
        );

        // 6. Commit #12 (5/5 build held), then release #10 -> #11 immediately inherits #10's build
        //    slot + export-mem while a late pure build #15 is blocked!
        held.push(make_ticket(12, &["gpu0", "build"], false, "held", "q12", None, 80, None));
        alloc_slots(&mut allocs, 12, "gpu0", vec![0]);
        alloc_slots(&mut allocs, 12, "build", s12["build"].clone());
        held.retain(|t| t.seq != 10);
        allocs.remove(&10);
        let q15 = make_ticket(15, &["build"], false, "queued", "q15", None, 80, None);
        assert!(
            evaluate_grant_eligibility_at(
                &ws, 15, &["build".into()], false, false, None, false, 80,
                &HashSet::new(), &held, &[q11.clone(), q15.clone()], &allocs, now,
            )
            .is_none(),
            "#15 must NOT steal #11's handed-off build slot"
        );
        let (s11, _, _) = evaluate_grant_eligibility_at(
            &ws, 11, &["build".into(), "export-mem".into()], false, false, None, false, 80,
            &HashSet::new(), &held, &[q11, q15], &allocs, now,
        )
        .expect("#11 must start immediately when #10 releases");
        assert_eq!(s11.get("export-mem"), Some(&vec![0]));
        assert_eq!(s11.get("build").map(Vec::len), Some(1));
    }

    #[test]
    fn swarm876_review3136_important_surplus_grant_never_steals_older_backfill_chance() {
        let (_tmp, ws) = make_swarm876_workspace();
        let now = 1_800_000_000.0;

        // Exact Review #3136 [IMPORTANT] #1 sequence:
        // gpu0 held without limit, cpu-gate full (3/3) for 3600s, 2/5 build slots used (free=3).
        // Queue:
        //   #10: export-mem + cpu-gate (W = now + 3600)
        //   #11: build + gpu0 (W = None, unbounded gpu0)
        //   #12: build + export-mem (no --max-run)
        //   #13: build + export-mem (--max-run 600 -> backfillable NOW!)
        //   #14: build (no --max-run)
        let h_g0 = make_ticket(1, &["gpu0"], false, "held", "h-g0", None, 80, None);
        let h_cg0 = make_ticket(2, &["cpu-gate"], false, "held", "cg0", Some(3600), 80, Some(now + 3600.0));
        let h_cg1 = make_ticket(3, &["cpu-gate"], false, "held", "cg1", Some(3600), 80, Some(now + 3600.0));
        let h_cg2 = make_ticket(4, &["cpu-gate"], false, "held", "cg2", Some(3600), 80, Some(now + 3600.0));
        let h_b0 = make_ticket(5, &["build"], false, "held", "b0", None, 80, None);
        let h_b1 = make_ticket(6, &["build"], false, "held", "b1", None, 80, None);
        let held = vec![h_g0, h_cg0, h_cg1, h_cg2, h_b0, h_b1];

        let mut allocs = HashMap::new();
        alloc_slots(&mut allocs, 1, "gpu0", vec![0]);
        alloc_slots(&mut allocs, 2, "cpu-gate", vec![0]);
        alloc_slots(&mut allocs, 3, "cpu-gate", vec![1]);
        alloc_slots(&mut allocs, 4, "cpu-gate", vec![2]);
        alloc_slots(&mut allocs, 5, "build", vec![0]);
        alloc_slots(&mut allocs, 6, "build", vec![1]);

        let q10 = make_ticket(10, &["export-mem", "cpu-gate"], false, "queued", "q10", None, 80, None);
        let q11 = make_ticket(11, &["build", "gpu0"], false, "queued", "q11", None, 80, None);
        let q12 = make_ticket(12, &["build", "export-mem"], false, "queued", "q12", None, 80, None);
        let q13 = make_ticket(13, &["build", "export-mem"], false, "queued", "q13", Some(600), 80, None);
        let q14 = make_ticket(14, &["build"], false, "queued", "q14", None, 80, None);
        let queued = vec![q10, q11, q12, q13, q14];

        // Confirm #13 CAN backfill right now!
        let (s13, bf13, _) = evaluate_grant_eligibility_at(
            &ws, 13, &["build".into(), "export-mem".into()], false, false, Some(600), false, 80,
            &HashSet::new(), &held, &queued, &allocs, now,
        )
        .expect("#13 (build+export-mem --max-run 600) must be backfillable right now");
        assert_eq!(s13.get("export-mem"), Some(&vec![0]));
        assert_eq!(bf13, Some(10));

        // #14 (younger pure build) MUST BE REFUSED so it does not drop free(build) from 3 to 2 and
        // take away #13's backfill chance!
        assert!(
            evaluate_grant_eligibility_at(
                &ws, 14, &["build".into()], false, false, None, false, 80,
                &HashSet::new(), &held, &queued, &allocs, now,
            )
            .is_none(),
            "#14 MUST NOT steal older #13's currently-grantable backfill chance"
        );

        // Once #13 has started (or if only 1 build slot was used so free=4 leaves 3 after #14),
        // #14 grants cleanly!
        let mut held_4free = held.clone();
        held_4free.retain(|t| t.seq != 6);
        let mut allocs_4free = allocs.clone();
        allocs_4free.remove(&6);
        assert!(
            evaluate_grant_eligibility_at(
                &ws, 14, &["build".into()], false, false, None, false, 80,
                &HashSet::new(), &held_4free, &queued, &allocs_4free, now,
            )
            .is_some(),
            "when free(build)=4, #14 leaves free=3 so #13 stays backfillable and #14 may grant"
        );
    }

    #[test]
    fn swarm876_randomized_simulation_zero_delayed_older_tickets() {
        // Deterministic SplitMix64 PRNG — compares exact start times of every older ticket with vs
        // without a constant stream of young pure-`build` jobs (polled BEFORE older tickets to be
        // maximally adversarial!), across 1,000 unbounded + 1,000 bounded-max-run random queues!
        struct Rng(u64);
        impl Rng {
            fn next_u64(&mut self) -> u64 {
                self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
                let mut z = self.0;
                z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
                z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
                z ^ (z >> 31)
            }
            fn range(&mut self, n: usize) -> usize {
                (self.next_u64() as usize) % n
            }
        }

        #[derive(Clone)]
        struct SimJob {
            seq: i64,
            resources: Vec<String>,
            exclusive: bool,
            is_gate: bool,
            duration: f64,
            max_run: Option<u64>,
            stop_grace: u64,
        }

        fn simulate(
            ws: &Workspace,
            initial_held: &[(SimJob, f64)], // (job, finish_time)
            older_jobs: &[SimJob],
            inject_young_builds: bool,
            young_bounded: bool,
            seed: u64,
        ) -> (HashMap<i64, f64>, Vec<String>) {
            let mut rng = Rng(seed);
            let t0 = 1_800_000_000.0;
            let mut now = t0;
            let mut held: Vec<ResourceTicket> = Vec::new();
            let mut held_end: HashMap<i64, f64> = HashMap::new();
            let mut allocs: HashMap<i64, HashMap<String, Vec<i64>>> = HashMap::new();
            let mut queued: Vec<ResourceTicket> = Vec::new();
            let mut meta: HashMap<i64, SimJob> = HashMap::new();
            let mut start_times: HashMap<i64, f64> = HashMap::new();
            let mut log: Vec<String> = Vec::new();

            // Place initial held jobs onto concrete slots (skipping any colliding initial pick).
            for (job, dur) in initial_held {
                let mut slots_for_job: HashMap<String, Vec<i64>> = HashMap::new();
                let mut ok = true;
                for res in &job.resources {
                    let cap = ws.resource_capacity(res);
                    let used: HashSet<i64> = allocs
                        .values()
                        .filter_map(|m| m.get(res))
                        .flatten()
                        .copied()
                        .collect();
                    if job.exclusive {
                        if !used.is_empty() {
                            ok = false;
                            break;
                        }
                        slots_for_job.insert(res.clone(), (0..cap as i64).collect());
                    } else if let Some(s) = (0..cap as i64).find(|s| !used.contains(s)) {
                        slots_for_job.insert(res.clone(), vec![s]);
                    } else {
                        ok = false;
                        break;
                    }
                }
                if !ok {
                    continue;
                }
                let rel_by = job
                    .max_run
                    .map(|m| now + m as f64 + job.stop_grace as f64 + 5.0);
                let end_t = rel_by.unwrap_or(now + dur);
                let res_refs: Vec<&str> = job.resources.iter().map(String::as_str).collect();
                held.push(make_ticket(
                    job.seq,
                    &res_refs,
                    job.exclusive,
                    "held",
                    "init",
                    job.max_run.map(|m| m as i64),
                    job.stop_grace as i64,
                    rel_by,
                ));
                held_end.insert(job.seq, end_t);
                allocs.insert(job.seq, slots_for_job);
                log.push(format!(
                    "init held #{} {:?} max_run={:?} end=+{:.0}",
                    job.seq,
                    job.resources,
                    job.max_run,
                    end_t - t0
                ));
            }

            for job in older_jobs {
                let res_refs: Vec<&str> = job.resources.iter().map(String::as_str).collect();
                let mut qt = make_ticket(
                    job.seq,
                    &res_refs,
                    job.exclusive,
                    "queued",
                    "older",
                    job.max_run.map(|m| m as i64),
                    job.stop_grace as i64,
                    None,
                );
                qt.is_gate = job.is_gate;
                queued.push(qt);
                meta.insert(job.seq, job.clone());
                log.push(format!(
                    "init queued #{} {:?} excl={} gate={} max_run={:?} dur={:.0}",
                    job.seq, job.resources, job.exclusive, job.is_gate, job.max_run, job.duration
                ));
            }

            let older_seqs: HashSet<i64> = older_jobs.iter().map(|j| j.seq).collect();
            let mut next_young_seq: i64 = 10_000;

            let mut steps = 0usize;
            while older_seqs.iter().any(|s| !start_times.contains_key(s)) {
                steps += 1;
                assert!(steps < 500, "simulation failed to drain older tickets");

                if inject_young_builds {
                    let queued_young = queued.iter().filter(|t| t.seq >= 10_000).count();
                    for _ in queued_young..2 {
                        let yseq = next_young_seq;
                        next_young_seq += 1;
                        let max_run = if young_bounded && rng.range(2) == 0 {
                            Some([200u64, 600, 1200][rng.range(3)])
                        } else {
                            None
                        };
                        let dur = max_run.map(|m| m as f64 + 85.0).unwrap_or(4000.0);
                        let yjob = SimJob {
                            seq: yseq,
                            resources: vec!["build".into()],
                            exclusive: false,
                            is_gate: false,
                            duration: dur,
                            max_run,
                            stop_grace: 80,
                        };
                        queued.push(make_ticket(
                            yseq,
                            &["build"],
                            false,
                            "queued",
                            "young-build",
                            max_run.map(|m| m as i64),
                            80,
                            None,
                        ));
                        meta.insert(yseq, yjob);
                    }
                }

                loop {
                    let mut order: Vec<i64> = queued.iter().map(|t| t.seq).collect();
                    order.sort_by_key(|&s| if s >= 10_000 { (0, s) } else { (1, s) });
                    let mut granted_any = false;
                    for cand_seq in order {
                        let Some(job) = meta.get(&cand_seq).cloned() else {
                            continue;
                        };
                        if let Some((chosen, bf, rel_by)) = evaluate_grant_eligibility_at(
                            ws,
                            cand_seq,
                            &job.resources,
                            job.exclusive,
                            job.is_gate,
                            job.max_run,
                            false,
                            job.stop_grace,
                            &HashSet::new(),
                            &held,
                            &queued,
                            &allocs,
                            now,
                        ) {
                            queued.retain(|t| t.seq != cand_seq);
                            let res_refs: Vec<&str> =
                                job.resources.iter().map(String::as_str).collect();
                            let mut ht = make_ticket(
                                cand_seq,
                                &res_refs,
                                job.exclusive,
                                "held",
                                if cand_seq >= 10_000 { "young" } else { "older" },
                                job.max_run.map(|m| m as i64),
                                job.stop_grace as i64,
                                rel_by,
                            );
                            ht.is_gate = job.is_gate;
                            ht.backfilled_ahead_of = bf;
                            let end_t = rel_by.unwrap_or(now + job.duration);
                            log.push(format!(
                                "t=+{:.0} GRANT #{} {:?} max_run={:?} bf={:?} end=+{:.0}",
                                now - t0,
                                cand_seq,
                                job.resources,
                                job.max_run,
                                bf,
                                end_t - t0
                            ));
                            held.push(ht);
                            held_end.insert(cand_seq, end_t);
                            allocs.insert(cand_seq, chosen.into_iter().collect());
                            if older_seqs.contains(&cand_seq) {
                                start_times.insert(cand_seq, now);
                            }
                            granted_any = true;
                            break;
                        }
                    }
                    if !granted_any {
                        break;
                    }
                }

                if older_seqs.iter().all(|s| start_times.contains_key(s)) {
                    break;
                }

                let next_t = held_end.values().copied().fold(f64::INFINITY, f64::min);
                assert!(next_t.is_finite(), "deadlock in simulation");
                now = next_t;
                let finished: Vec<i64> = held_end
                    .iter()
                    .filter(|&(_, &end_t)| end_t <= now + 1e-6)
                    .map(|(&s, _)| s)
                    .collect();
                for s in finished {
                    log.push(format!("t=+{:.0} END #{}", now - t0, s));
                    held.retain(|t| t.seq != s);
                    held_end.remove(&s);
                    allocs.remove(&s);
                }
            }

            (start_times, log)
        }

        let (_tmp, ws) = make_swarm876_workspace();
        let combos: &[&[&str]] = &[
            &["build"],
            &["export-mem"],
            &["build", "export-mem"],
            &["export-mem", "cpu-gate"],
            &["build", "gpu0"],
            &["build", "gpu1"],
            &["gpu0"],
            &["gpu0", "gpu1"],
            &["cpu-gate"],
            &["build", "cpu-gate"],
            &["build", "export-mem", "gpu0"],
            &["build", "export-mem", "cpu-gate"],
        ];

        for (mode_idx, with_max_run) in [false, true].into_iter().enumerate() {
            let mut rng = Rng(0x8760_3136_0000_0001u64 + mode_idx as u64);
            let mut total_older = 0usize;
            for trial in 0..1000usize {
                let n_init = 2 + rng.range(4);
                let mut init_held = Vec::with_capacity(n_init);
                for i in 0..n_init {
                    let res: Vec<String> = combos[rng.range(combos.len())]
                        .iter()
                        .map(|s| (*s).to_string())
                        .collect();
                    let dur = [200.0, 600.0, 1200.0, 2400.0, 3600.0][rng.range(5)];
                    let max_run = if with_max_run && rng.range(2) == 0 {
                        Some(dur as u64)
                    } else {
                        None
                    };
                    init_held.push((
                        SimJob {
                            seq: (i + 1) as i64,
                            resources: res,
                            exclusive: false,
                            is_gate: false,
                            duration: dur,
                            max_run,
                            stop_grace: 80,
                        },
                        dur,
                    ));
                }

                let n_older = 3 + rng.range(5);
                let mut older = Vec::with_capacity(n_older);
                for i in 0..n_older {
                    // Bias heavily toward build+export-mem and build+gpu0/cpu-gate contention!
                    let pick = match rng.range(8) {
                        0..=2 => &["build", "export-mem"][..],
                        3 => &["build", "gpu0"][..],
                        4 => &["build", "cpu-gate"][..],
                        _ => combos[rng.range(combos.len())],
                    };
                    let res: Vec<String> = pick.iter().map(|s| (*s).to_string()).collect();
                    let dur = [300.0, 600.0, 1200.0, 2400.0][rng.range(4)];
                    let max_run = if with_max_run && rng.range(2) == 0 {
                        Some(dur as u64)
                    } else {
                        None
                    };
                    let exclusive = rng.range(16) == 0;
                    let is_gate = rng.range(12) == 0;
                    older.push(SimJob {
                        seq: (100 + i) as i64,
                        resources: res,
                        exclusive,
                        is_gate,
                        duration: dur,
                        max_run,
                        stop_grace: 80,
                    });
                }

                let seed = rng.next_u64();
                let (base, base_log) = simulate(&ws, &init_held, &older, false, with_max_run, seed);
                let (with_young, young_log) =
                    simulate(&ws, &init_held, &older, true, with_max_run, seed);

                for job in &older {
                    total_older += 1;
                    let t_base = base[&job.seq];
                    let t_young = with_young[&job.seq];
                    assert!(
                        t_young <= t_base + 1e-6,
                        "trial {trial} (with_max_run={with_max_run}): older ticket #{} ({:?}, excl={}, max_run={:?}) delayed by {:.1}s ({t_base} -> {t_young})\nBASE:\n{}\nYOUNG:\n{}",
                        job.seq,
                        job.resources,
                        job.exclusive,
                        job.max_run,
                        t_young - t_base,
                        base_log.join("\n"),
                        young_log.join("\n"),
                    );
                }
            }
            assert!(total_older >= 2000);
        }
    }

    #[test]
    fn swarm1123_live_incident_repro_gpu0_backfill_not_blocked_by_ungrantable_sparks_gpu0() {
        let (_tmp, ws) = make_swarm876_workspace();
        let now = 1_797_948_785.849;
        let gpu1_rel = now + 1027.0; // exact #41049 release_by_epoch - now (~1027s backfill window)

        // Part 1: Exact reproduction of the 2026-12-22 22:11-22:13 CST live peerswarm.db queue!
        // Held: #40804 on rhea (unbounded), #41049 on gpu1 (bounded, rel_in=1027s).
        let h40804 = make_ticket(40804, &["rhea"], false, "held", "agy", None, 80, None);
        let h41049 = make_ticket(
            41049,
            &["gpu1"],
            false,
            "held",
            "agy",
            Some(1450),
            80,
            Some(gpu1_rel),
        );
        let held = vec![h40804, h41049];
        let mut allocs = HashMap::new();
        alloc_slots(&mut allocs, 40804, "rhea", vec![0]);
        alloc_slots(&mut allocs, 41049, "gpu1", vec![0]);

        let q40807 = make_ticket(40807, &["rhea"], true, "queued", "claude", Some(2400), 80, None);
        let q40971 = make_ticket(40971, &["gpu0", "gpu1"], false, "queued", "codex", Some(1200), 80, None);
        let q40983 = make_ticket(40983, &["gpu0"], false, "queued", "claude", Some(4500), 80, None);
        let q40986 = make_ticket(40986, &["sparks", "gpu0"], false, "queued", "golden", Some(9000), 80, None);
        let q40987 = make_ticket(40987, &["gpu0", "gpu1"], false, "queued", "codex", Some(900), 80, None);
        let q41000 = make_ticket(41000, &["sparks", "gpu0"], false, "queued", "codex", Some(14400), 80, None);
        let q41001 = make_ticket(41001, &["sparks", "gpu0"], false, "queued", "golden", Some(6135), 80, None);
        let q41003 = make_ticket(41003, &["sparks", "gpu0", "rhea", "moa"], false, "queued", "golden", Some(2160), 80, None);
        let q41011 = make_ticket(41011, &["sparks", "rhea", "moa", "kakapo"], false, "queued", "wip-dist", Some(600), 80, None);
        let q41012 = make_ticket(41012, &["sparks", "kakapo"], false, "queued", "wip-dist", Some(600), 80, None);
        let q41018 = make_ticket(41018, &["sparks", "gpu0"], false, "queued", "codex", Some(900), 80, None);
        let q41026 = make_ticket(41026, &["gpu0", "gpu1"], false, "queued", "golden", Some(1920), 80, None);
        let q41028 = make_ticket(41028, &["sparks", "rhea", "moa", "kakapo"], false, "queued", "wip-dist", Some(600), 80, None);
        let q41029 = make_ticket(41029, &["sparks", "rhea", "moa", "cassowary"], false, "queued", "wip-dist", Some(600), 80, None);
        let q41037 = make_ticket(41037, &["sparks", "gpu0"], false, "queued", "codex", Some(2860), 80, None);
        let q41043 = make_ticket(41043, &["gpu0", "gpu1"], false, "queued", "codex", Some(5400), 80, None);
        let q41044 = make_ticket(41044, &["gpu1"], false, "queued", "claude", Some(11100), 80, None);
        let q41052 = make_ticket(41052, &["moa"], false, "queued", "claude", Some(1560), 80, None);
        let q41054 = make_ticket(41054, &["gpu0", "gpu1"], false, "queued", "codex", Some(1800), 80, None);
        let q41059 = make_ticket(41059, &["sparks", "gpu0", "gpu1"], false, "queued", "codex", Some(420), 80, None);
        let q41061 = make_ticket(41061, &["gpu0"], false, "queued", "agy", Some(300), 80, None);
        let q41063 = make_ticket(41063, &["gpu0"], false, "queued", "claude", Some(900), 80, None);

        let queued = vec![
            q40807, q40971, q40983, q40986, q40987, q41000, q41001, q41003,
            q41011, q41012, q41018, q41026, q41028, q41029, q41037, q41043,
            q41044, q41052, q41054, q41059, q41061.clone(), q41063.clone(),
        ];

        let w = compute_blocking_deadlines(&ws, &held, &queued, &allocs, 41061, now);
        assert_eq!(w.get(&40807), Some(&None), "#40807 on rhea is blocked only by unbounded #40804");
        assert_eq!(w.get(&40971), Some(&Some(gpu1_rel)));
        assert_eq!(
            w.get(&41011),
            Some(&Some(gpu1_rel)),
            "#41011 (sparks+rhea+moa+kakapo) cannot backfill while rhea is held by #40804 and queued by #40807"
        );
        assert_eq!(
            w.get(&41012),
            Some(&None),
            "#41012 (sparks+kakapo, dur=685s <= 1027s) IS genuinely grantable right now"
        );
        assert_eq!(
            w.get(&41018),
            Some(&Some(gpu1_rel)),
            "#41018 (sparks+gpu0) cannot backfill while #41012 (W=None) sits ahead on sparks"
        );

        // #41012 grants on sparks+kakapo; #41018 yields sparks to older #41012.
        let (s41012, bf41012, _) = evaluate_grant_eligibility_at(
            &ws, 41012, &["sparks".into(), "kakapo".into()], false, false, Some(600), false, 80,
            &HashSet::new(), &held, &queued, &allocs, now,
        )
        .expect("#41012 must immediately backfill on sparks+kakapo");
        assert_eq!(s41012.get("sparks"), Some(&vec![0]));
        assert_eq!(bf41012, Some(40986));

        assert!(
            evaluate_grant_eligibility_at(
                &ws, 41018, &["sparks".into(), "gpu0".into()], false, false, Some(900), false, 80,
                &HashSet::new(), &held, &queued, &allocs, now,
            )
            .is_none(),
            "#41018 must yield sparks to older grantable #41012"
        );

        // #41061 (gpu0, --max-run 300) MUST be granted backfill immediately!
        let (s41061, bf41061, _) = evaluate_grant_eligibility_at(
            &ws, 41061, &["gpu0".into()], false, false, Some(300), false, 80,
            &HashSet::new(), &held, &queued, &allocs, now,
        )
        .expect("#41061 (gpu0, max_run=300) MUST immediately backfill onto empty gpu0");
        assert_eq!(s41061.get("gpu0"), Some(&vec![0]));
        assert_eq!(bf41061, Some(40971));

        // While #41061 is still queued ahead of #41063, #41063 yields to older grantable #41061;
        // once #41061 is absent/finished, #41063 (gpu0, --max-run 900, dur=985 <= 1027) ALSO grants!
        assert!(
            evaluate_grant_eligibility_at(
                &ws, 41063, &["gpu0".into()], false, false, Some(900), false, 80,
                &HashSet::new(), &held, &queued, &allocs, now,
            )
            .is_none(),
            "#41063 must yield gpu0 to older grantable #41061"
        );
        let queued_without_41061: Vec<ResourceTicket> =
            queued.iter().filter(|t| t.seq != 41061).cloned().collect();
        let (s41063, bf41063, _) = evaluate_grant_eligibility_at(
            &ws, 41063, &["gpu0".into()], false, false, Some(900), false, 80,
            &HashSet::new(), &held, &queued_without_41061, &allocs, now,
        )
        .expect("#41063 (gpu0, max_run=900) MUST immediately backfill once #41061 is not ahead");
        assert_eq!(s41063.get("gpu0"), Some(&vec![0]));
        assert_eq!(bf41063, Some(40971));

        // Short moa job MUST also backfill immediately on empty moa past #41011/#41028/#41029!
        let q_moa = make_ticket(41065, &["moa"], false, "queued", "claude", Some(300), 80, None);
        let mut queued_moa = queued_without_41061;
        queued_moa.push(q_moa);
        let (s_moa, bf_moa, _) = evaluate_grant_eligibility_at(
            &ws, 41065, &["moa".into()], false, false, Some(300), false, 80,
            &HashSet::new(), &held, &queued_moa, &allocs, now,
        )
        .expect("short moa job must immediately backfill past rhea-blocked #41011/#41028/#41029");
        assert_eq!(s_moa.get("moa"), Some(&vec![0]));
        assert_eq!(bf_moa, Some(41003));

        // Part 2a: Direct minimal Rule B scenario — sparks held unbounded (#1) WITH older queued
        // waiter #40807 on sparks (W=None), gpu1 held bounded (1027s), #40971 waits gpu0+gpu1,
        // #41018 waits sparks+gpu0 (max_run=900). Because #40807 (W=None) sits ahead of #41018
        // on sparks, #41018 stays at its FIFO bound gpu1_rel and #41061/#41063 backfill on gpu0!
        let h_sp_unb = make_ticket(1, &["sparks"], false, "held", "codex", None, 80, None);
        let h_g1 = make_ticket(41049, &["gpu1"], false, "held", "agy", Some(1450), 80, Some(gpu1_rel));
        let mut allocs2 = HashMap::new();
        alloc_slots(&mut allocs2, 1, "sparks", vec![0]);
        alloc_slots(&mut allocs2, 41049, "gpu1", vec![0]);
        let q_sp_head = make_ticket(40807, &["sparks"], false, "queued", "claude", Some(2400), 80, None);
        let q_head = make_ticket(40971, &["gpu0", "gpu1"], false, "queued", "codex", Some(1200), 80, None);
        let q_mid = make_ticket(41018, &["sparks", "gpu0"], false, "queued", "codex", Some(900), 80, None);
        let w2 = compute_blocking_deadlines(
            &ws,
            &[h_sp_unb.clone(), h_g1.clone()],
            &[q_sp_head.clone(), q_head.clone(), q_mid.clone(), q41061.clone()],
            &allocs2,
            41061,
            now,
        );
        assert_eq!(w2.get(&40807), Some(&None));
        assert_eq!(
            w2.get(&41018),
            Some(&Some(gpu1_rel)),
            "ungrantable #41018 behind W=None waiter #40807 on sparks must stay at FIFO bound gpu1_rel"
        );
        let (s_min, bf_min, _) = evaluate_grant_eligibility_at(
            &ws, 41061, &["gpu0".into()], false, false, Some(300), false, 80,
            &HashSet::new(), &[h_sp_unb.clone(), h_g1.clone()],
            &[q_sp_head.clone(), q_head.clone(), q_mid.clone(), q41061.clone()], &allocs2, now,
        )
        .expect("#41061 must backfill on empty gpu0 when #41018 sits behind W=None waiter on sparks");
        assert_eq!(s_min.get("gpu0"), Some(&vec![0]));
        assert_eq!(bf_min, Some(40971));

        let (s_min63, bf_min63, _) = evaluate_grant_eligibility_at(
            &ws, 41063, &["gpu0".into()], false, false, Some(900), false, 80,
            &HashSet::new(), &[h_sp_unb.clone(), h_g1.clone()],
            &[q_sp_head, q_head.clone(), q_mid.clone(), q41063], &allocs2, now,
        )
        .expect("#41063 must backfill on empty gpu0 when #41018 sits behind W=None waiter on sparks");
        assert_eq!(s_min63.get("gpu0"), Some(&vec![0]));
        assert_eq!(bf_min63, Some(40971));

        // Part 2b: Sole-waiter protection without Rule A — when NO older waiter sits ahead of
        // #41018 on unbounded sparks, #41018 is first in line on sparks (unbounded holder #1 may
        // finish at any instant and let #41018 backfill onto sparks+gpu0), so W(#41018) = None
        // and younger #41061 is refused rather than stealing gpu0 from #41018 (Review #4160).
        let w2b = compute_blocking_deadlines(
            &ws,
            &[h_sp_unb.clone(), h_g1.clone()],
            &[q_head.clone(), q_mid.clone(), q41061.clone()],
            &allocs2,
            41061,
            now,
        );
        assert_eq!(
            w2b.get(&41018),
            Some(&None),
            "sole waiter #41018 behind unbounded sparks holder stays protected (W=None)"
        );
        assert!(
            evaluate_grant_eligibility_at(
                &ws, 41061, &["gpu0".into()], false, false, Some(300), false, 80,
                &HashSet::new(), &[h_sp_unb, h_g1],
                &[q_head, q_mid, q41061], &allocs2, now,
            )
            .is_none(),
            "young #41061 must not steal gpu0 from sole waiter #41018 behind unbounded sparks"
        );
    }

    #[test]
    fn swarm1125_no_backfill_round_trips_through_both_ticket_readers() {
        let (_tmp, ws) = make_swarm876_workspace();
        let mut conn = crate::db::open_db(&ws.db_path).unwrap();
        for disabled in [true, false] {
            let grant = acquire_ticket(
                &ws, &mut conn, &["gpu0".into()], false, false, 0, Some(60), disabled,
                80, "codex", "test",
            )
            .unwrap()
            .unwrap();
            assert_eq!(load_active_tickets(&conn).unwrap()[0].no_backfill, disabled);
            let tx = conn.transaction().unwrap();
            let held = load_tickets_by_state_in_tx(&tx, "held").unwrap();
            assert_eq!(held[0].no_backfill, disabled);
            tx.commit().unwrap();
            release_ticket(&mut conn, grant.ticket_seq).unwrap();
        }
    }

    #[test]
    fn swarm1125_fifo_only_waiter_does_not_close_younger_backfill_window() {
        let (_tmp, ws) = make_swarm876_workspace();
        let now = 1_800_000_000.0;
        let release = now + 1000.0;
        let held = [make_ticket(1, &["gpu1"], false, "held", "agy", Some(915), 80, Some(release))];
        let mut allocs = HashMap::new();
        alloc_slots(&mut allocs, 1, "gpu1", vec![0]);
        let mut queued = [
            make_ticket(10, &["gpu0", "gpu1"], false, "queued", "agy", Some(1200), 80, None),
            make_ticket(20, &["gpu0"], false, "queued", "codex", Some(600), 80, None),
            make_ticket(30, &["gpu0"], false, "queued", "claude", Some(60), 80, None),
        ];
        // #20 fits before #10. Only protect its early start if it can actually take it.
        for disabled in [false, true] {
            queued[1].no_backfill = disabled;
            let older_grant = evaluate_grant_eligibility_at(
                &ws, 20, &["gpu0".into()], false, false, Some(600), disabled, 80,
                &HashSet::new(), &held, &queued, &allocs, now,
            );
            assert_eq!(older_grant.is_some(), !disabled);
            let expected = disabled.then_some(release as i64);
            // Status describes a new arrival, so take the snapshot before #30 joins.
            let status = compute_hol_blockers(&ws, &held, &queued[..2], &allocs, now);
            assert_eq!(status["gpu0"].earliest_start_epoch, expected);
            let grant = evaluate_grant_eligibility_at(
                &ws, 30, &["gpu0".into()], false, false, Some(60), false, 80,
                &HashSet::new(), &held, &queued, &allocs, now,
            );
            assert_eq!(grant.is_some(), disabled);
        }

        // Remove #10. FIFO-only #20 is genuinely grantable and must keep priority.
        assert!(queued[1].no_backfill);
        let fifo = &queued[1..];
        assert!(evaluate_grant_eligibility_at(
            &ws, 20, &["gpu0".into()], false, false, Some(600), true, 80,
            &HashSet::new(), &held, fifo, &allocs, now,
        ).is_some());
        assert!(evaluate_grant_eligibility_at(
            &ws, 30, &["gpu0".into()], false, false, Some(60), false, 80,
            &HashSet::new(), &held, fifo, &allocs, now,
        ).is_none());
    }

    #[test]
    fn swarm1123_anti_starvation_and_older_grantable_protection() {
        let (_tmp, ws) = make_swarm876_workspace();
        let now = 1_800_000_000.0;
        let gpu1_rel = now + 1027.0;

        let h_g1 = make_ticket(1, &["gpu1"], false, "held", "agy", Some(1450), 80, Some(gpu1_rel));
        let h_sp_unb = make_ticket(2, &["sparks"], false, "held", "codex", None, 80, None);
        let q_sp_head = make_ticket(8, &["sparks"], false, "queued", "claude", Some(1200), 80, None);
        let q_head = make_ticket(10, &["gpu0", "gpu1"], false, "queued", "codex", Some(1200), 80, None);
        let q_sg0 = make_ticket(20, &["sparks", "gpu0"], false, "queued", "codex", Some(600), 80, None);

        // (a) Candidate whose max_run + grace + 5 > head deadline MUST still be refused even when
        //     #20 sits behind W=None waiter #8 (so #20 has W=gpu1_rel and short jobs can grant).
        let mut allocs_a = HashMap::new();
        alloc_slots(&mut allocs_a, 1, "gpu1", vec![0]);
        alloc_slots(&mut allocs_a, 2, "sparks", vec![0]);
        let q_too_long = make_ticket(30, &["gpu0"], false, "queued", "claude", Some(1000), 80, None);
        assert!(
            evaluate_grant_eligibility_at(
                &ws, 30, &["gpu0".into()], false, false, Some(1000), false, 80,
                &HashSet::new(), &[h_g1.clone(), h_sp_unb.clone()],
                &[q_sp_head, q_head.clone(), q_sg0.clone(), q_too_long], &allocs_a, now,
            )
            .is_none(),
            "max_run=1000 + grace 80 + 5 = 1085 > 1027 MUST be refused"
        );

        // (b) Strict FIFO anti-starvation: when the unbounded-blocked waiter (#5, sparks+gpu0) is
        //     AHEAD of #10 (gpu0+gpu1) on gpu0, #5's FIFO turn is unbounded (W=None) -> younger
        //     gpu0 job (#30, max_run=60) MUST be refused!
        let q_head_unb = make_ticket(5, &["sparks", "gpu0"], false, "queued", "codex", Some(600), 80, None);
        let q_short = make_ticket(30, &["gpu0"], false, "queued", "claude", Some(60), 80, None);
        assert_eq!(
            compute_blocking_deadlines(
                &ws,
                &[h_g1.clone(), h_sp_unb.clone()],
                &[q_head_unb.clone(), q_head.clone(), q_short.clone()],
                &allocs_a,
                30,
                now,
            )
            .get(&5),
            Some(&None),
            "FIFO head blocked only by unbounded sparks MUST have W=None"
        );
        assert!(
            evaluate_grant_eligibility_at(
                &ws, 30, &["gpu0".into()], false, false, Some(60), false, 80,
                &HashSet::new(), &[h_g1.clone(), h_sp_unb.clone()],
                &[q_head_unb, q_head.clone(), q_short.clone()], &allocs_a, now,
            )
            .is_none(),
            "MUST NOT backfill past FIFO head #5 blocked only by unbounded sparks"
        );

        // (c) Older grantable waiter protection: when sparks is FREE so #20 (sparks+gpu0,
        //     max_run=600) IS genuinely grantable via backfill right now, W(#20) MUST be None
        //     and younger #30 (gpu0, max_run=60) MUST NOT steal gpu0 from #20!
        let mut allocs_c = HashMap::new();
        alloc_slots(&mut allocs_c, 1, "gpu1", vec![0]);
        assert_eq!(
            compute_blocking_deadlines(
                &ws, std::slice::from_ref(&h_g1), &[q_head.clone(), q_sg0.clone(), q_short.clone()], &allocs_c, 30, now
            )
            .get(&20),
            Some(&None)
        );
        assert!(
            evaluate_grant_eligibility_at(
                &ws, 30, &["gpu0".into()], false, false, Some(60), false, 80,
                &HashSet::new(), std::slice::from_ref(&h_g1), &[q_head.clone(), q_sg0.clone(), q_short], &allocs_c, now,
            )
            .is_none(),
            "MUST NOT steal gpu0 from older genuinely-grantable backfill waiter #20"
        );

        // (d) Deterministic bounded future backfill protection: sparks held BOUNDED until now+400,
        //     #20 (sparks+gpu0, max_run=300 -> dur=385, 400+385=785 <= 1027) -> W(#20) = now+400!
        //     Young gpu0 with dur=385 <= 400 GRANTS; young gpu0 with dur=585 > 400 REFUSED!
        let h_sp_400 = make_ticket(2, &["sparks"], false, "held", "codex", Some(315), 80, Some(now + 400.0));
        let q_sg0_300 = make_ticket(20, &["sparks", "gpu0"], false, "queued", "codex", Some(300), 80, None);
        let q_bf_ok = make_ticket(30, &["gpu0"], false, "queued", "agy", Some(300), 80, None);
        let q_bf_delay = make_ticket(31, &["gpu0"], false, "queued", "claude", Some(500), 80, None);
        assert_eq!(
            compute_blocking_deadlines(
                &ws,
                &[h_g1.clone(), h_sp_400.clone()],
                &[q_head.clone(), q_sg0_300.clone(), q_bf_ok.clone()],
                &allocs_a,
                30,
                now,
            )
            .get(&20),
            Some(&Some(now + 400.0))
        );
        assert!(
            evaluate_grant_eligibility_at(
                &ws, 30, &["gpu0".into()], false, false, Some(300), false, 80,
                &HashSet::new(), &[h_g1.clone(), h_sp_400.clone()],
                &[q_head.clone(), q_sg0_300.clone(), q_bf_ok], &allocs_a, now,
            )
            .is_some(),
            "dur=385 <= 400 must grant ahead of #20's deterministic t=+400 start"
        );
        assert!(
            evaluate_grant_eligibility_at(
                &ws, 31, &["gpu0".into()], false, false, Some(500), false, 80,
                &HashSet::new(), &[h_g1.clone(), h_sp_400],
                &[q_head.clone(), q_sg0_300, q_bf_delay], &allocs_a, now,
            )
            .is_none(),
            "dur=585 > 400 MUST be refused so #20's deterministic t=+400 backfill is never delayed"
        );

        // (e) Availability monotonicity: freeing a bounded 200s holder on moa must never delay W:
        //     - When an older W=None rhea waiter (#6) sits ahead of #25, W(#25) stays at gpu1_rel + capped runtime
        //       both before and after moa frees.
        //     - When #25 is first in line on rhea, W(#25) decreases monotonically from now+200
        //       down to None (now) when moa frees.
        let h_rhea_unb = make_ticket(3, &["rhea"], false, "held", "agy", None, 80, None);
        let h_moa_200 = make_ticket(4, &["moa"], false, "held", "claude", Some(115), 80, Some(now + 200.0));
        let q_rhea_head = make_ticket(6, &["rhea"], false, "queued", "claude", Some(1200), 80, None);
        let q_grm = make_ticket(25, &["gpu0", "rhea", "moa"], false, "queued", "codex", Some(300), 80, None);
        let mut allocs_e_busy = HashMap::new();
        alloc_slots(&mut allocs_e_busy, 1, "gpu1", vec![0]);
        alloc_slots(&mut allocs_e_busy, 3, "rhea", vec![0]);
        alloc_slots(&mut allocs_e_busy, 4, "moa", vec![0]);
        let mut allocs_e_free = HashMap::new();
        alloc_slots(&mut allocs_e_free, 1, "gpu1", vec![0]);
        alloc_slots(&mut allocs_e_free, 3, "rhea", vec![0]);
        assert_eq!(
            compute_blocking_deadlines(
                &ws,
                &[h_g1.clone(), h_rhea_unb.clone(), h_moa_200.clone()],
                &[q_rhea_head.clone(), q_head.clone(), q_grm.clone()],
                &allocs_e_busy,
                99,
                now,
            )
            .get(&25),
            Some(&Some(gpu1_rel + 1285.0)),
            "moa bounded 200s + rhea waiter #6 (W=None) must keep W(#25) at gpu1_rel + capped runtime"
        );
        assert_eq!(
            compute_blocking_deadlines(
                &ws,
                &[h_g1.clone(), h_rhea_unb.clone()],
                &[q_rhea_head, q_head.clone(), q_grm.clone()],
                &allocs_e_free,
                99,
                now,
            )
            .get(&25),
            Some(&Some(gpu1_rel + 1285.0)),
            "after moa frees, W(#25) remains gpu1_rel + capped runtime (monotone)"
        );
        assert_eq!(
            compute_blocking_deadlines(
                &ws,
                &[h_g1.clone(), h_rhea_unb.clone(), h_moa_200],
                &[q_head.clone(), q_grm.clone()],
                &allocs_e_busy,
                99,
                now,
            )
            .get(&25),
            Some(&Some(now + 200.0)),
            "first waiter on unbounded rhea with bounded 200s moa has W(#25)=now+200"
        );
        assert_eq!(
            compute_blocking_deadlines(
                &ws,
                &[h_g1.clone(), h_rhea_unb],
                &[q_head.clone(), q_grm],
                &allocs_e_free,
                99,
                now,
            )
            .get(&25),
            Some(&None),
            "after moa frees, first waiter on unbounded rhea monotonically tightens to W(#25)=None"
        );

        // (f) Overdue held slot continuity & protection (Review #4160 [IMPORTANT] 1):
        //     gpu1 held until +1000, sparks has release_by +30. #10 waits gpu0+gpu1, #20 waits
        //     sparks+gpu0 (max_run=300), K (#30) waits gpu0 (max_run=700).
        //     K must be REFUSED at +29 (before release_by), AND MUST REMAIN REFUSED at +30 and
        //     +35 when sparks becomes overdue — clamping overdue holders to now_ep prevents any
        //     discontinuity jump of W(#20) from +30 to +1000 right when sparks is about to free!
        let h_g1_1000 = make_ticket(1, &["gpu1"], false, "held", "agy", Some(915), 80, Some(now + 1000.0));
        let h_sp_30 = make_ticket(2, &["sparks"], false, "held", "codex", Some(10), 15, Some(now + 30.0));
        let q20_300 = make_ticket(20, &["sparks", "gpu0"], false, "queued", "codex", Some(300), 80, None);
        let qk_700 = make_ticket(30, &["gpu0"], false, "queued", "claude", Some(700), 80, None);
        for (dt, expected_w20) in [
            (29.0, Some(now + 30.0)),
            (30.0, None),
            (35.0, None),
        ] {
            let t_now = now + dt;
            assert_eq!(
                compute_blocking_deadlines(
                    &ws,
                    &[h_g1_1000.clone(), h_sp_30.clone()],
                    &[q_head.clone(), q20_300.clone(), qk_700.clone()],
                    &allocs_a,
                    30,
                    t_now,
                )
                .get(&20),
                Some(&expected_w20),
                "at t=+{dt}, W(#20) must smoothly clamp overdue sparks to now_ep without jumping to +1000"
            );
            assert!(
                evaluate_grant_eligibility_at(
                    &ws, 30, &["gpu0".into()], false, false, Some(700), false, 80,
                    &HashSet::new(), &[h_g1_1000.clone(), h_sp_30.clone()],
                    &[q_head.clone(), q20_300.clone(), qk_700.clone()], &allocs_a, t_now,
                )
                .is_none(),
                "at t=+{dt}, young K (gpu0, max_run=700) MUST remain refused across sparks overdue boundary"
            );
        }
        let q_head_overdue = make_ticket(5, &["sparks", "gpu0"], false, "queued", "codex", Some(600), 80, None);
        assert_eq!(
            compute_blocking_deadlines(
                &ws, &[h_g1_1000, h_sp_30], &[q_head_overdue, q_head], &allocs_a, 99, now + 35.0
            )
            .get(&5),
            Some(&None),
            "FIFO head behind overdue holder still has W=None (strict starvation-freedom)"
        );
    }

    #[test]
    fn swarm1123_circular_and_multihop_hol_chains_and_status_window_parity() {
        let (_tmp, ws) = make_swarm876_workspace();
        let now = 1_800_000_000.0;
        let t_1000 = now + 1000.0;

        // Multi-hop HOL chain (mirroring the live incident with older rhea waiter #5):
        // gpu1 held bounded (1000s), rhea held unbounded.
        // #5 (rhea, excl -> W=None) -> #10 (gpu0+gpu1) -> #11 (sparks+gpu0, 9000s)
        // -> #12 (sparks+gpu0+rhea+moa, 2160s) -> #13 (sparks+rhea+moa+kakapo, 600s)
        // -> #14 (sparks+gpu0+rhea, 300s).
        let h_g1 = make_ticket(1, &["gpu1"], false, "held", "agy", Some(915), 80, Some(t_1000));
        let h_rhea = make_ticket(2, &["rhea"], false, "held", "agy", None, 80, None);
        let held = vec![h_g1.clone(), h_rhea.clone()];
        let mut allocs = HashMap::new();
        alloc_slots(&mut allocs, 1, "gpu1", vec![0]);
        alloc_slots(&mut allocs, 2, "rhea", vec![0]);

        let q5 = make_ticket(5, &["rhea"], true, "queued", "claude", Some(2400), 80, None);
        let q10 = make_ticket(10, &["gpu0", "gpu1"], false, "queued", "codex", Some(1200), 80, None);
        let q11 = make_ticket(11, &["sparks", "gpu0"], false, "queued", "codex", Some(9000), 80, None);
        let q12 = make_ticket(12, &["sparks", "gpu0", "rhea", "moa"], false, "queued", "codex", Some(2160), 80, None);
        let q13 = make_ticket(13, &["sparks", "rhea", "moa", "kakapo"], false, "queued", "wip", Some(600), 80, None);
        let q14 = make_ticket(14, &["sparks", "gpu0", "rhea"], false, "queued", "codex", Some(300), 80, None);
        let queued = vec![q5, q10.clone(), q11.clone(), q12.clone(), q13.clone(), q14.clone()];

        let hol = compute_hol_blockers(&ws, &held, &queued, &allocs, now);
        for res in ["gpu0", "sparks", "moa"] {
            // #10 owns the gpu0 deadline. Later locks inherit its capped
            // occupancy exactly once, even through multiple queued hops.
            let window = match res { "gpu0" => 1000, "sparks" => 2285, _ => 2800 };
            let info = hol
                .get(res)
                .unwrap_or_else(|| panic!("expected HOL-blocked entry for {res}"));
            assert_eq!(
                info.earliest_start_epoch,
                Some(now as i64 + window),
                "{res} status backfill window must equal {window}s deadline"
            );
            assert!(
                evaluate_grant_eligibility_at(
                    &ws, 99, &[res.to_string()], false, false, Some(window as u64 - 85), false, 80,
                    &HashSet::new(), &held, &queued, &allocs, now,
                )
                .is_some(),
                "exact-fit probe on {res} must grant inside displayed {window}s window"
            );
            assert!(
                evaluate_grant_eligibility_at(
                    &ws, 99, &[res.to_string()], false, false, Some(window as u64 - 84), false, 80,
                    &HashSet::new(), &held, &queued, &allocs, now,
                )
                .is_none(),
                "one-second-over probe on {res} must be refused outside {window}s window"
            );
        }

        // Status-vs-grant parity when a BEHIND-head waiter narrows the backfill window!
        // sparks held bounded (400s); #15 (sparks+gpu0, max_run=300 -> W=now+400 < W(#10)=now+1000).
        // resource status on gpu0 MUST display ~400s (NOT ~1000s!), matching try_grant!
        let h_sp_400 = make_ticket(3, &["sparks"], false, "held", "codex", Some(315), 80, Some(now + 400.0));
        let mut allocs_narrow = HashMap::new();
        alloc_slots(&mut allocs_narrow, 1, "gpu1", vec![0]);
        alloc_slots(&mut allocs_narrow, 3, "sparks", vec![0]);
        let q15 = make_ticket(15, &["sparks", "gpu0"], false, "queued", "codex", Some(300), 80, None);
        let hol_narrow = compute_hol_blockers(
            &ws, &[h_g1.clone(), h_sp_400.clone()], &[q10.clone(), q15.clone()], &allocs_narrow, now,
        );
        assert_eq!(
            hol_narrow["gpu0"].earliest_start_epoch,
            Some((now + 400.0).floor() as i64),
            "gpu0 status window must narrow to behind-head #15's deterministic t=+400s start"
        );
        assert!(
            evaluate_grant_eligibility_at(
                &ws, 99, &["gpu0".into()], false, false, Some(300), false, 80,
                &HashSet::new(), &[h_g1.clone(), h_sp_400.clone()], &[q10.clone(), q15.clone()], &allocs_narrow, now,
            )
            .is_some()
        );
        assert!(
            evaluate_grant_eligibility_at(
                &ws, 99, &["gpu0".into()], false, false, Some(500), false, 80,
                &HashSet::new(), &[h_g1.clone(), h_sp_400], &[q10.clone(), q15.clone()], &allocs_narrow, now,
            )
            .is_none()
        );

        // Status-vs-grant parity when a BEHIND-head waiter (#15) IS immediately grantable right now
        // (sparks free -> W(#15) = None): gpu0 status MUST report earliest_start_epoch = None
        // (never advertising a phantom 1000s backfill window when try_grant refuses all new gpu0 jobs!).
        let mut allocs_free_sp = HashMap::new();
        alloc_slots(&mut allocs_free_sp, 1, "gpu1", vec![0]);
        let hol_grantable = compute_hol_blockers(
            &ws, std::slice::from_ref(&h_g1), &[q10.clone(), q15.clone()], &allocs_free_sp, now,
        );
        assert_eq!(
            hol_grantable["gpu0"].earliest_start_epoch,
            None,
            "gpu0 status must NOT advertise a backfill window while behind-head #15 is grantable now"
        );
        assert!(
            evaluate_grant_eligibility_at(
                &ws, 99, &["gpu0".into()], false, false, Some(10), false, 80,
                &HashSet::new(), &[h_g1], &[q10, q15], &allocs_free_sp, now,
            )
            .is_none()
        );

        // Pure co-held handoff (Review #4160 [NIT] 5): when contending_seqs is empty, grants have
        // no backfill deadline even if the co-holder is bounded -> earliest_start_epoch MUST be None!
        let h_co_bounded = make_ticket(
            4,
            &["build", "export-mem"],
            false,
            "held",
            "em",
            Some(515),
            80,
            Some(now + 600.0),
        );
        let q_co_waiter = make_ticket(
            20,
            &["build", "export-mem"],
            false,
            "queued",
            "em-q",
            Some(300),
            80,
            None,
        );
        let mut allocs_co = HashMap::new();
        alloc_slots(&mut allocs_co, 4, "build", vec![0]);
        alloc_slots(&mut allocs_co, 4, "export-mem", vec![0]);
        let hol_co = compute_hol_blockers(
            &ws,
            std::slice::from_ref(&h_co_bounded),
            std::slice::from_ref(&q_co_waiter),
            &allocs_co,
            now,
        );
        let build_co = hol_co.get("build").expect("build should report co-held bypass info");
        assert_eq!(build_co.reserved_slots, 0);
        assert_eq!(build_co.bypass_free_slots, 4);
        assert_eq!(
            build_co.earliest_start_epoch, None,
            "when contending_seqs is empty, status must report earliest_start_epoch = None (no deadline)"
        );
        assert!(
            evaluate_grant_eligibility_at(
                &ws, 99, &["build".into()], false, false, None, false, 80,
                &HashSet::new(), &[h_co_bounded], &[q_co_waiter], &allocs_co, now,
            )
            .is_some(),
            "unbounded build probe must grant immediately with empty contending_seqs"
        );
    }

    #[test]
    fn swarm1326_capped_chain_early_release_and_shortcut() {
        let (_tmp, ws) = make_swarm876_workspace();
        let now = 1_800_000_000.0;
        let held = [make_ticket(1, &["gpu0"], false, "held", "h", Some(100), 0, Some(now + 100.0))];
        let mut allocs = HashMap::new();
        alloc_slots(&mut allocs, 1, "gpu0", vec![0]);
        let mut q = [
            make_ticket(2, &["gpu0", "gpu1"], false, "queued", "a", Some(90), 5, None),
            make_ticket(3, &["gpu1", "moa"], false, "queued", "b", Some(7200), 0, None),
            make_ticket(4, &["moa", "rhea"], false, "queued", "c", None, 0, None),
        ];
        let w = compute_blocking_deadlines(&ws, &held, &q, &allocs, 5, now);
        assert_eq!(w[&2], Some(now + 100.0));
        assert_eq!(w[&3], Some(now + 200.0));
        assert_eq!(w[&4], Some(now + 1900.0));
        // A shortcut fits only before #2 starts, never across its runtime.
        q[1].max_run_secs = Some(96);
        assert_eq!(compute_blocking_deadlines(&ws, &held, &q, &allocs, 5, now)[&3], Some(now + 200.0));
        q[1].max_run_secs = Some(95);
        assert_eq!(compute_blocking_deadlines(&ws, &held, &q, &allocs, 5, now)[&3], None);

        // Holder exits early. A ready predecessor keeps only its original
        // enqueue budget, and a younger held backfill cannot reset it.
        for stamp in ["bad timestamp", "2099-01-01T00:00:00Z"] {
            q[0].created_at = stamp.into();
            for dt in [0.0, 3600.0] {
                let w = compute_blocking_deadlines(&ws, &[], &q, &HashMap::new(), 5, now + dt);
                assert_eq!(w[&3], None, "invalid/future clock must not renew a window");
            }
        }
        q[0].created_at = chrono::DateTime::from_timestamp(now as i64, 0).unwrap().to_rfc3339();
        q[1].max_run_secs = None;
        let w = compute_blocking_deadlines(&ws, &[], &q, &HashMap::new(), 5, now + 1770.0);
        assert_eq!(w[&2], None);
        assert_eq!(w[&3], Some(now + 1800.0));
        let w = compute_blocking_deadlines(&ws, &[], &q, &HashMap::new(), 5, now + 1801.0);
        assert_eq!(w[&3], None);
        let young = [make_ticket(6, &["gpu0"], false, "held", "y", Some(90), 0, Some(now + 1850.0))];
        let mut young_allocs = HashMap::new();
        alloc_slots(&mut young_allocs, 6, "gpu0", vec![0]);
        let w = compute_blocking_deadlines(&ws, &young, &q, &young_allocs, 5, now + 1801.0);
        assert_eq!(w[&3], Some(now + 1850.0));
    }

    #[test]
    fn swarm1123_randomized_multiresource_status_parity_and_bounded_head_soundness() {
        struct Rng(u64);
        impl Rng {
            fn next_u64(&mut self) -> u64 {
                self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
                let mut z = self.0;
                z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
                z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
                z ^ (z >> 31)
            }
            fn range(&mut self, n: usize) -> usize {
                (self.next_u64() as usize) % n
            }
        }

        let mut policy_rng = Rng(0x1125);
        let (_tmp, ws) = make_swarm876_workspace();
        let combos: &[&[&str]] = &[
            &["gpu0"],
            &["gpu1"],
            &["gpu0", "gpu1"],
            &["sparks", "gpu0"],
            &["sparks", "gpu0", "gpu1"],
            &["sparks", "rhea", "moa", "kakapo"],
            &["sparks", "kakapo"],
            &["sparks", "gpu0", "rhea", "moa"],
            &["rhea"],
            &["moa"],
            &["gpu0", "rhea"],
            &["sparks", "gpu1"],
            &["build"],
            &["export-mem"],
            &["build", "export-mem"],
            &["build", "gpu0"],
            &["build", "cpu-gate"],
            &["export-mem", "cpu-gate"],
            &["kakapo"],
        ];
        let mut rng = Rng(0x1123_2026_1222_0001u64);
        let now = 1_800_000_000.0;
        let mut checked_hol_states = 0usize;

        for trial in 0..1000usize {
            let mut held: Vec<ResourceTicket> = Vec::new();
            let mut allocs: HashMap<i64, HashMap<String, Vec<i64>>> = HashMap::new();
            let n_held = 1 + rng.range(4);
            for i in 0..n_held {
                let res = combos[rng.range(combos.len())];
                let mut slots_for_job: HashMap<String, Vec<i64>> = HashMap::new();
                let mut ok = true;
                for &r in res {
                    let cap = ws.resource_capacity(r);
                    let used: HashSet<i64> = allocs
                        .values()
                        .filter_map(|m| m.get(r))
                        .flatten()
                        .copied()
                        .collect();
                    if let Some(s) = (0..cap as i64).find(|s| !used.contains(s)) {
                        slots_for_job.insert(r.to_string(), vec![s]);
                    } else {
                        ok = false;
                        break;
                    }
                }
                if !ok {
                    continue;
                }
                let (max_run, rel_by) = match rng.range(3) {
                    0 => (None, None),
                    1 => {
                        let rem = [200.0, 500.0, 1000.0, 1800.0][rng.range(4)];
                        (Some(rem as i64), Some(now + rem))
                    }
                    _ => (Some(300), Some(now - 10.0)), // overdue still-held slot
                };
                let seq = (i + 1) as i64;
                held.push(make_ticket(seq, res, false, "held", "h", max_run, 80, rel_by));
                allocs.insert(seq, slots_for_job);
            }

            let n_q = 2 + rng.range(8);
            let mut queued: Vec<ResourceTicket> = Vec::with_capacity(n_q);
            for i in 0..n_q {
                let res = combos[rng.range(combos.len())];
                let max_run = match rng.range(4) {
                    0 => None,
                    1 => Some(150),
                    2 => Some(500),
                    _ => Some(2400),
                };
                let excl = rng.range(12) == 0;
                let mut ticket = make_ticket(
                    (100 + i) as i64,
                    res,
                    excl,
                    "queued",
                    "q",
                    max_run,
                    80,
                    None,
                );
                ticket.no_backfill = policy_rng.range(2) == 0;
                // Mix fresh and expired enqueue anchors for ready predecessors.
                if (trial + i) % 2 == 0 {
                    ticket.created_at = chrono::DateTime::from_timestamp(now as i64, 0)
                        .unwrap()
                        .to_rfc3339();
                }
                queued.push(ticket);
            }

            let hol = compute_hol_blockers(&ws, &held, &queued, &allocs, now);
            let active_held_allocs: Vec<&HashMap<String, Vec<i64>>> = allocs.values().collect();
            for (res, info) in &hol {
                let q_on_res: Vec<&ResourceTicket> =
                    queued.iter().filter(|t| t.resources.contains(res)).collect();
                let (_, contending_seqs) = effective_reservation_on_res(
                    &ws,
                    res,
                    ws.resource_capacity(res),
                    &q_on_res,
                    &active_held_allocs,
                );
                if contending_seqs.is_empty() {
                    assert_eq!(
                        info.earliest_start_epoch, None,
                        "trial {trial} res={res}: empty contending_seqs must report earliest_start_epoch = None"
                    );
                    assert!(
                        evaluate_grant_eligibility_at(
                            &ws, 9999, std::slice::from_ref(res), false, false, None, false, 0,
                            &HashSet::new(), &held, &queued, &allocs, now,
                        )
                        .is_some(),
                        "trial {trial} res={res}: empty contending_seqs must grant unbounded single-slot probe"
                    );
                    continue;
                }
                if info.bypass_free_slots > 0 {
                    continue;
                }
                checked_hol_states += 1;
                match info.earliest_start_epoch {
                    Some(ep) => {
                        let rem = (ep as f64 - now).floor();
                        // Probe with stop_grace=0 (+5s margin): if rem >= 6, max_run = rem - 5 MUST grant;
                        // max_run = rem + 2 MUST be refused!
                        if rem >= 6.0 {
                            let fit_max = (rem - 5.0) as u64;
                            assert!(
                                evaluate_grant_eligibility_at(
                                    &ws, 9999, std::slice::from_ref(res), false, false, Some(fit_max), false, 0,
                                    &HashSet::new(), &held, &queued, &allocs, now,
                                )
                                .is_some(),
                                "trial {trial} res={res}: status advertised backfill window {rem}s (ep={ep}) but probe max_run={fit_max}s was refused!"
                            );
                        }
                        let over_max = (rem.max(0.0) + 2.0) as u64;
                        assert!(
                            evaluate_grant_eligibility_at(
                                &ws, 9999, std::slice::from_ref(res), false, false, Some(over_max), false, 0,
                                &HashSet::new(), &held, &queued, &allocs, now,
                            )
                            .is_none(),
                            "trial {trial} res={res}: probe max_run={over_max}s granted past status window {rem}s!"
                        );
                    }
                    None => {
                        // When status says no backfill window, even a 1s probe (grace=0 -> dur=6s)
                        // MUST be refused!
                        assert!(
                            evaluate_grant_eligibility_at(
                                &ws, 9999, std::slice::from_ref(res), false, false, Some(1), false, 0,
                                &HashSet::new(), &held, &queued, &allocs, now,
                            )
                            .is_none(),
                            "trial {trial} res={res}: status reported no backfill window (None) yet 1s probe granted!"
                        );
                    }
                }
            }
        }
        assert!(
            checked_hol_states >= 50,
            "expected substantial HOL-blocked coverage across random trials, got {checked_hol_states}"
        );
    }

    #[test]
    fn swarm1123_young_gpu0_backfill_delay_and_fifo_head_soundness_simulation() {
        // Randomized multi-resource simulation injecting young `gpu0`, `sparks`, and `build`
        // jobs alongside mixed bounded/unbounded older waiters (Review #4160 [IMPORTANT] 2):
        // - Verifies zero deadlocks and zero unbounded starvation across every trial.
        // - Verifies ZERO FIFO-head delays (`delayed_head_count == 0`) in BOTH polling orders.
        // - Measures non-head speculative-backfill delays honestly (in adversarial young-first
        //   polling, a behind-W=None waiter can occasionally lose speculative backfill to a
        //   polling-order race or early unbounded completion, falling back to its FIFO turn).
        struct Rng(u64);
        impl Rng {
            fn next_u64(&mut self) -> u64 {
                self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
                let mut z = self.0;
                z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
                z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
                z ^ (z >> 31)
            }
            fn range(&mut self, n: usize) -> usize {
                (self.next_u64() as usize) % n
            }
        }

        #[derive(Clone)]
        struct SimJob {
            seq: i64,
            resources: Vec<String>,
            exclusive: bool,
            is_gate: bool,
            duration: f64,
            max_run: Option<u64>,
            stop_grace: u64,
        }

        fn simulate(
            ws: &Workspace,
            initial_held: &[(SimJob, f64)],
            older_jobs: &[SimJob],
            inject_young: bool,
            young_bounded: bool,
            seed: u64,
            poll_older_first: bool,
        ) -> HashMap<i64, f64> {
            let mut rng = Rng(seed);
            // Match older policies in both arms without changing the workload stream.
            let mut policy_rng = Rng(seed ^ 0x1125);
            let t0 = 1_800_000_000.0;
            let mut now = t0;
            let mut held: Vec<ResourceTicket> = Vec::new();
            let mut held_end: HashMap<i64, f64> = HashMap::new();
            let mut allocs: HashMap<i64, HashMap<String, Vec<i64>>> = HashMap::new();
            let mut queued: Vec<ResourceTicket> = Vec::new();
            let mut meta: HashMap<i64, SimJob> = HashMap::new();
            let mut start_times: HashMap<i64, f64> = HashMap::new();

            for (job, dur) in initial_held {
                let mut slots_for_job: HashMap<String, Vec<i64>> = HashMap::new();
                let mut ok = true;
                for res in &job.resources {
                    let cap = ws.resource_capacity(res);
                    let used: HashSet<i64> = allocs
                        .values()
                        .filter_map(|m| m.get(res))
                        .flatten()
                        .copied()
                        .collect();
                    if job.exclusive {
                        if !used.is_empty() {
                            ok = false;
                            break;
                        }
                        slots_for_job.insert(res.clone(), (0..cap as i64).collect());
                    } else if let Some(s) = (0..cap as i64).find(|s| !used.contains(s)) {
                        slots_for_job.insert(res.clone(), vec![s]);
                    } else {
                        ok = false;
                        break;
                    }
                }
                if !ok {
                    continue;
                }
                let rel_by = job
                    .max_run
                    .map(|m| now + m as f64 + job.stop_grace as f64 + 5.0);
                let end_t = rel_by.unwrap_or(now + dur);
                let res_refs: Vec<&str> = job.resources.iter().map(String::as_str).collect();
                held.push(make_ticket(
                    job.seq,
                    &res_refs,
                    job.exclusive,
                    "held",
                    "init",
                    job.max_run.map(|m| m as i64),
                    job.stop_grace as i64,
                    rel_by,
                ));
                held_end.insert(job.seq, end_t);
                allocs.insert(job.seq, slots_for_job);
            }

            for job in older_jobs {
                let res_refs: Vec<&str> = job.resources.iter().map(String::as_str).collect();
                let mut qt = make_ticket(
                    job.seq,
                    &res_refs,
                    job.exclusive,
                    "queued",
                    "older",
                    job.max_run.map(|m| m as i64),
                    job.stop_grace as i64,
                    None,
                );
                qt.is_gate = job.is_gate;
                qt.no_backfill = policy_rng.range(2) == 0;
                queued.push(qt);
                meta.insert(job.seq, job.clone());
            }

            let older_seqs: HashSet<i64> = older_jobs.iter().map(|j| j.seq).collect();
            let mut next_young_seq: i64 = 10_000;

            let mut steps = 0usize;
            while older_seqs.iter().any(|s| !start_times.contains_key(s)) {
                steps += 1;
                assert!(steps < 2000, "simulation failed to drain older tickets");

                if inject_young {
                    let queued_young = queued.iter().filter(|t| t.seq >= 10_000).count();
                    for _ in queued_young..3 {
                        let yseq = next_young_seq;
                        next_young_seq += 1;
                        let yres = match rng.range(3) {
                            0 => "gpu0",
                            1 => "build",
                            _ => "sparks",
                        };
                        let max_run = if young_bounded && rng.range(4) != 0 {
                            Some([150u64, 300, 600, 1200][rng.range(4)])
                        } else {
                            None
                        };
                        let dur = max_run.map(|m| m as f64 + 85.0).unwrap_or(4000.0);
                        let yjob = SimJob {
                            seq: yseq,
                            resources: vec![yres.into()],
                            exclusive: false,
                            is_gate: false,
                            duration: dur,
                            max_run,
                            stop_grace: 80,
                        };
                        let mut ticket = make_ticket(
                            yseq,
                            &[yres],
                            false,
                            "queued",
                            "young",
                            max_run.map(|m| m as i64),
                            80,
                            None,
                        );
                        ticket.no_backfill = policy_rng.range(2) == 0;
                        queued.push(ticket);
                        meta.insert(yseq, yjob);
                    }
                }

                loop {
                    let mut order: Vec<i64> = queued.iter().map(|t| t.seq).collect();
                    if poll_older_first {
                        order.sort();
                    } else {
                        order.sort_by_key(|&s| if s >= 10_000 { (0, s) } else { (1, s) });
                    }
                    let mut granted_any = false;
                    for cand_seq in order {
                        let Some(job) = meta.get(&cand_seq).cloned() else {
                            continue;
                        };
                        let no_backfill = queued.iter().find(|t| t.seq == cand_seq).unwrap().no_backfill;
                        if let Some((chosen, bf, rel_by)) = evaluate_grant_eligibility_at(
                            ws,
                            cand_seq,
                            &job.resources,
                            job.exclusive,
                            job.is_gate,
                            job.max_run,
                            no_backfill,
                            job.stop_grace,
                            &HashSet::new(),
                            &held,
                            &queued,
                            &allocs,
                            now,
                        ) {
                            queued.retain(|t| t.seq != cand_seq);
                            let res_refs: Vec<&str> =
                                job.resources.iter().map(String::as_str).collect();
                            let mut ht = make_ticket(
                                cand_seq,
                                &res_refs,
                                job.exclusive,
                                "held",
                                if cand_seq >= 10_000 { "young" } else { "older" },
                                job.max_run.map(|m| m as i64),
                                job.stop_grace as i64,
                                rel_by,
                            );
                            ht.is_gate = job.is_gate;
                            ht.no_backfill = no_backfill;
                            ht.backfilled_ahead_of = bf;
                            let end_t = rel_by.unwrap_or(now + job.duration);
                            held.push(ht);
                            held_end.insert(cand_seq, end_t);
                            allocs.insert(cand_seq, chosen.into_iter().collect());
                            if older_seqs.contains(&cand_seq) {
                                start_times.insert(cand_seq, now);
                            }
                            granted_any = true;
                            break;
                        }
                    }
                    if !granted_any {
                        break;
                    }
                }

                if older_seqs.iter().all(|s| start_times.contains_key(s)) {
                    break;
                }

                let next_t = held_end.values().copied().fold(f64::INFINITY, f64::min);
                assert!(next_t.is_finite(), "deadlock in simulation");
                now = next_t;
                let finished: Vec<i64> = held_end
                    .iter()
                    .filter(|&(_, &end_t)| end_t <= now + 1e-6)
                    .map(|(&s, _)| s)
                    .collect();
                for s in finished {
                    held.retain(|t| t.seq != s);
                    held_end.remove(&s);
                    allocs.remove(&s);
                }
            }

            start_times
        }

        let (_tmp, ws) = make_swarm876_workspace();
        let combos: &[&[&str]] = &[
            &["gpu0"],
            &["gpu1"],
            &["gpu0", "gpu1"],
            &["sparks", "gpu0"],
            &["sparks", "gpu0", "gpu1"],
            &["sparks", "rhea"],
            &["rhea"],
            &["gpu0", "rhea"],
            &["build"],
            &["export-mem"],
            &["build", "export-mem"],
            &["build", "gpu0"],
            &["export-mem", "cpu-gate"],
        ];

        for poll_older_first in [false, true] {
            let mut rng = Rng(0x1123_4160_0000_0001u64);
            let mut total_older = 0usize;
            let mut delayed_count = 0usize;
            let mut delayed_head_count = 0usize;
            for _trial in 0..2_000usize {
                let n_init = 2 + rng.range(4);
                let mut init_held = Vec::with_capacity(n_init);
                for i in 0..n_init {
                    let res: Vec<String> = combos[rng.range(combos.len())]
                        .iter()
                        .map(|s| (*s).to_string())
                        .collect();
                    let dur = [200.0, 600.0, 1200.0, 2400.0, 3600.0][rng.range(5)];
                    let max_run = if rng.range(2) == 0 {
                        Some(dur as u64)
                    } else {
                        None
                    };
                    init_held.push((
                        SimJob {
                            seq: (i + 1) as i64,
                            resources: res,
                            exclusive: false,
                            is_gate: false,
                            duration: dur,
                            max_run,
                            stop_grace: 80,
                        },
                        dur,
                    ));
                }

                let n_older = 3 + rng.range(5);
                let mut older = Vec::with_capacity(n_older);
                for i in 0..n_older {
                    let res: Vec<String> = combos[rng.range(combos.len())]
                        .iter()
                        .map(|s| (*s).to_string())
                        .collect();
                    let dur = [200.0, 400.0, 900.0, 1800.0][rng.range(4)];
                    let max_run = if rng.range(2) == 0 {
                        Some(dur as u64)
                    } else {
                        None
                    };
                    older.push(SimJob {
                        seq: (100 + i) as i64,
                        resources: res,
                        exclusive: rng.range(16) == 0,
                        is_gate: rng.range(12) == 0,
                        duration: dur,
                        max_run,
                        stop_grace: 80,
                    });
                }

                let seed = rng.next_u64();
                let base = simulate(&ws, &init_held, &older, false, true, seed, poll_older_first);
                let with_young =
                    simulate(&ws, &init_held, &older, true, true, seed, poll_older_first);

                for (idx, job) in older.iter().enumerate() {
                    total_older += 1;
                    let d = with_young[&job.seq] - base[&job.seq];
                    if d > 1e-6 {
                        delayed_count += 1;
                        if idx == 0 {
                            delayed_head_count += 1;
                        }
                    }
                }
            }
            assert!(total_older >= 9_000);
            assert_eq!(
                delayed_head_count, 0,
                "poll_older_first={poll_older_first}: FIFO head must NEVER be delayed"
            );
            assert!(
                delayed_count * 1000 < total_older,
                "poll_older_first={poll_older_first}: unexpected speculative-backfill delay rate {delayed_count}/{total_older}"
            );
            if poll_older_first {
                assert_eq!(
                    delayed_count, 0,
                    "with older-first polling on these 2,000 trials, dropping Rule A yields zero delays"
                );
            }
        }
    }

    fn try_compete_for_lock(ws: &Workspace, conn: &mut Connection, lock: &str) -> bool {
        let contender = SleepChildGuard::spawn();
        conn.execute(
            "INSERT INTO resource_tickets (
                resources_json, exclusive, is_gate, state, pid, pid_start_ticks,
                owner, command, created_at
             ) VALUES (?1, 0, 0, 'queued', ?2, ?3, 'contender', 'compete', ?4)",
            params![
                serde_json::to_string(&[lock]).unwrap(),
                contender.pid,
                contender.ticks,
                now_iso()
            ],
        )
        .unwrap();
        let seq = conn.last_insert_rowid();
        let (grant, orphaned_fences) = try_grant_ticket(
            ws,
            conn,
            seq,
            &[lock.to_string()],
            false,
            false,
            None,
            false,
            5,
            &HashSet::new(),
            None,
            None,
        )
        .unwrap();
        emit_orphaned_teardown_fence_alerts(ws, conn, &orphaned_fences);
        let granted = grant.is_some();
        let _ = release_ticket(conn, seq);
        granted
    }

    #[test]
    fn test_maxrun_exec_holds_lease_during_slow_child_and_grandchild_teardown() {
        let (_tmp, ws) = make_swarm626_workspace();
        let mut conn = crate::db::open_workspace_db(&ws).unwrap();
        let work = _tmp.path().join("slow-gc");
        std::fs::create_dir_all(&work).unwrap();
        let ready = work.join("ready");
        let gc_term = work.join("gc_term");
        let gc_done = work.join("gc_done");
        let gc_pid_file = work.join("gc_pid");

        // Direct child traps SIGTERM and exits immediately, while its grandchild in the same
        // process group traps SIGTERM and takes ~2.2s to finish tearing down.
        let script = format!(
            r#"
set -u
(
  trap 'echo term > {gc_term}; sleep 2.2; echo done > {gc_done}; exit 0' TERM
  echo $$ > {gc_pid_file}
  while true; do sleep 0.05; done
) &
GC_PID=$!
trap 'exit 143' TERM
while [ ! -f {gc_pid_file} ]; do sleep 0.02; done
echo ready > {ready}
wait "$GC_PID"
"#,
            gc_term = crate::tmux::shell_quote(&gc_term.display().to_string()),
            gc_done = crate::tmux::shell_quote(&gc_done.display().to_string()),
            gc_pid_file = crate::tmux::shell_quote(&gc_pid_file.display().to_string()),
            ready = crate::tmux::shell_quote(&ready.display().to_string()),
        );

        let ws_watch = ws.clone();
        let gc_term_w = gc_term.clone();
        let gc_done_w = gc_done.clone();
        let watcher = thread::spawn(move || {
            let mut wconn = crate::db::open_workspace_db(&ws_watch).unwrap();
            let dl = Instant::now() + Duration::from_secs(10);
            while !gc_term_w.is_file() {
                assert!(Instant::now() < dl, "timed out waiting for grandchild SIGTERM");
                thread::sleep(Duration::from_millis(50));
            }
            // Wait long enough for the direct child to have exited, while grandchild still sleeps.
            thread::sleep(Duration::from_millis(600));
            assert!(
                !gc_done_w.is_file(),
                "grandchild should still be tearing down at +0.6s"
            );
            let st1 = resource_status(&ws_watch, &mut wconn).unwrap();
            let g1 = st1.resources.iter().find(|r| r.name == "gpu1").unwrap();
            assert_eq!(
                g1.held_slots, 1,
                "gpu1 lease MUST stay held while grandchild in process group is still stopping"
            );
            assert!(
                !try_compete_for_lock(&ws_watch, &mut wconn, "gpu1"),
                "competing waiter MUST NOT acquire gpu1 during grandchild teardown"
            );
            thread::sleep(Duration::from_millis(700));
            assert!(
                !gc_done_w.is_file(),
                "grandchild should still be tearing down at +1.3s"
            );
            assert!(
                !try_compete_for_lock(&ws_watch, &mut wconn, "gpu1"),
                "competing waiter MUST STILL be blocked at +1.3s"
            );
        });

        let sig_flag = AtomicI32::new(0);
        let verified = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let verified_cl = verified.clone();
        let code = exec_with_locks_with_teardown(
            &ws,
            &mut conn,
            ExecOptions {
                locks: vec!["gpu1".into()],
                prefer: None,
                pool_allow: Vec::new(),
                exclusive: false,
                wait_secs: 5,
                wait_deadline: None,
                max_run_secs: Some(1),
                no_backfill: false,
                stop_grace_secs: 8,
                is_gate: false,
                preflight: None,
                preflight_at_grant: false,
                preflight_timeout_secs: 10,
                owner: "agy",
                task: Some("item824-slow-gc"),
                branch: None,
                sha: None,
                nice: None,
                wait_fenced: false,
                allow_drained: false,
                command: vec!["bash".into(), "-c".into(), script],
            },
            &sig_flag,
            Duration::from_secs(5),
            Duration::from_secs(5),
            |_ws, _conn, ctx| {
                assert!(ctx.overran);
                assert!(!ctx.escalated_sigkill);
                assert!(
                    gc_done.is_file(),
                    "verifier must only run after grandchild teardown completed"
                );
                verified_cl.store(true, Ordering::SeqCst);
                Ok(())
            },
        )
        .unwrap();

        watcher.join().unwrap();
        assert_eq!(code, EXIT_MAX_RUN_OVERRAN);
        assert!(verified.load(Ordering::SeqCst));
        assert!(gc_done.is_file(), "grandchild must have finished before release");
        let gc_pid: i64 = std::fs::read_to_string(&gc_pid_file)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert!(!is_process_alive(gc_pid, 0), "grandchild PID {gc_pid} must be gone");
        assert!(
            try_compete_for_lock(&ws, &mut conn, "gpu1"),
            "gpu1 must be acquirable once grandchild exited and teardown confirmed"
        );
    }

    #[test]
    fn test_maxrun_exec_sigkill_escalation_waits_for_group_death_before_release() {
        let (_tmp, ws) = make_swarm626_workspace();
        let mut conn = crate::db::open_workspace_db(&ws).unwrap();
        let work = _tmp.path().join("sigkill-gc");
        std::fs::create_dir_all(&work).unwrap();
        let gc_pid_file = work.join("gc_pid");
        let ready = work.join("ready");

        // Both child and grandchild ignore SIGTERM (`trap '' TERM`), requiring SIGKILL escalation.
        let script = format!(
            r#"
trap '' TERM
(
  trap '' TERM
  echo $$ > {gc_pid_file}
  exec sleep 60
) &
while [ ! -f {gc_pid_file} ]; do sleep 0.02; done
echo ready > {ready}
sleep 60
"#,
            gc_pid_file = crate::tmux::shell_quote(&gc_pid_file.display().to_string()),
            ready = crate::tmux::shell_quote(&ready.display().to_string()),
        );

        let ws_watch = ws.clone();
        let ready_w = ready.clone();
        let watcher = thread::spawn(move || {
            let mut wconn = crate::db::open_workspace_db(&ws_watch).unwrap();
            let dl = Instant::now() + Duration::from_secs(5);
            while !ready_w.is_file() {
                assert!(Instant::now() < dl, "timed out waiting for ready marker");
                thread::sleep(Duration::from_millis(25));
            }
            // Wait into the stop-grace window (max_run=1s, stop_grace=1s -> check at +1.4s).
            thread::sleep(Duration::from_millis(1400));
            assert!(
                !try_compete_for_lock(&ws_watch, &mut wconn, "gpu1"),
                "gpu1 must remain held during SIGTERM stop-grace before SIGKILL"
            );
        });

        let sig_flag = AtomicI32::new(0);
        let saw_sigkill = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let saw_sigkill_cl = saw_sigkill.clone();
        let code = exec_with_locks_with_teardown(
            &ws,
            &mut conn,
            ExecOptions {
                locks: vec!["gpu1".into()],
                prefer: None,
                pool_allow: Vec::new(),
                exclusive: false,
                wait_secs: 5,
                wait_deadline: None,
                max_run_secs: Some(1),
                no_backfill: false,
                stop_grace_secs: 1,
                is_gate: false,
                preflight: None,
                preflight_at_grant: false,
                preflight_timeout_secs: 10,
                owner: "agy",
                task: Some("item824-sigkill"),
                branch: None,
                sha: None,
                nice: None,
                wait_fenced: false,
                allow_drained: false,
                command: vec!["bash".into(), "-c".into(), script],
            },
            &sig_flag,
            Duration::from_secs(5),
            Duration::from_secs(5),
            |_ws, _conn, ctx| {
                assert!(ctx.overran);
                assert!(ctx.escalated_sigkill);
                saw_sigkill_cl.store(true, Ordering::SeqCst);
                Ok(())
            },
        )
        .unwrap();

        watcher.join().unwrap();
        assert_eq!(code, EXIT_MAX_RUN_OVERRAN);
        assert!(saw_sigkill.load(Ordering::SeqCst));
        let gc_pid: i64 = std::fs::read_to_string(&gc_pid_file)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert!(
            !is_process_alive(gc_pid, 0),
            "grandchild PID {gc_pid} ignoring SIGTERM must be killed by SIGKILL before release"
        );
        assert!(
            try_compete_for_lock(&ws, &mut conn, "gpu1"),
            "gpu1 must be released cleanly once SIGKILL confirmed process group gone"
        );
    }

    #[test]
    fn test_maxrun_exec_fences_ticket_and_alerts_when_teardown_unconfirmed() {
        let (_tmp, ws) = make_swarm626_workspace();
        let mut conn = crate::db::open_workspace_db(&ws).unwrap();

        let sig_flag = AtomicI32::new(0);
        let code = exec_with_locks_with_teardown(
            &ws,
            &mut conn,
            ExecOptions {
                locks: vec!["gpu1".into()],
                prefer: None,
                pool_allow: Vec::new(),
                exclusive: false,
                wait_secs: 5,
                wait_deadline: None,
                max_run_secs: Some(1),
                no_backfill: false,
                stop_grace_secs: 1,
                is_gate: false,
                preflight: None,
                preflight_at_grant: false,
                preflight_timeout_secs: 10,
                owner: "agy",
                task: Some("item824-fence-fail"),
                branch: None,
                sha: None,
                nice: None,
                wait_fenced: false,
                allow_drained: false,
                command: vec!["sleep".into(), "30".into()],
            },
            &sig_flag,
            Duration::from_secs(5),
            Duration::from_secs(5),
            |_ws, _conn, ctx| {
                assert!(ctx.overran);
                Err("container 'cuteafd-coordinator-e812' still running on gpu1".to_string())
            },
        )
        .unwrap();
        assert_eq!(code, EXIT_MAX_RUN_OVERRAN);

        // Ticket must stay held & fenced with release_by_epoch = NULL and allocations intact.
        let (seq, state, fence_reason, rel_by): (i64, String, Option<String>, Option<f64>) = conn
            .query_row(
                "SELECT seq, state, fence_reason, release_by_epoch FROM resource_tickets ORDER BY seq DESC LIMIT 1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .unwrap();
        assert_eq!(state, "held");
        assert!(
            fence_reason
                .as_deref()
                .is_some_and(|r| r.contains("cuteafd-coordinator-e812")),
            "unexpected fence_reason: {fence_reason:?}"
        );
        assert_eq!(rel_by, None);

        // Even after simulating owner process exit, reap_dead_tickets MUST NOT reap a fenced ticket!
        conn.execute(
            "UPDATE resource_tickets SET pid = 99999999, pid_start_ticks = 1 WHERE seq = ?1",
            params![seq],
        )
        .unwrap();
        assert_eq!(reap_dead_tickets(&ws, &mut conn).unwrap(), 0);
        assert!(
            !try_compete_for_lock(&ws, &mut conn, "gpu1"),
            "fenced gpu1 ticket must block competing waiter"
        );
        // Lock-scope isolation: unrelated gpu0 must still be acquirable!
        assert!(
            try_compete_for_lock(&ws, &mut conn, "gpu0"),
            "fencing gpu1 must never block unrelated gpu0"
        );

        // Alert event + high-priority system alert mail must be recorded.
        let event_count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM events WHERE kind = 'resource.cleanup_pending' AND actor = 'system'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(event_count, 1);

        let (from_peer, kind, priority, body): (String, String, String, String) = conn
            .query_row(
                "SELECT from_peer, kind, priority, body FROM messages ORDER BY id DESC LIMIT 1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .unwrap();
        assert_eq!(from_peer, crate::mail::SYSTEM_SENDER);
        assert_eq!(kind, "alert");
        assert_eq!(priority, "high");
        assert!(body.contains("cuteafd-coordinator-e812"), "{body}");
        assert!(
            body.contains(&format!("peerswarm resource release {seq} --force")),
            "{body}"
        );

        // Manual release requires --force, then clears fence cleanly.
        assert!(manual_release(&mut conn, seq, false).is_err());
        manual_release(&mut conn, seq, true).unwrap();
        assert!(
            try_compete_for_lock(&ws, &mut conn, "gpu1"),
            "gpu1 must be free after forced manual release"
        );
    }

    #[test]
    fn test_maxrun_hold_waits_for_caller_grace_and_fences_on_unreleased_or_failed_verify() {
        let (_tmp, ws) = make_swarm626_workspace();
        let mut conn = crate::db::open_workspace_db(&ws).unwrap();

        // Part A: cooperative caller (like wip-cards.py / #16732) takes ~2s past --max-run 1
        // before sending SIGTERM. Lease MUST remain held across those 2s and release once done.
        let sig_a = std::sync::Arc::new(AtomicI32::new(0));
        let sig_a_w = sig_a.clone();
        let ws_w = ws.clone();
        let ready_a = _tmp.path().join("hold-a.json");
        let ready_a_w = ready_a.clone();
        let watcher_a = thread::spawn(move || {
            let mut wconn = crate::db::open_workspace_db(&ws_w).unwrap();
            let dl = Instant::now() + Duration::from_secs(5);
            while !ready_a_w.is_file() {
                assert!(Instant::now() < dl);
                thread::sleep(Duration::from_millis(25));
            }
            // Wait past --max-run 1 (to +1.8s), well inside --stop-grace 6.
            thread::sleep(Duration::from_millis(1800));
            assert!(
                !try_compete_for_lock(&ws_w, &mut wconn, "gpu1"),
                "hold_locks MUST NOT release gpu1 at max_run before caller finishes stop_grace teardown"
            );
            thread::sleep(Duration::from_millis(400));
            sig_a_w.store(libc::SIGTERM, Ordering::SeqCst);
        });

        let code_a = hold_locks_with_teardown(
            &ws,
            &mut conn,
            HoldOptions {
                locks: vec!["gpu1".into()],
                pool: None,
                prefer: None,
                pool_allow: Vec::new(),
                fallback: Vec::new(),
                probe_ssh: false,
                exclusive: false,
                wait_secs: 5,
                wait_deadline: None,
                max_run_secs: Some(1),
                stop_grace_secs: 6,
                is_gate: false,
                ready_file: Some(&ready_a),
                container: None,
                owner: "agy",
                task: Some("item824-hold-coop"),
                branch: None,
                sha: None,
                wait_fenced: false,
                allow_drained: false,
            },
            &sig_a,
            Duration::from_secs(5),
            Duration::from_secs(5),
            |_ws, _conn, ctx| {
                assert!(ctx.overran);
                assert!(!ctx.escalated_sigkill);
                Ok(())
            },
        )
        .unwrap();
        watcher_a.join().unwrap();
        assert_eq!(code_a, EXIT_MAX_RUN_OVERRAN);
        assert!(
            try_compete_for_lock(&ws, &mut conn, "gpu1"),
            "gpu1 must be free after cooperative caller signaled and verifier succeeded"
        );

        // Part B: uncooperative caller NEVER signals during --stop-grace 1 -> MUST FENCE + ALERT!
        let sig_b = AtomicI32::new(0);
        let code_b = hold_locks_with_teardown(
            &ws,
            &mut conn,
            HoldOptions {
                locks: vec!["gpu1".into()],
                pool: None,
                prefer: None,
                pool_allow: Vec::new(),
                fallback: Vec::new(),
                probe_ssh: false,
                exclusive: false,
                wait_secs: 5,
                wait_deadline: None,
                max_run_secs: Some(1),
                stop_grace_secs: 1,
                is_gate: false,
                ready_file: None,
                container: None,
                owner: "agy",
                task: Some("item824-hold-hung"),
                branch: None,
                sha: None,
                wait_fenced: false,
                allow_drained: false,
            },
            &sig_b,
            Duration::from_secs(5),
            Duration::from_secs(5),
            |_ws, _conn, ctx| {
                assert!(ctx.overran);
                assert!(ctx.escalated_sigkill);
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(code_b, EXIT_MAX_RUN_OVERRAN);
        let (seq_b, state_b, reason_b): (i64, String, Option<String>) = conn
            .query_row(
                "SELECT seq, state, fence_reason FROM resource_tickets ORDER BY seq DESC LIMIT 1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(state_b, "held");
        assert!(
            reason_b
                .as_deref()
                .is_some_and(|r| r.contains("without releasing")),
            "expected caller-did-not-release fence reason, got: {reason_b:?}"
        );
        assert!(!try_compete_for_lock(&ws, &mut conn, "gpu1"));
        manual_release(&mut conn, seq_b, true).unwrap();
        assert!(try_compete_for_lock(&ws, &mut conn, "gpu1"));

        // Part C: cooperative caller signals during grace, but container/GPU verifier fails -> FENCE!
        let sig_c = std::sync::Arc::new(AtomicI32::new(0));
        let sig_c_w = sig_c.clone();
        let ready_c = _tmp.path().join("hold-c.json");
        let ready_c_w = ready_c.clone();
        let watcher_c = thread::spawn(move || {
            let dl = Instant::now() + Duration::from_secs(5);
            while !ready_c_w.is_file() {
                assert!(Instant::now() < dl);
                thread::sleep(Duration::from_millis(25));
            }
            thread::sleep(Duration::from_millis(1200));
            sig_c_w.store(libc::SIGTERM, Ordering::SeqCst);
        });
        let code_c = hold_locks_with_teardown(
            &ws,
            &mut conn,
            HoldOptions {
                locks: vec!["gpu1".into()],
                pool: None,
                prefer: None,
                pool_allow: Vec::new(),
                fallback: Vec::new(),
                probe_ssh: false,
                exclusive: false,
                wait_secs: 5,
                wait_deadline: None,
                max_run_secs: Some(1),
                stop_grace_secs: 5,
                is_gate: false,
                ready_file: Some(&ready_c),
                container: None,
                owner: "agy",
                task: Some("item824-hold-verify-fail"),
                branch: None,
                sha: None,
                wait_fenced: false,
                allow_drained: false,
            },
            &sig_c,
            Duration::from_secs(5),
            Duration::from_secs(5),
            |_ws, _conn, _ctx| Err("locked GPU [1] still has active compute process pid 4242".into()),
        )
        .unwrap();
        watcher_c.join().unwrap();
        assert_eq!(code_c, EXIT_MAX_RUN_OVERRAN);
        let (seq_c, state_c, reason_c): (i64, String, Option<String>) = conn
            .query_row(
                "SELECT seq, state, fence_reason FROM resource_tickets ORDER BY seq DESC LIMIT 1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(state_c, "held");
        assert!(reason_c.as_deref().is_some_and(|r| r.contains("pid 4242")));
        assert!(!try_compete_for_lock(&ws, &mut conn, "gpu1"));
        manual_release(&mut conn, seq_c, true).unwrap();
    }

    #[test]
    fn test_gpu_isolation_parsers_and_container_safety_guards() {
        let (_tmp, ws) = make_swarm626_workspace();

        // owned_local_gpu_indices must ONLY pick allocated local capacity-1 gpu<N> locks.
        let mut slots_g1 = BTreeMap::new();
        slots_g1.insert("gpu1".to_string(), vec![0]);
        slots_g1.insert("sparks".to_string(), vec![0]);
        slots_g1.insert("kakapo".to_string(), vec![0]);
        assert_eq!(owned_local_gpu_indices(&ws, &slots_g1), vec![1]);
        assert_eq!(owned_local_gpu_indices(&ws, &BTreeMap::new()), Vec::<u32>::new());

        // Parse nvidia-smi GPU UUID map & compute apps.
        let gpu_map = parse_nvidia_smi_gpu_uuids(
            "0, GPU-fe5b6dd0-a77c-c8fb-6360-e1b9d9918ac0\n1, GPU-95f8f212-9131-df99-fd53-7535965197d7\n",
        )
        .unwrap();
        assert_eq!(gpu_map.get(&0).map(String::as_str), Some("GPU-fe5b6dd0-a77c-c8fb-6360-e1b9d9918ac0"));
        assert_eq!(gpu_map.get(&1).map(String::as_str), Some("GPU-95f8f212-9131-df99-fd53-7535965197d7"));
        assert!(parse_nvidia_smi_gpu_uuids("0, [N/A]\n").is_err());

        let apps = parse_nvidia_smi_compute_apps(
            "GPU-fe5b6dd0-a77c-c8fb-6360-e1b9d9918ac0, 1678235, 97062\n",
        )
        .unwrap();
        assert_eq!(apps.len(), 1);
        assert_eq!(apps[0].pid, 1678235);
        assert_eq!(apps[0].used_mib, Some(97062));
        assert!(parse_nvidia_smi_compute_apps("").unwrap().is_empty());

        // Container safety guard: gpu1-only lease MUST protect gpu0 containers, WIP build-caches,
        // auto-restarting containers, and --gpus all containers, while allowing gpu1-only serving containers.
        let unowned_idx: HashSet<u32> = [0].into_iter().collect();
        let unowned_uuid: HashSet<String> = ["GPU-fe5b6dd0-a77c-c8fb-6360-e1b9d9918ac0".into()]
            .into_iter()
            .collect();

        // Allowed: serving container strictly on owned GPU 1 with restart=no.
        assert!(container_safe_to_stop_for_gpus(
            "/cuteafd-coordinator-e812r",
            "no",
            "",
            r#"[{"Driver":"cdi","Count":0,"DeviceIDs":["nvidia.com/gpu=GPU-95f8f212-9131-df99-fd53-7535965197d7"]}]"#,
            &unowned_idx,
            &unowned_uuid,
        ));
        // Refused: persistent WIP build-cache container (both label and name guard).
        assert!(!container_safe_to_stop_for_gpus(
            "/cuteafd-coordinator-wip-claude804",
            "no",
            "",
            r#"[{"Driver":"cdi","Count":0,"DeviceIDs":["nvidia.com/gpu=GPU-95f8f212-9131-df99-fd53-7535965197d7"]}]"#,
            &unowned_idx,
            &unowned_uuid,
        ));
        assert!(!container_safe_to_stop_for_gpus(
            "/custom-build-box",
            "no",
            "on:a12f7fb43b0c6859",
            r#"[{"Driver":"cdi","Count":0,"DeviceIDs":["nvidia.com/gpu=GPU-95f8f212-9131-df99-fd53-7535965197d7"]}]"#,
            &unowned_idx,
            &unowned_uuid,
        ));
        // Refused: container on unowned GPU 0 or attaching both GPUs or --gpus all.
        assert!(!container_safe_to_stop_for_gpus(
            "/cuteafd-coordinator-other",
            "no",
            "",
            r#"[{"Driver":"cdi","Count":0,"DeviceIDs":["nvidia.com/gpu=GPU-fe5b6dd0-a77c-c8fb-6360-e1b9d9918ac0"]}]"#,
            &unowned_idx,
            &unowned_uuid,
        ));
        assert!(!container_safe_to_stop_for_gpus(
            "/cuteafd-coordinator-tp2",
            "no",
            "",
            r#"[{"Driver":"cdi","Count":0,"DeviceIDs":["nvidia.com/gpu=GPU-95f8f212-9131-df99-fd53-7535965197d7","nvidia.com/gpu=0"]}]"#,
            &unowned_idx,
            &unowned_uuid,
        ));
        assert!(!container_safe_to_stop_for_gpus(
            "/cuteafd-coordinator-all",
            "no",
            "",
            r#"[{"Driver":"nvidia","Count":-1,"DeviceIDs":null}]"#,
            &unowned_idx,
            &unowned_uuid,
        ));
        // Refused: restart=always service container.
        assert!(!container_safe_to_stop_for_gpus(
            "/some-service",
            "always",
            "",
            r#"[{"Driver":"cdi","Count":0,"DeviceIDs":["nvidia.com/gpu=GPU-95f8f212-9131-df99-fd53-7535965197d7"]}]"#,
            &unowned_idx,
            &unowned_uuid,
        ));
    }

    fn write_mock_script(path: &Path, content: &str) {
        use std::os::unix::fs::PermissionsExt;
        std::fs::write(path, content).unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    fn insert_held_ticket_for_test(
        conn: &Connection,
        lock: &str,
        pid: i64,
        ticks: i64,
        max_run_secs: Option<u64>,
        job_id: Option<i64>,
    ) -> i64 {
        let release_by = max_run_secs.map(|s| 1_900_000_000.0 + s as f64);
        conn.execute(
            "INSERT INTO resource_tickets (
                resources_json, exclusive, is_gate, state, pid, pid_start_ticks,
                owner, command, max_run_secs, release_by_epoch, job_id, created_at, granted_at
             ) VALUES (?1, 0, 0, 'held', ?2, ?3, 'agy', 'test-cmd', ?4, ?5, ?6, ?7, ?7)",
            params![
                serde_json::to_string(&[lock]).unwrap(),
                pid,
                ticks,
                max_run_secs.map(|s| s as i64),
                release_by,
                job_id,
                now_iso()
            ],
        )
        .unwrap();
        let seq = conn.last_insert_rowid();
        conn.execute(
            "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (?1, ?2, 0)",
            params![seq, lock],
        )
        .unwrap();
        seq
    }

    #[test]
    fn test_r2_i1_teardown_rechecks_ownership_and_never_stops_next_owner_container() {
        let (_tmp, ws) = make_swarm626_workspace();
        let mut conn = crate::db::open_workspace_db(&ws).unwrap();
        let ws_id = crate::ephemeral::workspace_id(&ws);
        let gen = "0123456789abcdef0123456789abcdef";
        let unit = format!("job88-r1-{gen}.service");
        let job_ident = (88i64, unit.clone(), gen.to_string());

        let mock_dir = _tmp.path().join("mock-bin-i1");
        let state_dir = _tmp.path().join("mock-state-i1");
        let proc_root = _tmp.path().join("mock-proc-i1");
        std::fs::create_dir_all(&mock_dir).unwrap();
        std::fs::create_dir_all(&state_dir).unwrap();
        std::fs::create_dir_all(proc_root.join("55550")).unwrap();
        std::fs::create_dir_all(proc_root.join("55551")).unwrap();

        let cid_gpu0 = "0".repeat(64);
        let cid_gpu1 = "1".repeat(64);
        std::fs::write(
            proc_root.join("55550/cgroup"),
            format!("0::/system.slice/docker-{cid_gpu0}.scope\n"),
        )
        .unwrap();
        std::fs::write(
            proc_root.join("55551/cgroup"),
            format!("0::/system.slice/docker-{cid_gpu1}.scope\n"),
        )
        .unwrap();

        let stop_log = state_dir.join("docker_stop.log");
        let nvsmi_log = state_dir.join("nvsmi.log");
        let pause_gate = state_dir.join("pause_inspect");
        let entered_marker = state_dir.join("inspect_entered");
        let release_done = state_dir.join("release_done");

        write_mock_script(
            &mock_dir.join("nvidia-smi"),
            &format!(
                r#"#!/usr/bin/env bash
set -eu
echo "$*" >> {nvsmi_log}
case "${{1:-}}" in
  --query-gpu=*)
    echo "0, GPU-00000000-0000-0000-0000-000000000000"
    echo "1, GPU-11111111-1111-1111-1111-111111111111"
    ;;
  --query-compute-apps=*)
    echo "GPU-00000000-0000-0000-0000-000000000000, 55550, 20000"
    if [ ! -f {state_dir}/stopped_{cid_gpu1} ]; then
      echo "GPU-11111111-1111-1111-1111-111111111111, 55551, 45000"
    fi
    ;;
  *) exit 1 ;;
esac
"#,
                nvsmi_log = crate::tmux::shell_quote(&nvsmi_log.display().to_string()),
                state_dir = crate::tmux::shell_quote(&state_dir.display().to_string()),
                cid_gpu1 = cid_gpu1,
            ),
        );

        write_mock_script(
            &mock_dir.join("docker"),
            &format!(
                r#"#!/usr/bin/env bash
set -eu
if [ "${{1:-}}" = "--host" ]; then
  shift 2
fi
sub="${{1:-}}"
shift || true
case "$sub" in
  ps)
    if [ ! -f {state_dir}/stopped_{cid_gpu1} ]; then
      echo "{cid_gpu1}|"
    fi
    ;;
  inspect)
    fmt=""
    target=""
    while [ $# -gt 0 ]; do
      case "$1" in
        --format) fmt="$2"; shift 2 ;;
        --type) shift 2 ;;
        *) target="$1"; shift ;;
      esac
    done
    if [ -f {pause_gate} ]; then
      touch {entered_marker}
      for _ in $(seq 1 100); do
        [ -f {release_done} ] && break
        sleep 0.02
      done
    fi
    case "$fmt" in
      *io.peerswarm.managed*)
        echo "{cid_gpu1}|ephemeral-job|{ws_id}|88|{unit}|{gen}||no|true"
        ;;
      *DeviceRequests*)
        echo '/next-owner-serve|no||[{{"Driver":"cdi","Count":0,"DeviceIDs":["nvidia.com/gpu=GPU-11111111-1111-1111-1111-111111111111"]}}]'
        ;;
      *)
        echo "true"
        ;;
    esac
    ;;
  stop)
    target=""
    for arg in "$@"; do
      target="$arg"
    done
    echo "$target" >> {stop_log}
    touch "{state_dir}/stopped_$target"
    ;;
  *) exit 0 ;;
esac
"#,
                state_dir = crate::tmux::shell_quote(&state_dir.display().to_string()),
                cid_gpu1 = cid_gpu1,
                pause_gate = crate::tmux::shell_quote(&pause_gate.display().to_string()),
                entered_marker = crate::tmux::shell_quote(&entered_marker.display().to_string()),
                release_done = crate::tmux::shell_quote(&release_done.display().to_string()),
                ws_id = ws_id,
                unit = unit,
                gen = gen,
                stop_log = crate::tmux::shell_quote(&stop_log.display().to_string()),
            ),
        );

        let tools = TeardownTools::with_mock_dir(&mock_dir, proc_root);
        let my_pid = std::process::id() as i64;
        let my_ticks = crate::proc_util::read_proc_stat(my_pid)
            .map(|s| s.start_ticks)
            .unwrap_or(1);

        // Part 1 (N7): When we DO own gpu1, `stop_and_confirm_local_gpus_clear` stops our GPU1
        // container, confirms GPU1 clears, and NEVER touches unowned GPU0's container!
        let seq_happy = insert_held_ticket_for_test(&conn, "gpu1", my_pid, my_ticks, Some(60), None);
        let own_happy = TicketOwnership {
            conn: &conn,
            seq: seq_happy,
            expected_pid: my_pid,
        };
        stop_and_confirm_local_gpus_clear(
            &[1],
            Instant::now() + Duration::from_secs(5),
            own_happy,
            &tools,
        )
        .unwrap();
        let stopped_happy = std::fs::read_to_string(&stop_log).unwrap();
        assert_eq!(stopped_happy.trim(), cid_gpu1);
        assert!(!stopped_happy.contains(&cid_gpu0));
        manual_release(&mut conn, seq_happy, true).unwrap();

        // Reset mock state logs.
        let _ = std::fs::remove_file(&stop_log);
        let _ = std::fs::remove_file(&nvsmi_log);
        let _ = std::fs::remove_file(state_dir.join(format!("stopped_{cid_gpu1}")));

        // Part 2 (I1): Operator runs `release <seq_old> --force` BEFORE verification; next owner
        // acquires gpu1. Old supervisor MUST exit immediately without calling docker stop or nvidia-smi!
        let seq_old = insert_held_ticket_for_test(&conn, "gpu1", my_pid, my_ticks, Some(60), None);
        manual_release(&mut conn, seq_old, true).unwrap();
        let next_owner = SleepChildGuard::spawn();
        let seq_new = insert_held_ticket_for_test(
            &conn,
            "gpu1",
            next_owner.pid,
            next_owner.ticks,
            Some(60),
            None,
        );
        assert!(!ticket_still_held_by_pid(&conn, seq_old, my_pid).unwrap());
        assert!(ticket_still_held_by_pid(&conn, seq_new, next_owner.pid).unwrap());

        let own_old = TicketOwnership {
            conn: &conn,
            seq: seq_old,
            expected_pid: my_pid,
        };
        let mut slots_g1 = BTreeMap::new();
        slots_g1.insert("gpu1".to_string(), vec![0]);
        let res_g1 = vec!["gpu1".to_string()];
        let ctx_old = TeardownContext {
            ticket_seq: seq_old,
            owner_pid: my_pid,
            resources: &res_g1,
            allocated_slots: &slots_g1,
            container: Some("next-owner-serve"),
            container_binding: None,
            retired_containers: &[],
            has_pending_partial_release: false,
            pending_partial_drop_resources: &[],
            escalated_sigkill: false,
            overran: true,
            signaled: false,
            verify_deadline: Instant::now() + Duration::from_secs(5),
        };
        verify_and_stop_workload_teardown_with_tools(&ws, &conn, &ctx_old, &tools).unwrap();
        stop_and_confirm_local_gpus_clear(
            &[1],
            Instant::now() + Duration::from_secs(5),
            own_old,
            &tools,
        )
        .unwrap();
        stop_and_confirm_ephemeral_containers(
            &ws_id,
            Some(&job_ident),
            seq_old,
            Instant::now() + Duration::from_secs(5),
            true,
            own_old,
            &tools,
        )
        .unwrap();
        stop_and_confirm_container(
            "next-owner-serve",
            None,
            Some(&ws_id),
            Instant::now() + Duration::from_secs(5),
            Some(own_old),
            &tools,
        )
        .unwrap();
        assert!(
            !stop_log.exists(),
            "old supervisor MUST NEVER invoke docker stop after release --force"
        );
        assert!(
            !nvsmi_log.exists(),
            "old supervisor MUST exit before polling nvidia-smi after release --force"
        );
        assert!(ticket_still_held_by_pid(&conn, seq_new, next_owner.pid).unwrap());
        manual_release(&mut conn, seq_new, true).unwrap();

        // Part 3 (I1 mid-loop race on GPU teardown): operator runs `release --force` in the exact
        // window between `docker inspect` and `docker stop` inside `stop_and_confirm_local_gpus_clear`.
        let seq_mid_gpu =
            insert_held_ticket_for_test(&conn, "gpu1", my_pid, my_ticks, Some(60), None);
        std::fs::write(&pause_gate, "1").unwrap();
        let _ = std::fs::remove_file(&entered_marker);
        let _ = std::fs::remove_file(&release_done);
        let ws_w = ws.clone();
        let entered_w = entered_marker.clone();
        let release_done_w = release_done.clone();
        let releaser_gpu = thread::spawn(move || {
            let dl = Instant::now() + Duration::from_secs(5);
            while !entered_w.exists() {
                assert!(Instant::now() < dl, "timed out waiting for mock docker inspect");
                thread::sleep(Duration::from_millis(10));
            }
            let mut wconn = crate::db::open_workspace_db(&ws_w).unwrap();
            manual_release(&mut wconn, seq_mid_gpu, true).unwrap();
            std::fs::write(&release_done_w, "1").unwrap();
        });
        let own_mid_gpu = TicketOwnership {
            conn: &conn,
            seq: seq_mid_gpu,
            expected_pid: my_pid,
        };
        stop_and_confirm_local_gpus_clear(
            &[1],
            Instant::now() + Duration::from_secs(5),
            own_mid_gpu,
            &tools,
        )
        .unwrap();
        releaser_gpu.join().unwrap();
        assert!(
            !stop_log.exists(),
            "stop_and_confirm_local_gpus_clear MUST NOT call docker stop when release --force raced before stop"
        );

        // Part 4 (I1 mid-loop race on ephemeral container teardown): same race right before `docker stop`.
        let seq_mid_eph =
            insert_held_ticket_for_test(&conn, "gpu1", my_pid, my_ticks, Some(60), None);
        let _ = std::fs::remove_file(&entered_marker);
        let _ = std::fs::remove_file(&release_done);
        let ws_w2 = ws.clone();
        let entered_w2 = entered_marker.clone();
        let release_done_w2 = release_done.clone();
        let releaser_eph = thread::spawn(move || {
            let dl = Instant::now() + Duration::from_secs(5);
            while !entered_w2.exists() {
                assert!(Instant::now() < dl, "timed out waiting for mock ephemeral inspect");
                thread::sleep(Duration::from_millis(10));
            }
            let mut wconn = crate::db::open_workspace_db(&ws_w2).unwrap();
            manual_release(&mut wconn, seq_mid_eph, true).unwrap();
            std::fs::write(&release_done_w2, "1").unwrap();
        });
        let own_mid_eph = TicketOwnership {
            conn: &conn,
            seq: seq_mid_eph,
            expected_pid: my_pid,
        };
        stop_and_confirm_ephemeral_containers(
            &ws_id,
            Some(&job_ident),
            seq_mid_eph,
            Instant::now() + Duration::from_secs(5),
            true,
            own_mid_eph,
            &tools,
        )
        .unwrap();
        releaser_eph.join().unwrap();
        assert!(
            !stop_log.exists(),
            "stop_and_confirm_ephemeral_containers MUST NOT call docker stop when release --force raced before stop"
        );
    }

    #[test]
    fn test_r2_i2_ephemeral_container_teardown_respects_ticket_seq_label() {
        let (_tmp, ws) = make_swarm626_workspace();
        let mut conn = crate::db::open_workspace_db(&ws).unwrap();
        let ws_id = crate::ephemeral::workspace_id(&ws);
        let gen = "abcdef0123456789abcdef0123456789";
        let unit = format!("job77-r1-{gen}.service");
        let job_ident = (77i64, unit.clone(), gen.to_string());

        let my_pid = std::process::id() as i64;
        let my_ticks = crate::proc_util::read_proc_stat(my_pid)
            .map(|s| s.start_ticks)
            .unwrap_or(1);
        let seq_a = insert_held_ticket_for_test(&conn, "build", my_pid, my_ticks, Some(60), None);
        let seq_b = seq_a + 900;

        let cid_a = "a".repeat(64);
        let cid_b = "b".repeat(64);
        let cid_untagged = "c".repeat(64);

        let mock_dir = _tmp.path().join("mock-bin-i2");
        let state_dir = _tmp.path().join("mock-state-i2");
        std::fs::create_dir_all(&mock_dir).unwrap();
        std::fs::create_dir_all(&state_dir).unwrap();
        let stop_log = state_dir.join("stop.log");
        let mode_file = state_dir.join("mode");

        write_mock_script(
            &mock_dir.join("docker"),
            &format!(
                r#"#!/usr/bin/env bash
set -eu
if [ "${{1:-}}" = "--host" ]; then
  shift 2
fi
sub="${{1:-}}"
shift || true
mode=$(cat {mode_file})
case "$sub" in
  ps)
    is_ticket_filter=0
    for arg in "$@"; do
      if [ "$arg" = "label=io.peerswarm.ticket_seq={seq_a}" ]; then
        is_ticket_filter=1
      fi
    done
    if [ "$is_ticket_filter" -eq 1 ]; then
      if [ "$mode" != "only_b" ] && [ ! -f {state_dir}/stopped_{cid_a} ]; then
        if [ "$mode" = "plain_ids" ]; then echo "{cid_a}"; else echo "{cid_a}|{seq_a}"; fi
      fi
    else
      # Job-scoped ps returns ALL running job-77 containers (including ticket B's!).
      if [ "$mode" = "plain_ids" ]; then
        echo "{cid_b}"
        [ ! -f {state_dir}/stopped_{cid_a} ] && echo "{cid_a}" || true
      elif [ "$mode" = "only_b" ]; then
        echo "{cid_b}|{seq_b}"
      else
        echo "{cid_b}|{seq_b}"
        [ ! -f {state_dir}/stopped_{cid_a} ] && echo "{cid_a}|{seq_a}" || true
        [ ! -f {state_dir}/stopped_{cid_untagged} ] && echo "{cid_untagged}|" || true
      fi
    fi
    ;;
  inspect)
    target=""
    for arg in "$@"; do
      target="$arg"
    done
    case "$target" in
      {cid_b})
        echo "{cid_b}|ephemeral-job|{ws_id}|77|{unit}|{gen}|{seq_b}|no|true"
        ;;
      {cid_a})
        echo "{cid_a}|ephemeral-job|{ws_id}|77|{unit}|{gen}|{seq_a}|no|true"
        ;;
      {cid_untagged})
        echo "{cid_untagged}|ephemeral-job|{ws_id}|77|{unit}|{gen}||no|true"
        ;;
      *) exit 1 ;;
    esac
    ;;
  stop)
    target=""
    for arg in "$@"; do
      target="$arg"
    done
    echo "$target" >> {stop_log}
    touch "{state_dir}/stopped_$target"
    ;;
  *) exit 0 ;;
esac
"#,
                mode_file = crate::tmux::shell_quote(&mode_file.display().to_string()),
                state_dir = crate::tmux::shell_quote(&state_dir.display().to_string()),
                stop_log = crate::tmux::shell_quote(&stop_log.display().to_string()),
                seq_a = seq_a,
                seq_b = seq_b,
                cid_a = cid_a,
                cid_b = cid_b,
                cid_untagged = cid_untagged,
                ws_id = ws_id,
                unit = unit,
                gen = gen,
            ),
        );

        let tools = TeardownTools::with_mock_dir(&mock_dir, _tmp.path().join("proc-empty"));
        let own_a = TicketOwnership {
            conn: &conn,
            seq: seq_a,
            expected_pid: my_pid,
        };

        // Case 1: Only ticket B's container is running on job 77 -> ticket A must finish
        // immediately without stopping or waiting on cid_b!
        std::fs::write(&mode_file, "only_b").unwrap();
        let t0 = Instant::now();
        stop_and_confirm_ephemeral_containers(
            &ws_id,
            Some(&job_ident),
            seq_a,
            Instant::now() + Duration::from_secs(4),
            true,
            own_a,
            &tools,
        )
        .unwrap();
        assert!(
            t0.elapsed() < Duration::from_secs(2),
            "must not wait on foreign ticket B container"
        );
        assert!(!stop_log.exists(), "must never stop ticket B container");

        // Case 2: Ticket B, ticket A, and an untagged job-77 container all run together ->
        // stop cid_a and cid_untagged, NEVER stop or wait on cid_b!
        std::fs::write(&mode_file, "labeled_ps").unwrap();
        let t1 = Instant::now();
        stop_and_confirm_ephemeral_containers(
            &ws_id,
            Some(&job_ident),
            seq_a,
            Instant::now() + Duration::from_secs(4),
            true,
            own_a,
            &tools,
        )
        .unwrap();
        assert!(t1.elapsed() < Duration::from_secs(2));
        let stops = std::fs::read_to_string(&stop_log).unwrap();
        assert!(stops.contains(&cid_a), "expected cid_a stopped: {stops}");
        assert!(
            stops.contains(&cid_untagged),
            "expected untagged job-77 container stopped: {stops}"
        );
        assert!(
            !stops.contains(&cid_b),
            "MUST NEVER stop container labeled with ticket B ({seq_b}): {stops}"
        );

        // Case 3: Plain-ID `docker ps` output (no `|ticket_seq`) -> inspect + remaining-check
        // fallback must STILL skip cid_b and finish promptly while cid_b stays running!
        let _ = std::fs::remove_file(&stop_log);
        let _ = std::fs::remove_file(state_dir.join(format!("stopped_{cid_a}")));
        std::fs::write(&mode_file, "plain_ids").unwrap();
        let t2 = Instant::now();
        stop_and_confirm_ephemeral_containers(
            &ws_id,
            Some(&job_ident),
            seq_a,
            Instant::now() + Duration::from_secs(4),
            true,
            own_a,
            &tools,
        )
        .unwrap();
        assert!(
            t2.elapsed() < Duration::from_secs(2),
            "remaining-check fallback must not wait on foreign ticket B container"
        );
        let stops_plain = std::fs::read_to_string(&stop_log).unwrap();
        assert_eq!(stops_plain.trim(), cid_a);
        assert!(!stops_plain.contains(&cid_b));

        manual_release(&mut conn, seq_a, true).unwrap();
    }

    #[test]
    fn test_docker_inspect_label_templates_are_nil_safe_and_honor_absent_labels() {
        let teardown_sh = include_str!("docker_teardown.sh");
        let ephemeral_sh = include_str!("ephemeral_cleanup.sh");
        let sh_fmt = "{{.Id}}|{{with .Config.Labels}}{{with index . \"io.peerswarm.managed\"}}{{.}}{{end}}{{end}}|{{with .Config.Labels}}{{with index . \"io.peerswarm.workspace\"}}{{.}}{{end}}{{end}}|{{with .Config.Labels}}{{with index . \"io.peerswarm.job_id\"}}{{.}}{{end}}{{end}}|{{with .Config.Labels}}{{with index . \"io.peerswarm.unit\"}}{{.}}{{end}}{{end}}|{{with .Config.Labels}}{{with index . \"io.peerswarm.generation\"}}{{.}}{{end}}{{end}}|{{.HostConfig.RestartPolicy.Name}}|{{.State.Running}}";

        for (name, text) in [
            ("EPHEMERAL_INSPECT_FMT", EPHEMERAL_INSPECT_FMT),
            ("GPU_OWNER_INSPECT_FMT", GPU_OWNER_INSPECT_FMT),
            ("EXPLICIT_CONTAINER_INSPECT_FMT", EXPLICIT_CONTAINER_INSPECT_FMT),
            ("docker_teardown.sh", teardown_sh),
            ("ephemeral_cleanup.sh", ephemeral_sh),
        ] {
            assert!(
                !text.contains("index .Config.Labels"),
                "{name} must not use raw `index .Config.Labels` (emits `<no value>` on Docker)"
            );
        }
        assert_eq!(EPHEMERAL_INSPECT_FMT.matches('|').count(), 8);
        assert_eq!(GPU_OWNER_INSPECT_FMT.matches('|').count(), 3);
        assert_eq!(EXPLICIT_CONTAINER_INSPECT_FMT.matches('|').count(), 3);
        assert!(
            teardown_sh.contains(&format!("fmt='{sh_fmt}'")),
            "docker_teardown.sh fmt mismatch"
        );
        assert!(
            ephemeral_sh.contains(&format!("fmt='{sh_fmt}'")),
            "ephemeral_cleanup.sh fmt mismatch"
        );
        assert_eq!(sh_fmt.matches('|').count(), 7);

        let (_tmp, ws) = make_swarm626_workspace();
        let mut conn = crate::db::open_workspace_db(&ws).unwrap();
        let ws_id = crate::ephemeral::workspace_id(&ws);
        let gen = "1234567890abcdef1234567890abcdef";
        let unit = format!("job91-r1-{gen}.service");
        let job_ident = (91i64, unit.clone(), gen.to_string());
        let my_pid = std::process::id() as i64;
        let my_ticks = crate::proc_util::read_proc_stat(my_pid)
            .map(|s| s.start_ticks)
            .unwrap_or(1);
        let seq_a = insert_held_ticket_for_test(&conn, "gpu1", my_pid, my_ticks, Some(60), None);
        let seq_foreign = seq_a + 777;
        let own_a = TicketOwnership {
            conn: &conn,
            seq: seq_a,
            expected_pid: my_pid,
        };

        let cid_unlabeled = "1".repeat(64);
        let cid_match = "2".repeat(64);
        let cid_foreign_ticket = "3".repeat(64);
        let cid_foreign_ws = "4".repeat(64);
        let cid_eph_absent = "5".repeat(64);
        let cid_eph_foreign = "6".repeat(64);
        let cid_gpu_plain = "7".repeat(64);
        let cid_gpu_cached = "8".repeat(64);

        let mock_dir = _tmp.path().join("mock-bin-novalue");
        let state_dir = _tmp.path().join("mock-state-novalue");
        let proc_root = _tmp.path().join("mock-proc-novalue");
        std::fs::create_dir_all(&mock_dir).unwrap();
        std::fs::create_dir_all(&state_dir).unwrap();
        std::fs::create_dir_all(proc_root.join("66661")).unwrap();
        std::fs::create_dir_all(proc_root.join("66662")).unwrap();
        std::fs::write(
            proc_root.join("66661/cgroup"),
            format!("0::/system.slice/docker-{cid_gpu_plain}.scope\n"),
        )
        .unwrap();
        std::fs::write(
            proc_root.join("66662/cgroup"),
            format!("0::/system.slice/docker-{cid_gpu_cached}.scope\n"),
        )
        .unwrap();
        let stop_log = state_dir.join("stop.log");
        let gpu_mode = state_dir.join("gpu_mode");
        std::fs::write(&gpu_mode, "plain").unwrap();

        write_mock_script(
            &mock_dir.join("nvidia-smi"),
            &format!(
                r#"#!/usr/bin/env bash
set -eu
mode=$(cat {gpu_mode})
case "${{1:-}}" in
  --query-gpu=*)
    echo "0, GPU-00000000-0000-0000-0000-000000000000"
    echo "1, GPU-11111111-1111-1111-1111-111111111111"
    ;;
  --query-compute-apps=*)
    if [ "$mode" = "plain" ] && [ ! -f {state_dir}/stopped_{cid_gpu_plain} ]; then
      echo "GPU-11111111-1111-1111-1111-111111111111, 66661, 1024"
    elif [ "$mode" = "cached" ] && [ ! -f {state_dir}/stopped_{cid_gpu_cached} ]; then
      echo "GPU-11111111-1111-1111-1111-111111111111, 66662, 1024"
    fi
    ;;
  *) exit 1 ;;
esac
"#,
                gpu_mode = crate::tmux::shell_quote(&gpu_mode.display().to_string()),
                state_dir = crate::tmux::shell_quote(&state_dir.display().to_string()),
                cid_gpu_plain = cid_gpu_plain,
                cid_gpu_cached = cid_gpu_cached,
            ),
        );

        write_mock_script(
            &mock_dir.join("docker"),
            &format!(
                r#"#!/usr/bin/env bash
set -eu
if [ "${{1:-}}" = "--host" ]; then
  shift 2
fi
sub="${{1:-}}"
shift || true
case "$sub" in
  ps)
    if [ ! -f "{state_dir}/stopped_{cid_eph_absent}" ]; then
      echo "{cid_eph_absent}"
    fi
    echo "{cid_eph_foreign}"
    ;;
  inspect)
    fmt=""
    target=""
    while [ $# -gt 0 ]; do
      case "$1" in
        --format) fmt="$2"; shift 2 ;;
        --type) shift 2 ;;
        *) target="$1"; shift ;;
      esac
    done
    # Emulate real Docker text/template: raw `index .Config.Labels` emits `<no value>`.
    if [[ "$fmt" == *"index .Config.Labels"* ]]; then
      echo "bad-template|<no value>|<no value>|<no value>"
      exit 0
    fi
    if [ "$fmt" = "{{{{.State.Running}}}}" ]; then
      if [ -f "{state_dir}/stopped_$target" ]; then echo "false"; else echo "true"; fi
      exit 0
    fi
    case "$target" in
      unlabeled|{cid_unlabeled})
        [ "$fmt" = {exp_fmt} ] || {{ echo "unexpected fmt: $fmt" >&2; exit 90; }}
        running=true; [ -f "{state_dir}/stopped_{cid_unlabeled}" ] && running=false
        echo "{cid_unlabeled}|$running||"
        ;;
      matched|{cid_match})
        [ "$fmt" = {exp_fmt} ] || {{ echo "unexpected fmt: $fmt" >&2; exit 90; }}
        running=true; [ -f "{state_dir}/stopped_{cid_match}" ] && running=false
        echo "{cid_match}|$running|{ws_id}|{seq_a}"
        ;;
      foreign_ticket|{cid_foreign_ticket})
        [ "$fmt" = {exp_fmt} ] || {{ echo "unexpected fmt: $fmt" >&2; exit 90; }}
        echo "{cid_foreign_ticket}|true|{ws_id}|{seq_foreign}"
        ;;
      foreign_ws|{cid_foreign_ws})
        [ "$fmt" = {exp_fmt} ] || {{ echo "unexpected fmt: $fmt" >&2; exit 90; }}
        echo "{cid_foreign_ws}|true|other-workspace|{seq_a}"
        ;;
      {cid_eph_absent})
        [ "$fmt" = {eph_fmt} ] || {{ echo "unexpected fmt: $fmt" >&2; exit 90; }}
        running=true; [ -f "{state_dir}/stopped_{cid_eph_absent}" ] && running=false
        echo "{cid_eph_absent}|ephemeral-job|{ws_id}|91|{unit}|{gen}||no|$running"
        ;;
      {cid_eph_foreign})
        [ "$fmt" = {eph_fmt} ] || {{ echo "unexpected fmt: $fmt" >&2; exit 90; }}
        echo "{cid_eph_foreign}|ephemeral-job|{ws_id}|91|{unit}|{gen}|{seq_foreign}|no|true"
        ;;
      {cid_gpu_plain})
        [ "$fmt" = {gpu_fmt} ] || {{ echo "unexpected fmt: $fmt" >&2; exit 90; }}
        echo '/cuteafd-serve-plain|no||[{{"Driver":"cdi","Count":0,"DeviceIDs":["nvidia.com/gpu=GPU-11111111-1111-1111-1111-111111111111"]}}]'
        ;;
      {cid_gpu_cached})
        [ "$fmt" = {gpu_fmt} ] || {{ echo "unexpected fmt: $fmt" >&2; exit 90; }}
        echo '/cuteafd-serve-cached|no|on:deadbeef|[{{"Driver":"cdi","Count":0,"DeviceIDs":["nvidia.com/gpu=GPU-11111111-1111-1111-1111-111111111111"]}}]'
        ;;
      *) exit 1 ;;
    esac
    ;;
  stop)
    target="${{@: -1}}"
    echo "$target" >> {stop_log}
    touch "{state_dir}/stopped_$target"
    ;;
  *) exit 0 ;;
esac
"#,
                state_dir = crate::tmux::shell_quote(&state_dir.display().to_string()),
                stop_log = crate::tmux::shell_quote(&stop_log.display().to_string()),
                exp_fmt = crate::tmux::shell_quote(EXPLICIT_CONTAINER_INSPECT_FMT),
                eph_fmt = crate::tmux::shell_quote(EPHEMERAL_INSPECT_FMT),
                gpu_fmt = crate::tmux::shell_quote(GPU_OWNER_INSPECT_FMT),
                ws_id = ws_id,
                seq_a = seq_a,
                seq_foreign = seq_foreign,
                unit = unit,
                gen = gen,
                cid_unlabeled = cid_unlabeled,
                cid_match = cid_match,
                cid_foreign_ticket = cid_foreign_ticket,
                cid_foreign_ws = cid_foreign_ws,
                cid_eph_absent = cid_eph_absent,
                cid_eph_foreign = cid_eph_foreign,
                cid_gpu_plain = cid_gpu_plain,
                cid_gpu_cached = cid_gpu_cached,
            ),
        );

        let tools = TeardownTools::with_mock_dir(&mock_dir, proc_root);

        // 1. Explicit container teardown: unlabeled and matching stop by immutable ID; foreign refuses.
        stop_and_confirm_container(
            "unlabeled",
            None,
            Some(&ws_id),
            Instant::now() + Duration::from_secs(2),
            Some(own_a),
            &tools,
        )
        .unwrap();
        stop_and_confirm_container(
            "matched",
            None,
            Some(&ws_id),
            Instant::now() + Duration::from_secs(2),
            Some(own_a),
            &tools,
        )
        .unwrap();
        let err_t = stop_and_confirm_container(
            "foreign_ticket",
            None,
            Some(&ws_id),
            Instant::now() + Duration::from_secs(2),
            Some(own_a),
            &tools,
        )
        .unwrap_err();
        assert!(err_t.contains("labeled for ticket"), "got: {err_t}");
        let err_w = stop_and_confirm_container(
            "foreign_ws",
            None,
            Some(&ws_id),
            Instant::now() + Duration::from_secs(2),
            Some(own_a),
            &tools,
        )
        .unwrap_err();
        assert!(err_w.contains("labeled for workspace"), "got: {err_w}");

        let stops = std::fs::read_to_string(&stop_log).unwrap();
        assert!(stops.contains(&cid_unlabeled), "expected unlabeled container stopped: {stops}");
        assert!(stops.contains(&cid_match), "expected matched container stopped: {stops}");
        assert!(!stops.contains(&cid_foreign_ticket), "must refuse foreign ticket: {stops}");
        assert!(!stops.contains(&cid_foreign_ws), "must refuse foreign workspace: {stops}");

        // 2. Ephemeral teardown: absent ticket_seq stops; foreign ticket_seq skipped.
        let _ = std::fs::remove_file(&stop_log);
        stop_and_confirm_ephemeral_containers(
            &ws_id,
            Some(&job_ident),
            seq_a,
            Instant::now() + Duration::from_secs(2),
            true,
            own_a,
            &tools,
        )
        .unwrap();
        let eph_stops = std::fs::read_to_string(&stop_log).unwrap();
        assert_eq!(eph_stops.trim(), cid_eph_absent);
        assert!(!eph_stops.contains(&cid_eph_foreign));

        // 3. GPU-owner teardown: absent build-caches stops; present build-caches refuses.
        let _ = std::fs::remove_file(&stop_log);
        std::fs::write(&gpu_mode, "plain").unwrap();
        stop_and_confirm_local_gpus_clear(
            &[1],
            Instant::now() + Duration::from_secs(2),
            own_a,
            &tools,
        )
        .unwrap();
        assert_eq!(std::fs::read_to_string(&stop_log).unwrap().trim(), cid_gpu_plain);

        let _ = std::fs::remove_file(&stop_log);
        std::fs::write(&gpu_mode, "cached").unwrap();
        let err_cached = stop_and_confirm_local_gpus_clear(
            &[1],
            Instant::now() + Duration::from_millis(250),
            own_a,
            &tools,
        )
        .unwrap_err();
        assert!(err_cached.contains("66662"), "unexpected error: {err_cached}");
        assert!(!stop_log.exists(), "must never stop container labeled with io.cuteafd.build-caches");

        manual_release(&mut conn, seq_a, true).unwrap();
    }

    #[test]
    fn test_r2_n2_docker_unreachable_or_timeout_does_not_fence_cpu_locks_but_fences_hardware_locks() {
        let (_tmp, ws) = make_swarm626_workspace();
        let mut conn = crate::db::open_workspace_db(&ws).unwrap();

        let mock_down_dir = _tmp.path().join("mock-docker-down");
        std::fs::create_dir_all(&mock_down_dir).unwrap();
        write_mock_script(
            &mock_down_dir.join("docker"),
            "#!/usr/bin/env bash\necho 'Cannot connect to the Docker daemon at unix:///var/run/docker.sock. Is the docker daemon running?' >&2\nexit 1\n",
        );
        write_mock_script(
            &mock_down_dir.join("nvidia-smi"),
            "#!/usr/bin/env bash\ncase \"${1:-}\" in\n  --query-gpu=*) echo '1, GPU-11111111-1111-1111-1111-111111111111' ;;\n  --query-compute-apps=*) ;;\nesac\n",
        );
        let tools_down = TeardownTools::with_mock_dir(&mock_down_dir, _tmp.path().join("proc-empty"));

        // 1. Overrunning a CPU-only `build` lock when Docker daemon is down MUST NOT fence!
        let sig_build = AtomicI32::new(0);
        let code_build = exec_with_locks_with_teardown(
            &ws,
            &mut conn,
            ExecOptions {
                locks: vec!["build".into()],
                prefer: None,
                pool_allow: Vec::new(),
                exclusive: false,
                wait_secs: 5,
                wait_deadline: None,
                max_run_secs: Some(1),
                no_backfill: false,
                stop_grace_secs: 2,
                is_gate: false,
                preflight: None,
                preflight_at_grant: false,
                preflight_timeout_secs: 10,
                owner: "agy",
                task: Some("item824-n2-build"),
                branch: None,
                sha: None,
                nice: None,
                wait_fenced: false,
                allow_drained: false,
                command: vec!["sleep".into(), "10".into()],
            },
            &sig_build,
            Duration::from_secs(3),
            Duration::from_secs(3),
            |ws, conn, ctx| verify_and_stop_workload_teardown_with_tools(ws, conn, ctx, &tools_down),
        )
        .unwrap();
        assert_eq!(code_build, EXIT_MAX_RUN_OVERRAN);
        let (build_state, build_fence): (String, Option<String>) = conn
            .query_row(
                "SELECT state, fence_reason FROM resource_tickets ORDER BY seq DESC LIMIT 1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(build_state, "released", "build lock must NOT be fenced when Docker is down");
        assert_eq!(build_fence, None);
        let alert_count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM messages WHERE kind = 'alert'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(alert_count, 0, "CPU-only build lock must not emit fence alert when Docker is down");

        // 2. Overrunning a `gpu1` lock when Docker daemon is down MUST STILL FENCE!
        let sig_gpu = AtomicI32::new(0);
        let code_gpu = exec_with_locks_with_teardown(
            &ws,
            &mut conn,
            ExecOptions {
                locks: vec!["gpu1".into()],
                prefer: None,
                pool_allow: Vec::new(),
                exclusive: false,
                wait_secs: 5,
                wait_deadline: None,
                max_run_secs: Some(1),
                no_backfill: false,
                stop_grace_secs: 2,
                is_gate: false,
                preflight: None,
                preflight_at_grant: false,
                preflight_timeout_secs: 10,
                owner: "agy",
                task: Some("item824-n2-gpu1"),
                branch: None,
                sha: None,
                nice: None,
                wait_fenced: false,
                allow_drained: false,
                command: vec!["sleep".into(), "10".into()],
            },
            &sig_gpu,
            Duration::from_secs(3),
            Duration::from_secs(3),
            |ws, conn, ctx| verify_and_stop_workload_teardown_with_tools(ws, conn, ctx, &tools_down),
        )
        .unwrap();
        assert_eq!(code_gpu, EXIT_MAX_RUN_OVERRAN);
        let (gpu_seq, gpu_state, gpu_fence): (i64, String, Option<String>) = conn
            .query_row(
                "SELECT seq, state, fence_reason FROM resource_tickets ORDER BY seq DESC LIMIT 1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(gpu_state, "held", "gpu1 lock MUST fail closed and fence when Docker is down");
        assert!(
            gpu_fence
                .as_deref()
                .is_some_and(|r| r.contains("Cannot connect to the Docker daemon")),
            "unexpected gpu1 fence_reason: {gpu_fence:?}"
        );
        manual_release(&mut conn, gpu_seq, true).unwrap();

        // 3. `export-mem`, `sparks`, and `build` + explicit `--container` MUST fail closed,
        //    while slow/timed-out Docker on CPU-only `build` MUST NOT fence!
        let my_pid = std::process::id() as i64;
        let my_ticks = crate::proc_util::read_proc_stat(my_pid)
            .map(|s| s.start_ticks)
            .unwrap_or(1);

        for hw_lock in ["export-mem", "sparks"] {
            let seq_hw =
                insert_held_ticket_for_test(&conn, hw_lock, my_pid, my_ticks, Some(60), None);
            let mut slots = BTreeMap::new();
            slots.insert(hw_lock.to_string(), vec![0]);
            let res = vec![hw_lock.to_string()];
            let ctx = TeardownContext {
                ticket_seq: seq_hw,
                owner_pid: my_pid,
                resources: &res,
                allocated_slots: &slots,
                container: None,
                container_binding: None,
                retired_containers: &[],
                has_pending_partial_release: false,
                pending_partial_drop_resources: &[],
                escalated_sigkill: false,
                overran: true,
                signaled: false,
                verify_deadline: Instant::now() + Duration::from_secs(2),
            };
            let err = verify_and_stop_workload_teardown_with_tools(&ws, &conn, &ctx, &tools_down)
                .unwrap_err();
            assert!(
                err.contains("Cannot connect to the Docker daemon"),
                "{hw_lock} must fail closed on Docker down: {err}"
            );
            manual_release(&mut conn, seq_hw, true).unwrap();
        }

        // `build` WITH an explicit `--container` MUST still fail closed when Docker is down!
        let seq_build_ctr =
            insert_held_ticket_for_test(&conn, "build", my_pid, my_ticks, Some(60), None);
        let mut build_ctr_slots = BTreeMap::new();
        build_ctr_slots.insert("build".to_string(), vec![0]);
        let build_ctr_res = vec!["build".to_string()];
        let ctx_build_ctr = TeardownContext {
            ticket_seq: seq_build_ctr,
            owner_pid: my_pid,
            resources: &build_ctr_res,
            allocated_slots: &build_ctr_slots,
            container: Some("my-build-box"),
            container_binding: None,
            retired_containers: &[],
            has_pending_partial_release: false,
            pending_partial_drop_resources: &[],
            escalated_sigkill: false,
            overran: true,
            signaled: false,
            verify_deadline: Instant::now() + Duration::from_millis(400),
        };
        let ctr_err =
            verify_and_stop_workload_teardown_with_tools(&ws, &conn, &ctx_build_ctr, &tools_down)
                .unwrap_err();
        assert!(
            ctr_err.contains("my-build-box") || ctr_err.contains("Cannot connect to the Docker daemon"),
            "build + explicit --container must fail closed on Docker down: {ctr_err}"
        );
        manual_release(&mut conn, seq_build_ctr, true).unwrap();

        // Slow/timing-out Docker: `build` must NOT fence, `gpu1` MUST fence.
        let mock_slow_dir = _tmp.path().join("mock-docker-slow");
        std::fs::create_dir_all(&mock_slow_dir).unwrap();
        write_mock_script(&mock_slow_dir.join("docker"), "#!/usr/bin/env bash\nsleep 10\n");
        write_mock_script(
            &mock_slow_dir.join("nvidia-smi"),
            "#!/usr/bin/env bash\ncase \"${1:-}\" in\n  --query-gpu=*) echo '1, GPU-11111111-1111-1111-1111-111111111111' ;;\n  --query-compute-apps=*) ;;\nesac\n",
        );
        let tools_slow = TeardownTools::with_mock_dir(&mock_slow_dir, _tmp.path().join("proc-empty"));

        let seq_build_slow =
            insert_held_ticket_for_test(&conn, "build", my_pid, my_ticks, Some(60), None);
        let mut build_slots = BTreeMap::new();
        build_slots.insert("build".to_string(), vec![0]);
        let build_res = vec!["build".to_string()];
        let ctx_build_slow = TeardownContext {
            ticket_seq: seq_build_slow,
            owner_pid: my_pid,
            resources: &build_res,
            allocated_slots: &build_slots,
            container: None,
            container_binding: None,
            retired_containers: &[],
            has_pending_partial_release: false,
            pending_partial_drop_resources: &[],
            escalated_sigkill: false,
            overran: true,
            signaled: false,
            verify_deadline: Instant::now() + Duration::from_millis(300),
        };
        verify_and_stop_workload_teardown_with_tools(&ws, &conn, &ctx_build_slow, &tools_slow)
            .unwrap();
        manual_release(&mut conn, seq_build_slow, true).unwrap();

        let seq_gpu_slow =
            insert_held_ticket_for_test(&conn, "gpu1", my_pid, my_ticks, Some(60), None);
        let mut gpu_slots = BTreeMap::new();
        gpu_slots.insert("gpu1".to_string(), vec![0]);
        let gpu_res = vec!["gpu1".to_string()];
        let ctx_gpu_slow = TeardownContext {
            ticket_seq: seq_gpu_slow,
            owner_pid: my_pid,
            resources: &gpu_res,
            allocated_slots: &gpu_slots,
            container: None,
            container_binding: None,
            retired_containers: &[],
            has_pending_partial_release: false,
            pending_partial_drop_resources: &[],
            escalated_sigkill: false,
            overran: true,
            signaled: false,
            verify_deadline: Instant::now() + Duration::from_millis(300),
        };
        let slow_err =
            verify_and_stop_workload_teardown_with_tools(&ws, &conn, &ctx_gpu_slow, &tools_slow)
                .unwrap_err();
        assert!(
            slow_err.contains("timed out"),
            "gpu1 must fail closed on Docker timeout: {slow_err}"
        );
        manual_release(&mut conn, seq_gpu_slow, true).unwrap();
    }

    #[test]
    fn test_r2_i3_teardown_in_progress_fence_atomic_lifecycle_and_reap_protection() {
        let (_tmp, ws) = make_swarm626_workspace();
        let mut conn = crate::db::open_workspace_db(&ws).unwrap();
        let my_pid = std::process::id() as i64;
        let my_ticks = crate::proc_util::read_proc_stat(my_pid)
            .map(|s| s.start_ticks)
            .unwrap_or(1);

        // 1. Atomic write of `release_by_epoch = NULL` + `fence_reason = 'teardown in progress'`
        //    with ZERO alerts, followed by plain/wrong-PID release refusal and clean confirmed release.
        let seq = insert_held_ticket_for_test(&conn, "gpu1", my_pid, my_ticks, Some(60), None);
        assert!(mark_ticket_teardown_in_progress(&mut conn, seq, my_pid).unwrap());

        let (rel_by, fence_reason): (Option<f64>, Option<String>) = conn
            .query_row(
                "SELECT release_by_epoch, fence_reason FROM resource_tickets WHERE seq = ?1",
                params![seq],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(rel_by, None);
        assert_eq!(fence_reason.as_deref(), Some(TEARDOWN_IN_PROGRESS_FENCE));
        let alert_count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM messages WHERE kind = 'alert'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(alert_count, 0, "entering teardown in progress must NOT send alert mail");

        // Plain `release_ticket`, unforced manual release, and wrong-PID confirmed release must
        // NOT clear the provisional teardown fence.
        assert!(manual_release(&mut conn, seq, false).is_err());
        release_ticket(&mut conn, seq).unwrap();
        release_ticket_after_confirmed_teardown(&mut conn, seq, my_pid + 1).unwrap();
        assert!(!try_compete_for_lock(&ws, &mut conn, "gpu1"));

        // Owning PID confirming clean teardown clears `fence_reason` and releases cleanly.
        release_ticket_after_confirmed_teardown(&mut conn, seq, my_pid).unwrap();
        let (state_done, fence_done): (String, Option<String>) = conn
            .query_row(
                "SELECT state, fence_reason FROM resource_tickets WHERE seq = ?1",
                params![seq],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(state_done, "released");
        assert_eq!(fence_done, None);
        assert!(try_compete_for_lock(&ws, &mut conn, "gpu1"));

        // 2. Failing teardown upgrades `'teardown in progress'` to the concrete failure reason
        //    and emits exactly 1 `resource.cleanup_pending` event + 1 high-priority alert mail.
        let seq2 = insert_held_ticket_for_test(&conn, "gpu1", my_pid, my_ticks, Some(60), None);
        assert!(mark_ticket_teardown_in_progress(&mut conn, seq2, my_pid).unwrap());
        fence_ticket_after_unconfirmed_teardown(
            &ws,
            &mut conn,
            seq2,
            my_pid,
            &["gpu1".to_string()],
            "agy",
            "locked GPU [1] still has pid 9001",
        )
        .unwrap();
        let reason2: Option<String> = conn
            .query_row(
                "SELECT fence_reason FROM resource_tickets WHERE seq = ?1",
                params![seq2],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(reason2.as_deref(), Some("locked GPU [1] still has pid 9001"));
        let alerts2: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM messages WHERE kind = 'alert' AND priority = 'high'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(alerts2, 1);
        manual_release(&mut conn, seq2, true).unwrap();

        // 3. Confirmed teardown must NEVER release a ticket that also carries `fenced_job_id`.
        let seq3 = insert_held_ticket_for_test(&conn, "gpu1", my_pid, my_ticks, Some(60), None);
        conn.execute(
            "UPDATE resource_tickets SET fenced_job_id = 42 WHERE seq = ?1",
            params![seq3],
        )
        .unwrap();
        assert!(mark_ticket_teardown_in_progress(&mut conn, seq3, my_pid).unwrap());
        release_ticket_after_confirmed_teardown(&mut conn, seq3, my_pid).unwrap();
        let (state3, fenced_job3, reason3): (String, Option<i64>, Option<String>) = conn
            .query_row(
                "SELECT state, fenced_job_id, fence_reason FROM resource_tickets WHERE seq = ?1",
                params![seq3],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(state3, "held");
        assert_eq!(fenced_job3, Some(42));
        assert_eq!(reason3, None);
        manual_release(&mut conn, seq3, true).unwrap();
    }

    #[test]
    fn test_r3_reaper_dead_teardown_in_progress_cpu_vs_hardware_and_once_only_alert() {
        let (_tmp, ws) = make_swarm626_workspace();
        let mut conn = crate::db::open_workspace_db(&ws).unwrap();
        let my_pid = std::process::id() as i64;
        let my_ticks = crate::proc_util::read_proc_stat(my_pid)
            .map(|s| s.start_ticks)
            .unwrap_or(1);

        let count_events = |c: &Connection| -> i64 {
            c.query_row(
                "SELECT COUNT(*) FROM events WHERE kind = 'resource.cleanup_pending' AND actor = 'system'",
                [],
                |r| r.get(0),
            )
            .unwrap()
        };
        let count_alerts = |c: &Connection| -> i64 {
            c.query_row(
                "SELECT COUNT(*) FROM messages WHERE kind = 'alert' AND priority = 'high' AND from_peer = 'system'",
                [],
                |r| r.get(0),
            )
            .unwrap()
        };

        // 1. CPU-only lock (`build`): supervisor dies during `'teardown in progress'` ->
        //    reaper releases cleanly, clears `fence_reason`, 0 events/alerts, next waiter succeeds.
        let cpu_seq = insert_held_ticket_for_test(&conn, "build", my_pid, my_ticks, Some(60), None);
        assert!(mark_ticket_teardown_in_progress(&mut conn, cpu_seq, my_pid).unwrap());
        conn.execute(
            "UPDATE resource_tickets SET pid = 99999999, pid_start_ticks = 1 WHERE seq = ?1",
            params![cpu_seq],
        )
        .unwrap();
        assert_eq!(reap_dead_tickets(&ws, &mut conn).unwrap(), 1);
        let (cpu_state, cpu_fence, cpu_allocs): (String, Option<String>, i64) = conn
            .query_row(
                "SELECT t.state, t.fence_reason,
                        (SELECT COUNT(*) FROM resource_allocations a WHERE a.ticket_seq = t.seq)
                   FROM resource_tickets t WHERE t.seq = ?1",
                params![cpu_seq],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(cpu_state, "released");
        assert_eq!(cpu_fence, None);
        assert_eq!(cpu_allocs, 0);
        assert_eq!(count_events(&conn), 0, "CPU-only dead teardown must emit 0 cleanup_pending events");
        assert_eq!(count_alerts(&conn), 0, "CPU-only dead teardown must emit 0 alert mails");
        assert!(try_compete_for_lock(&ws, &mut conn, "build"));

        // 2. Hardware locks (`gpu1`, `sparks`, `export-mem`): supervisor dies during
        //    `'teardown in progress'` -> stays fenced, upgrades `fence_reason` once to
        //    `'supervisor died during teardown'`, emits 1 event + 1 high-priority alert citing
        //    `peerswarm resource release <seq> --force`, and repeat reaper passes emit 0 duplicates.
        let mut expected_alerts = 0i64;
        for hw_lock in ["gpu1", "sparks", "export-mem"] {
            let hw_seq =
                insert_held_ticket_for_test(&conn, hw_lock, my_pid, my_ticks, Some(60), None);
            assert!(mark_ticket_teardown_in_progress(&mut conn, hw_seq, my_pid).unwrap());
            conn.execute(
                "UPDATE resource_tickets SET pid = 99999999, pid_start_ticks = 1 WHERE seq = ?1",
                params![hw_seq],
            )
            .unwrap();

            assert_eq!(reap_dead_tickets(&ws, &mut conn).unwrap(), 0);
            expected_alerts += 1;

            let (state, fence_reason, rel_by, alloc_cnt): (String, Option<String>, Option<f64>, i64) =
                conn.query_row(
                    "SELECT t.state, t.fence_reason, t.release_by_epoch,
                            (SELECT COUNT(*) FROM resource_allocations a WHERE a.ticket_seq = t.seq)
                       FROM resource_tickets t WHERE t.seq = ?1",
                    params![hw_seq],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                )
                .unwrap();
            assert_eq!(state, "held", "{hw_lock} must remain held after dead teardown supervisor");
            assert_eq!(
                fence_reason.as_deref(),
                Some(SUPERVISOR_DIED_DURING_TEARDOWN_FENCE),
                "{hw_lock} must upgrade fence_reason on first reap"
            );
            assert_eq!(rel_by, None);
            assert_eq!(alloc_cnt, 1);
            assert!(!try_compete_for_lock(&ws, &mut conn, hw_lock));
            assert!(manual_release(&mut conn, hw_seq, false).is_err());

            assert_eq!(count_events(&conn), expected_alerts);
            assert_eq!(count_alerts(&conn), expected_alerts);
            let body: String = conn
                .query_row(
                    "SELECT body FROM messages WHERE kind = 'alert' ORDER BY id DESC LIMIT 1",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            assert!(
                body.contains(SUPERVISOR_DIED_DURING_TEARDOWN_FENCE)
                    && body.contains(&format!("peerswarm resource release {hw_seq} --force")),
                "alert body for {hw_lock} missing expected details:\n{body}"
            );

            // Second reaper pass MUST be a zero-write-lock no-op with 0 duplicate events/alerts!
            let mut locker = crate::db::open_workspace_db(&ws).unwrap();
            let write_tx = locker
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .unwrap();
            let mut ro_conn = open_short_busy_conn(&ws.db_path, 25);
            assert_eq!(reap_dead_tickets(&ws, &mut ro_conn).unwrap(), 0);
            write_tx.commit().unwrap();
            assert_eq!(count_events(&conn), expected_alerts);
            assert_eq!(count_alerts(&conn), expected_alerts);

            // `resource_status` exposes the upgraded fence reason cleanly.
            let rep = resource_status(&ws, &mut conn).unwrap();
            let entry = rep.resources.iter().find(|r| r.name == hw_lock).unwrap();
            assert_eq!(entry.holders.len(), 1);
            assert_eq!(
                entry.holders[0].fence_reason.as_deref(),
                Some(SUPERVISOR_DIED_DURING_TEARDOWN_FENCE)
            );
            assert_eq!(count_events(&conn), expected_alerts);
            assert_eq!(count_alerts(&conn), expected_alerts);

            manual_release(&mut conn, hw_seq, true).unwrap();
            assert!(try_compete_for_lock(&ws, &mut conn, hw_lock));
        }

        // 3. Pre-existing `fenced_job_id` + `'teardown in progress'` + dead owner:
        //    must stay fenced without emitting duplicate events/alerts.
        let job_seq = insert_held_ticket_for_test(&conn, "gpu1", my_pid, my_ticks, Some(60), None);
        conn.execute(
            "UPDATE resource_tickets SET fenced_job_id = 42, fence_reason = ?1, release_by_epoch = NULL, pid = 99999999, pid_start_ticks = 1 WHERE seq = ?2",
            params![TEARDOWN_IN_PROGRESS_FENCE, job_seq],
        )
        .unwrap();
        assert_eq!(reap_dead_tickets(&ws, &mut conn).unwrap(), 0);
        assert_eq!(count_events(&conn), expected_alerts);
        assert_eq!(count_alerts(&conn), expected_alerts);
        manual_release(&mut conn, job_seq, true).unwrap();
    }

    #[test]
    fn test_r3_n2_sigterm_sent_before_provisional_teardown_fence_write() {
        let tmp = tempfile::tempdir().unwrap();
        for (label, use_signal) in [("max_run", false), ("forwarded_signal", true)] {
            let term_seen = tmp.path().join(format!("term_seen_{label}"));
            let ready_file = tmp.path().join(format!("ready_{label}"));
            let script = format!(
                "trap 'echo got > {}; exit 0' TERM; echo ready > {}; while true; do sleep 0.05; done",
                crate::tmux::shell_quote(&term_seen.display().to_string()),
                crate::tmux::shell_quote(&ready_file.display().to_string())
            );
            let mut cmd = Command::new("bash");
            cmd.args(["-c", &script])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null());
            unsafe {
                cmd.pre_exec(|| {
                    libc::setpgid(0, 0);
                    Ok(())
                });
            }
            let mut child = cmd.spawn().unwrap();
            let ready_dl = Instant::now() + Duration::from_secs(3);
            while !ready_file.exists() && Instant::now() < ready_dl {
                thread::sleep(Duration::from_millis(15));
            }
            assert!(ready_file.exists(), "{label}: bash child failed to install TERM trap");

            let sig_flag = AtomicI32::new(if use_signal { libc::SIGTERM } else { 0 });
            let mut saw_term_inside_callback = false;
            let outcome = supervise_child_with_timeouts(
                &mut child,
                if use_signal { None } else { Some(0) },
                Instant::now(),
                5,
                Duration::from_secs(3),
                &sig_flag,
                None,
                || {
                    // If SIGTERM were sent AFTER `on_enter_teardown`, this wait would always time out!
                    let dl = Instant::now() + Duration::from_secs(3);
                    while Instant::now() < dl {
                        if term_seen.exists() {
                            saw_term_inside_callback = true;
                            break;
                        }
                        thread::sleep(Duration::from_millis(20));
                    }
                },
            )
            .unwrap();
            assert!(
                saw_term_inside_callback,
                "{label}: child must receive SIGTERM BEFORE on_enter_teardown DB write completes"
            );
            assert!(outcome.pgid_confirmed_gone);
            if use_signal {
                assert!(outcome.signaled);
            } else {
                assert!(outcome.overran);
            }
        }
    }

    #[test]
    fn test_r3_n3_verify_deadline_starts_after_provisional_fence_db_write() {
        let (_tmp, ws) = make_swarm626_workspace();
        let mut conn = crate::db::open_workspace_db(&ws).unwrap();
        let my_pid = std::process::id() as i64;
        let my_ticks = crate::proc_util::read_proc_stat(my_pid)
            .map(|s| s.start_ticks)
            .unwrap_or(1);

        let seq = insert_held_ticket_for_test(&conn, "gpu1", my_pid, my_ticks, Some(60), None);

        // Hold BEGIN IMMEDIATE on a second connection for 550ms so `mark_ticket_teardown_in_progress_and_snapshot`
        // blocks longer than the 450ms verify_budget.
        let ws_lock = ws.clone();
        let (tx_locked, rx_locked) = std::sync::mpsc::channel();
        let lock_holder = thread::spawn(move || {
            let mut locker = crate::db::open_workspace_db(&ws_lock).unwrap();
            let write_tx = locker
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .unwrap();
            tx_locked.send(()).unwrap();
            thread::sleep(Duration::from_millis(550));
            write_tx.commit().unwrap();
        });
        rx_locked.recv_timeout(Duration::from_secs(3)).unwrap();

        let mut remaining_in_verify = Duration::ZERO;
        let verify_budget = Duration::from_millis(450);
        finalize_teardown_or_fence(
            &ws,
            &mut conn,
            TeardownSpec {
                ticket_seq: seq,
                owner_pid: my_pid,
                owner: "agy",
                container: None,
                container_binding: None,
                escalated_sigkill: false,
                overran: true,
                signaled: false,
                verify_budget,
                extra_fence_reason: None,
            },
            |_ws, _conn, ctx| {
                remaining_in_verify = ctx.verify_deadline.saturating_duration_since(Instant::now());
                Ok(())
            },
        );
        lock_holder.join().unwrap();

        assert!(
            remaining_in_verify >= Duration::from_millis(250),
            "verify_deadline must start AFTER provisional fence DB write completes (remaining={remaining_in_verify:?}, budget={verify_budget:?})"
        );
        let state: String = conn
            .query_row(
                "SELECT state FROM resource_tickets WHERE seq = ?1",
                params![seq],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(state, "released");
    }

    #[test]
    fn test_item1018_labelled_job_id_and_unit_containers_stop_kill_wait_before_lease_release() {
        let (_tmp, ws) = make_swarm626_workspace();
        let mut conn = crate::db::open_workspace_db(&ws).unwrap();
        let ws_id = crate::ephemeral::workspace_id(&ws);
        let my_pid = std::process::id() as i64;
        let my_ticks = crate::proc_util::read_proc_stat(my_pid)
            .map(|s| s.start_ticks)
            .unwrap_or(1);

        let cid_jid = "d".repeat(64);
        let cid_unit = "e".repeat(64);
        let cid_other_ws = "f".repeat(64);
        let legacy_unit = "peerswarm-legacy-unit-no-gen.service";
        let other_ws = "0".repeat(64);

        let mock_dir = _tmp.path().join("mock-bin-1018");
        let state_dir = _tmp.path().join("mock-state-1018");
        std::fs::create_dir_all(&mock_dir).unwrap();
        std::fs::create_dir_all(&state_dir).unwrap();
        let call_log = state_dir.join("docker_calls.log");

        // Mock docker simulating:
        // - `cid_jid`: labelled ONLY with `io.peerswarm.job_id=501`, survives `docker stop` -> needs `docker kill` + `docker wait`
        // - `cid_unit`: labelled ONLY with `io.peerswarm.unit=<legacy_unit>`, exits cleanly on `docker stop` + `docker wait`
        // - `cid_other_ws`: foreign workspace with same job_id -> MUST NOT be stopped/killed
        write_mock_script(
            &mock_dir.join("docker"),
            &format!(
                r#"#!/usr/bin/env bash
set -eu
if [ "${{1:-}}" = "--host" ]; then
  shift 2
fi
sub="${{1:-}}"
shift || true
printf '%s %s\n' "$sub" "$*" >> {call_log}
case "$sub" in
  ps)
    filter=""
    while [ $# -gt 0 ]; do
      if [ "$1" = "--filter" ]; then filter="$2"; shift 2; else shift; fi
    done
    if [ "$filter" = "label=io.peerswarm.job_id=501" ]; then
      [ ! -f {state_dir}/killed_{cid_jid} ] && echo "{cid_jid}|" || true
      echo "{cid_other_ws}|"
    elif [ "$filter" = "label=io.peerswarm.unit={legacy_unit}" ]; then
      [ ! -f {state_dir}/stopped_{cid_unit} ] && echo "{cid_unit}|" || true
    fi
    ;;
  inspect)
    target="${{@: -1}}"
    case "$target" in
      {cid_jid})
        echo "{cid_jid}|||501||||no|true"
        ;;
      {cid_unit})
        echo "{cid_unit}||||{legacy_unit}|||no|true"
        ;;
      {cid_other_ws})
        echo "{cid_other_ws}|ephemeral-job|{other_ws}|501|other.service|||no|true"
        ;;
      *) exit 1 ;;
    esac
    ;;
  stop)
    target="${{@: -1}}"
    if [ "$target" = "{cid_jid}" ]; then
      # Simulate stubborn container that survives `docker stop` -> requires `docker kill`
      exit 1
    fi
    touch "{state_dir}/stopped_$target"
    ;;
  kill)
    target="${{@: -1}}"
    touch "{state_dir}/killed_$target"
    ;;
  wait)
    exit 0
    ;;
  *) exit 0 ;;
esac
"#,
                call_log = crate::tmux::shell_quote(&call_log.display().to_string()),
                state_dir = crate::tmux::shell_quote(&state_dir.display().to_string()),
                cid_jid = cid_jid,
                cid_unit = cid_unit,
                cid_other_ws = cid_other_ws,
                legacy_unit = legacy_unit,
                other_ws = other_ws,
            ),
        );

        let tools = TeardownTools::with_mock_dir(&mock_dir, _tmp.path().join("proc-empty"));
        let seq = insert_held_ticket_for_test(&conn, "gpu1", my_pid, my_ticks, Some(60), None);
        let own = TicketOwnership {
            conn: &conn,
            seq,
            expected_pid: my_pid,
        };
        let ident = ResolvedJobIdentity {
            job_id: Some(501),
            unit_name: Some(legacy_unit.to_string()),
            generation: None,
        };

        stop_and_confirm_labelled_job_containers(
            &ws_id,
            Some(&ident),
            seq,
            Instant::now() + Duration::from_secs(5),
            true,
            own,
            &tools,
        )
        .unwrap();

        let calls = std::fs::read_to_string(&call_log).unwrap();
        let stop_jid_pos = calls
            .find(&format!("stop -t "))
            .expect("expected docker stop call");
        let kill_jid_pos = calls
            .find(&format!("kill {cid_jid}"))
            .expect("expected docker kill fallback for stubborn job_id container");
        let wait_jid_pos = calls
            .find(&format!("wait {cid_jid}"))
            .expect("expected docker wait for job_id container");
        assert!(
            stop_jid_pos < kill_jid_pos && kill_jid_pos < wait_jid_pos,
            "expected stop -> kill -> wait sequence:\n{calls}"
        );
        assert!(
            calls.contains(&cid_unit) && calls.contains(&format!("wait {cid_unit}")),
            "expected fallback unit container stopped and waited:\n{calls}"
        );
        assert!(
            !calls.lines().any(|l| (l.starts_with("stop ") || l.starts_with("kill ")) && l.contains(&cid_other_ws)),
            "foreign workspace container MUST NEVER be stopped/killed:\n{calls}"
        );
        manual_release(&mut conn, seq, true).unwrap();

        // Missing `docker` binary on a hardware lock must be a clean no-op (not a spurious fence).
        let empty_dir = _tmp.path().join("mock-no-docker-1018");
        std::fs::create_dir_all(&empty_dir).unwrap();
        let tools_no_docker = TeardownTools::with_mock_dir(&empty_dir, _tmp.path().join("proc-empty"));
        let seq_nodock = insert_held_ticket_for_test(&conn, "gpu1", my_pid, my_ticks, Some(60), None);
        let own_nodock = TicketOwnership {
            conn: &conn,
            seq: seq_nodock,
            expected_pid: my_pid,
        };
        stop_and_confirm_labelled_job_containers(
            &ws_id,
            Some(&ident),
            seq_nodock,
            Instant::now() + Duration::from_secs(3),
            true,
            own_nodock,
            &tools_no_docker,
        )
        .unwrap();
        manual_release(&mut conn, seq_nodock, true).unwrap();
    }

    #[test]
    fn test_item1018_supervise_child_does_not_skip_teardown_when_signal_races_child_exit() {
        let (_tmp, ws) = make_swarm626_workspace();
        let mut conn = crate::db::open_workspace_db(&ws).unwrap();
        // Pre-arm signal_flag BEFORE spawning a child that exits immediately (simulating systemd
        // KillMode=control-group killing child microseconds before resource exec checks signal_flag).
        let sig_flag = AtomicI32::new(libc::SIGTERM);
        let mut teardown_ran = false;
        let mut held_during_teardown = false;
        let code = exec_with_locks_with_teardown(
            &ws,
            &mut conn,
            ExecOptions {
                locks: vec!["build".into()],
                prefer: None,
                pool_allow: Vec::new(),
                exclusive: false,
                wait_secs: 5,
                wait_deadline: None,
                max_run_secs: None,
                no_backfill: false,
                stop_grace_secs: 2,
                is_gate: false,
                preflight: None,
                preflight_at_grant: false,
                preflight_timeout_secs: 10,
                owner: "agy",
                task: Some("item1018-signal-race"),
                branch: None,
                sha: None,
                nice: None,
                wait_fenced: false,
                allow_drained: false,
                command: vec!["true".into()],
            },
            &sig_flag,
            Duration::from_secs(2),
            Duration::from_secs(2),
            |_ws, conn, ctx| {
                teardown_ran = true;
                held_during_teardown =
                    ticket_still_held_by_pid(conn, ctx.ticket_seq, ctx.owner_pid).unwrap();
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(code, 128 + libc::SIGTERM);
        assert!(
            teardown_ran,
            "signaled resource exec MUST run container/workload teardown even when child already exited"
        );
        assert!(
            held_during_teardown,
            "lease MUST remain held while teardown runs"
        );
    }

    #[test]
    fn test_item1018_r2_late_container_surviving_kill_fences_with_no_local_gpu_pid() {
        let (_tmp, ws) = make_swarm626_workspace();
        let mut conn = crate::db::open_workspace_db(&ws).unwrap();
        let unit = "peerswarm-late602.service";
        conn.execute(
            "INSERT INTO jobs (id, name, unit_name, workdir, command, log_path, exit_file, started_at, exec_mode)
             VALUES (602, 'late602', ?1, '.', 'sleep 10', 'log', 'exit', CURRENT_TIMESTAMP, 'local')",
            params![unit],
        )
        .unwrap();

        let cid_1 = "1".repeat(64);
        let cid_2 = "2".repeat(64);
        let mock_dir = _tmp.path().join("mock-bin-late602");
        let state_dir = _tmp.path().join("mock-state-late602");
        std::fs::create_dir_all(&mock_dir).unwrap();
        std::fs::create_dir_all(&state_dir).unwrap();
        let call_log = state_dir.join("docker.log");

        // Local GPU has ZERO compute PIDs so fencing depends strictly on container verification.
        write_mock_script(
            &mock_dir.join("nvidia-smi"),
            "#!/usr/bin/env bash\ncase \"${1:-}\" in\n  --query-gpu=*) echo '1, GPU-11111111-1111-1111-1111-111111111111' ;;\n  --query-compute-apps=*) ;;\nesac\n",
        );

        // Mock docker:
        // - Initial `ps` shows `cid_1` (which exits cleanly on `stop`).
        // - Once `cid_1` is stopped, verification `ps` reveals a late container `cid_2`.
        // - Unless `allow_kill_cid2` exists, `cid_2` survives BOTH `stop` and `kill` (and `wait` returns).
        write_mock_script(
            &mock_dir.join("docker"),
            &format!(
                r#"#!/usr/bin/env bash
set -eu
if [ "${{1:-}}" = "--host" ]; then
  shift 2
fi
sub="${{1:-}}"
shift || true
printf '%s %s\n' "$sub" "$*" >> {call_log}
case "$sub" in
  ps)
    filter=""
    while [ $# -gt 0 ]; do
      if [ "$1" = "--filter" ]; then filter="$2"; shift 2; else shift; fi
    done
    if [ "$filter" = "label=io.peerswarm.job_id=602" ]; then
      if [ ! -f {state_dir}/stopped_{cid_1} ]; then
        echo "{cid_1}|"
      elif [ ! -f {state_dir}/killed_{cid_2} ]; then
        echo "{cid_2}|"
      fi
    fi
    ;;
  inspect)
    target="${{@: -1}}"
    case "$target" in
      {cid_1}) echo "{cid_1}|||602||||no|true" ;;
      {cid_2}) echo "{cid_2}|||602||||no|true" ;;
      *) exit 1 ;;
    esac
    ;;
  stop)
    target="${{@: -1}}"
    if [ "$target" = "{cid_1}" ]; then
      touch "{state_dir}/stopped_{cid_1}"
      exit 0
    fi
    exit 1
    ;;
  kill)
    target="${{@: -1}}"
    if [ "$target" = "{cid_2}" ] && [ -f {state_dir}/allow_kill_cid2 ]; then
      touch "{state_dir}/killed_{cid_2}"
      exit 0
    fi
    # Simulate failed/ignored kill leaving `cid_2` alive!
    exit 1
    ;;
  wait)
    exit 0
    ;;
  *) exit 0 ;;
esac
"#,
                call_log = crate::tmux::shell_quote(&call_log.display().to_string()),
                state_dir = crate::tmux::shell_quote(&state_dir.display().to_string()),
                cid_1 = cid_1,
                cid_2 = cid_2,
            ),
        );

        let tools = TeardownTools::with_mock_dir(&mock_dir, _tmp.path().join("proc-empty"));
        let sig_a = AtomicI32::new(0);
        let code = exec_with_locks_with_teardown(
            &ws,
            &mut conn,
            ExecOptions {
                locks: vec!["gpu1".into()],
                prefer: None,
                pool_allow: Vec::new(),
                exclusive: false,
                wait_secs: 5,
                wait_deadline: None,
                max_run_secs: Some(1),
                no_backfill: false,
                stop_grace_secs: 1,
                is_gate: false,
                preflight: None,
                preflight_at_grant: false,
                preflight_timeout_secs: 10,
                owner: "agy",
                task: Some("item1018-r2-late-survives"),
                branch: None,
                sha: None,
                nice: None,
                wait_fenced: false,
                allow_drained: false,
                command: vec!["sleep".into(), "10".into()],
            },
            &sig_a,
            Duration::from_secs(2),
            Duration::from_secs(2),
            |ws, conn, ctx| {
                conn.execute(
                    "UPDATE resource_tickets SET job_id = 602 WHERE seq = ?1",
                    params![ctx.ticket_seq],
                )
                .unwrap();
                verify_and_stop_workload_teardown_with_tools(ws, conn, ctx, &tools)
            },
        )
        .unwrap();
        assert_eq!(code, EXIT_MAX_RUN_OVERRAN);

        let (seq_a, state_a, fence_a): (i64, String, Option<String>) = conn
            .query_row(
                "SELECT seq, state, fence_reason FROM resource_tickets ORDER BY seq DESC LIMIT 1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(
            state_a, "held",
            "ticket MUST stay fenced when late verification-pass container survives kill (no local GPU PID)"
        );
        assert!(
            fence_a
                .as_deref()
                .is_some_and(|r| r.contains(&cid_2[..12]) && r.contains("still running")),
            "unexpected fence_reason for surviving late container: {fence_a:?}"
        );
        let calls_a = std::fs::read_to_string(&call_log).unwrap();
        let kill_pos = calls_a
            .find(&format!("kill {cid_2}"))
            .expect("late container must receive docker kill fallback");
        let wait_pos = calls_a
            .find(&format!("wait {cid_2}"))
            .expect("late container must receive docker wait");
        let fresh_ps_pos = calls_a[wait_pos..]
            .find("ps --no-trunc --filter label=io.peerswarm.job_id=602")
            .expect("fresh docker ps inventory MUST run after stop/kill/wait before deciding outcome");
        assert!(kill_pos < wait_pos && fresh_ps_pos > 0);
        manual_release(&mut conn, seq_a, true).unwrap();

        // Control case: late `cid_2` dies on `docker kill` -> fresh inventory confirms empty -> clean release!
        let _ = std::fs::remove_file(state_dir.join(format!("stopped_{cid_1}")));
        let _ = std::fs::remove_file(state_dir.join(format!("killed_{cid_2}")));
        let _ = std::fs::remove_file(&call_log);
        std::fs::write(state_dir.join("allow_kill_cid2"), "1").unwrap();

        let sig_b = AtomicI32::new(0);
        let code_b = exec_with_locks_with_teardown(
            &ws,
            &mut conn,
            ExecOptions {
                locks: vec!["gpu1".into()],
                prefer: None,
                pool_allow: Vec::new(),
                exclusive: false,
                wait_secs: 5,
                wait_deadline: None,
                max_run_secs: Some(1),
                no_backfill: false,
                stop_grace_secs: 1,
                is_gate: false,
                preflight: None,
                preflight_at_grant: false,
                preflight_timeout_secs: 10,
                owner: "agy",
                task: Some("item1018-r2-late-killed"),
                branch: None,
                sha: None,
                nice: None,
                wait_fenced: false,
                allow_drained: false,
                command: vec!["sleep".into(), "10".into()],
            },
            &sig_b,
            Duration::from_secs(2),
            Duration::from_secs(2),
            |ws, conn, ctx| {
                conn.execute(
                    "UPDATE resource_tickets SET job_id = 602 WHERE seq = ?1",
                    params![ctx.ticket_seq],
                )
                .unwrap();
                verify_and_stop_workload_teardown_with_tools(ws, conn, ctx, &tools)
            },
        )
        .unwrap();
        assert_eq!(code_b, EXIT_MAX_RUN_OVERRAN);
        let (state_b, fence_b): (String, Option<String>) = conn
            .query_row(
                "SELECT state, fence_reason FROM resource_tickets ORDER BY seq DESC LIMIT 1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(state_b, "released", "cleanly killed late container should release after fresh ps");
        assert_eq!(fence_b, None);
    }

    #[test]
    fn test_item1018_r2_term_trap_exit0_before_supervisor_signal_on_remote_gpu_ticket() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        std::fs::create_dir_all(repo.join("peerswarm.state/work")).unwrap();
        std::fs::write(
            repo.join("peerswarm.toml"),
            r#"
[project]
name = "item1018-r2-remote-gpu"
master = "agy"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"

[resources]
order = ["sparks", "gpu0", "gpu1", "kakapo", "kakapo-gpu", "cassowary-gpu", "export-mem", "build"]

[resources.definitions.sparks]
capacity = 1

[resources.definitions.gpu0]
capacity = 1

[resources.definitions.gpu1]
capacity = 1

[resources.definitions.kakapo]
capacity = 3
ssh_host = "kakapo"

[resources.definitions.kakapo-gpu]
capacity = 1
ssh_host = "kakapo"

[resources.definitions.cassowary-gpu]
capacity = 1
ssh_host = "cassowary"

[resources.definitions.export-mem]
capacity = 1

[resources.definitions.build]
capacity = 2
"#,
        )
        .unwrap();
        let ws = Workspace::load_from_root(repo).unwrap();
        let mut conn = crate::db::open_workspace_db(&ws).unwrap();

        let cid_701 = "7".repeat(64);
        let cid_702 = "8".repeat(64);
        let mock_dir = tmp.path().join("mock-bin-trap");
        let state_dir = tmp.path().join("mock-state-trap");
        std::fs::create_dir_all(&mock_dir).unwrap();
        std::fs::create_dir_all(&state_dir).unwrap();
        let docker_log = state_dir.join("docker.log");

        write_mock_script(
            &mock_dir.join("docker"),
            &format!(
                r#"#!/usr/bin/env bash
set -eu
if [ "${{1:-}}" = "--host" ]; then
  shift 2
fi
sub="${{1:-}}"
shift || true
printf '%s %s\n' "$sub" "$*" >> {docker_log}
case "$sub" in
  ps)
    filter=""
    while [ $# -gt 0 ]; do
      if [ "$1" = "--filter" ]; then filter="$2"; shift 2; else shift; fi
    done
    if [ "$filter" = "label=io.peerswarm.job_id=701" ] && [ ! -f {state_dir}/stopped_{cid_701} ]; then
      echo "{cid_701}|"
    elif [ "$filter" = "label=io.peerswarm.job_id=702" ]; then
      echo "{cid_702}|"
    fi
    ;;
  inspect)
    target="${{@: -1}}"
    case "$target" in
      {cid_701}) echo "{cid_701}|||701||||no|true" ;;
      {cid_702}) echo "{cid_702}|||702||||no|true" ;;
      *) exit 1 ;;
    esac
    ;;
  stop)
    target="${{@: -1}}"
    if [ "$target" = "{cid_701}" ]; then
      touch "{state_dir}/stopped_{cid_701}"
      exit 0
    fi
    exit 1
    ;;
  kill)
    exit 1
    ;;
  wait)
    exit 0
    ;;
  *) exit 0 ;;
esac
"#,
                docker_log = crate::tmux::shell_quote(&docker_log.display().to_string()),
                state_dir = crate::tmux::shell_quote(&state_dir.display().to_string()),
                cid_701 = cid_701,
                cid_702 = cid_702,
            ),
        );
        let tools = TeardownTools::with_mock_dir(&mock_dir, tmp.path().join("proc-empty"));

        // --- Case 1: Full local `job stop` flow (`retain_local_hardware_on_stop` + `cancel_requested = 1`)
        // on a `kakapo-gpu` (`*-gpu`) ticket where the child traps SIGTERM and exits 0 BEFORE the
        // supervisor ever observes its own signal (`sig_flag` stays 0!). ---
        conn.execute(
            "INSERT INTO jobs (id, name, unit_name, workdir, command, log_path, exit_file, started_at, exec_mode)
             VALUES (701, 'trap701', 'peerswarm-trap701.service', '.', 'trap-child', 'log', 'exit', CURRENT_TIMESTAMP, 'local')",
            [],
        )
        .unwrap();

        let ready_1 = tmp.path().join("child1.pid");
        let ready_1_w = ready_1.clone();
        let ws_w1 = ws.clone();
        let stopper_1 = thread::spawn(move || {
            let dl = Instant::now() + Duration::from_secs(5);
            let child_pid: i32 = loop {
                if let Ok(text) = std::fs::read_to_string(&ready_1_w) {
                    if let Ok(pid) = text.trim().parse::<i32>() {
                        break pid;
                    }
                }
                assert!(Instant::now() < dl, "timed out waiting for trap child 1 PID");
                thread::sleep(Duration::from_millis(15));
            };
            let mut wconn = crate::db::open_workspace_db(&ws_w1).unwrap();
            let seq: i64 = wconn
                .query_row(
                    "SELECT seq FROM resource_tickets WHERE state = 'held' ORDER BY seq DESC LIMIT 1",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            let tx = wconn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .unwrap();
            tx.execute(
                "UPDATE resource_tickets SET job_id = 701 WHERE seq = ?1",
                params![seq],
            )
            .unwrap();
            tx.execute(
                "UPDATE jobs SET cancel_requested = 1, terminate_requested = 1 WHERE id = 701",
                [],
            )
            .unwrap();
            let retained = crate::jobs::retain_local_hardware_on_stop(&tx, 701).unwrap();
            assert_eq!(
                retained, 1,
                "retain_local_hardware_on_stop MUST pre-fence held *-gpu ticket"
            );
            tx.commit().unwrap();
            // Signal ONLY the child (NOT the supervisor): child traps TERM and exits 0!
            unsafe {
                libc::kill(child_pid, libc::SIGTERM);
            }
        });

        let sig_1 = AtomicI32::new(0);
        let mut teardown_ran_1 = false;
        let code_1 = exec_with_locks_with_teardown(
            &ws,
            &mut conn,
            ExecOptions {
                locks: vec!["kakapo-gpu".into()],
                prefer: None,
                pool_allow: Vec::new(),
                exclusive: false,
                wait_secs: 5,
                wait_deadline: None,
                max_run_secs: None,
                no_backfill: false,
                stop_grace_secs: 2,
                is_gate: false,
                preflight: None,
                preflight_at_grant: false,
                preflight_timeout_secs: 10,
                owner: "agy",
                task: Some("item1018-r2-trap-prefenced"),
                branch: None,
                sha: None,
                nice: None,
                wait_fenced: false,
                allow_drained: false,
                command: vec![
                    "bash".into(),
                    "-c".into(),
                    format!(
                        "trap 'exit 0' TERM; echo $$ > {}; while true; do sleep 0.05; done",
                        crate::tmux::shell_quote(&ready_1.display().to_string())
                    ),
                ],
            },
            &sig_1,
            Duration::from_secs(2),
            Duration::from_secs(3),
            |ws, conn, ctx| {
                teardown_ran_1 = true;
                verify_and_stop_workload_teardown_with_tools(ws, conn, ctx, &tools)
            },
        )
        .unwrap();
        stopper_1.join().unwrap();
        assert_eq!(code_1, 0);
        assert!(
            teardown_ran_1,
            "durable cancellation MUST force teardown even when TERM-trapping child exits 0 before supervisor signal"
        );
        let dlog_1 = std::fs::read_to_string(&docker_log).unwrap();
        assert!(
            dlog_1.contains(&format!("stop -t ")) && dlog_1.contains(&cid_701),
            "labelled container for cancelled job #701 MUST be stopped:\n{dlog_1}"
        );
        let (seq_1, state_1, fenced_1, reason_1): (i64, String, Option<i64>, Option<String>) = conn
            .query_row(
                "SELECT seq, state, fenced_job_id, fence_reason FROM resource_tickets ORDER BY seq DESC LIMIT 1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .unwrap();
        assert_eq!(state_1, "held", "pre-fenced *-gpu ticket MUST remain held");
        assert_eq!(fenced_1, Some(701), "*-gpu ticket MUST retain fenced_job_id=701");
        assert_eq!(reason_1, None, "provisional teardown marker clears once container check succeeds");
        manual_release(&mut conn, seq_1, true).unwrap();

        // --- Case 2: Atomic cancellation guard WITHOUT pre-fence (`fenced_job_id = NULL`,
        // `jobs.cancel_requested = 1`) on `kakapo-gpu` where container survives kill -> MUST
        // refuse ordinary release, run teardown, and fence ticket! ---
        conn.execute(
            "INSERT INTO jobs (id, name, unit_name, workdir, command, log_path, exit_file, started_at, exec_mode)
             VALUES (702, 'trap702', 'peerswarm-trap702.service', '.', 'trap-child', 'log', 'exit', CURRENT_TIMESTAMP, 'local')",
            [],
        )
        .unwrap();
        let ready_2 = tmp.path().join("child2.pid");
        let ready_2_w = ready_2.clone();
        let ws_w2 = ws.clone();
        let stopper_2 = thread::spawn(move || {
            let dl = Instant::now() + Duration::from_secs(5);
            let child_pid: i32 = loop {
                if let Ok(text) = std::fs::read_to_string(&ready_2_w) {
                    if let Ok(pid) = text.trim().parse::<i32>() {
                        break pid;
                    }
                }
                assert!(Instant::now() < dl, "timed out waiting for trap child 2 PID");
                thread::sleep(Duration::from_millis(15));
            };
            let mut wconn = crate::db::open_workspace_db(&ws_w2).unwrap();
            let seq: i64 = wconn
                .query_row(
                    "SELECT seq FROM resource_tickets WHERE state = 'held' ORDER BY seq DESC LIMIT 1",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            let tx = wconn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .unwrap();
            tx.execute(
                "UPDATE resource_tickets SET job_id = 702 WHERE seq = ?1",
                params![seq],
            )
            .unwrap();
            tx.execute(
                "UPDATE jobs SET cancel_requested = 1 WHERE id = 702",
                [],
            )
            .unwrap();
            tx.commit().unwrap();
            unsafe {
                libc::kill(child_pid, libc::SIGTERM);
            }
        });

        let sig_2 = AtomicI32::new(0);
        let mut teardown_ran_2 = false;
        let code_2 = exec_with_locks_with_teardown(
            &ws,
            &mut conn,
            ExecOptions {
                locks: vec!["kakapo-gpu".into()],
                prefer: None,
                pool_allow: Vec::new(),
                exclusive: false,
                wait_secs: 5,
                wait_deadline: None,
                max_run_secs: None,
                no_backfill: false,
                stop_grace_secs: 1,
                is_gate: false,
                preflight: None,
                preflight_at_grant: false,
                preflight_timeout_secs: 10,
                owner: "agy",
                task: Some("item1018-r2-trap-unprefenced"),
                branch: None,
                sha: None,
                nice: None,
                wait_fenced: false,
                allow_drained: false,
                command: vec![
                    "bash".into(),
                    "-c".into(),
                    format!(
                        "trap 'exit 0' TERM; echo $$ > {}; while true; do sleep 0.05; done",
                        crate::tmux::shell_quote(&ready_2.display().to_string())
                    ),
                ],
            },
            &sig_2,
            Duration::from_secs(2),
            Duration::from_secs(2),
            |ws, conn, ctx| {
                teardown_ran_2 = true;
                verify_and_stop_workload_teardown_with_tools(ws, conn, ctx, &tools)
            },
        )
        .unwrap();
        stopper_2.join().unwrap();
        assert_eq!(code_2, 0);
        assert!(teardown_ran_2, "atomic release guard must redirect cancelled job to teardown");
        let (seq_2, state_2, reason_2): (i64, String, Option<String>) = conn
            .query_row(
                "SELECT seq, state, fence_reason FROM resource_tickets ORDER BY seq DESC LIMIT 1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(
            state_2, "held",
            "atomic cancellation guard MUST prevent release and fence *-gpu ticket when container survives"
        );
        assert!(
            reason_2
                .as_deref()
                .is_some_and(|r| r.contains(&cid_702[..12]) && r.contains("still running")),
            "expected surviving container fence_reason, got: {reason_2:?}"
        );
        manual_release(&mut conn, seq_2, true).unwrap();
    }

    #[test]
    fn test_item1018_r3_canceled_queued_remote_gpu_and_export_mem_waiters_never_grant() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        std::fs::create_dir_all(repo.join("peerswarm.state/work")).unwrap();
        std::fs::write(
            repo.join("peerswarm.toml"),
            r#"
[project]
name = "item1018-r3-grant-guard"
master = "agy"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"

[resources]
order = ["sparks", "gpu0", "gpu1", "kakapo", "kakapo-gpu", "export-mem", "build"]

[resources.definitions.sparks]
capacity = 1

[resources.definitions.gpu0]
capacity = 1

[resources.definitions.gpu1]
capacity = 1

[resources.definitions.kakapo]
capacity = 3
ssh_host = "kakapo"

[resources.definitions.kakapo-gpu]
capacity = 1
ssh_host = "kakapo"

[resources.definitions.export-mem]
capacity = 1

[resources.definitions.build]
capacity = 2
"#,
        )
        .unwrap();
        let ws = Workspace::load_from_root(repo).unwrap();
        let mut conn = crate::db::open_workspace_db(&ws).unwrap();
        let (pid, ticks) = current_pid_and_ticks();

        // 1. After `retain_local_hardware_on_stop` releases queued `kakapo-gpu` and `export-mem`
        //    waiters (both regular and enclosed-gate paths), neither `can_ticket_grant_now` nor
        //    `try_grant_ticket` may grant them, insert allocations, or flip `released` -> `held`!
        conn.execute(
            "INSERT INTO jobs (id, name, unit_name, workdir, command, log_path, exit_file, started_at, exec_mode)
             VALUES (801, 'queued-cancel-801', 'peerswarm-q801.service', '.', 'true', 'log', 'exit', CURRENT_TIMESTAMP, 'local')",
            [],
        )
        .unwrap();
        for (seq, res) in [(10, "kakapo-gpu"), (11, "export-mem"), (12, "kakapo-gpu")] {
            conn.execute(
                "INSERT INTO resource_tickets (seq, job_id, resources_json, state, pid, pid_start_ticks, created_at)
                 VALUES (?1, 801, ?2, 'queued', ?3, ?4, CURRENT_TIMESTAMP)",
                params![seq, serde_json::json!([res]).to_string(), pid, ticks],
            )
            .unwrap();
        }
        {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .unwrap();
            tx.execute(
                "UPDATE jobs SET cancel_requested = 1, terminate_requested = 1 WHERE id = 801",
                [],
            )
            .unwrap();
            assert_eq!(crate::jobs::retain_local_hardware_on_stop(&tx, 801).unwrap(), 0);
            tx.commit().unwrap();
        }

        for (seq, res, enclosing_gate) in [
            (10, "kakapo-gpu", None),
            (11, "export-mem", None),
            (12, "kakapo-gpu", Some(999)),
        ] {
            let state_before: String = conn
                .query_row(
                    "SELECT state FROM resource_tickets WHERE seq = ?1",
                    params![seq],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(
                state_before, "released",
                "retain_local_hardware_on_stop must release queued {res} ticket #{seq}"
            );
            assert!(
                !can_ticket_grant_now(
                    &ws,
                    &mut conn,
                    seq,
                    &[res.to_string()],
                    false,
                    false,
                    Some(30),
                    false,
                    5,
                    &HashSet::new(),
                )
                .unwrap()
                .0,
                "can_ticket_grant_now must return false for canceled/released {res} ticket #{seq}"
            );
            let grant = try_grant_ticket(
                &ws,
                &mut conn,
                seq,
                &[res.to_string()],
                false,
                false,
                Some(30),
                false,
                5,
                &HashSet::new(),
                enclosing_gate,
                None,
            )
            .unwrap()
            .0;
            assert!(
                grant.is_none(),
                "try_grant_ticket MUST NOT grant canceled/released {res} ticket #{seq} (enclosing={enclosing_gate:?})"
            );
            let state_after: String = conn
                .query_row(
                    "SELECT state FROM resource_tickets WHERE seq = ?1",
                    params![seq],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(
                state_after, "released",
                "released {res} ticket #{seq} MUST NEVER flip back to held"
            );
        }

        // 2. Even if a ticket is STILL `state = 'queued'` when `jobs.cancel_requested = 1`
        //    (e.g. waiter racing cancellation before/without state flip), `ticket_is_canceled_local_hardware`
        //    must reject `kakapo-gpu` and `export-mem` as well!
        conn.execute(
            "INSERT INTO jobs (id, name, unit_name, workdir, command, log_path, exit_file, started_at, exec_mode, cancel_requested)
             VALUES (802, 'queued-cancel-802', 'peerswarm-q802.service', '.', 'true', 'log', 'exit', CURRENT_TIMESTAMP, 'local', 1)",
            [],
        )
        .unwrap();
        for (seq, res) in [(20, "kakapo-gpu"), (21, "export-mem")] {
            conn.execute(
                "INSERT INTO resource_tickets (seq, job_id, resources_json, state, pid, pid_start_ticks, created_at)
                 VALUES (?1, 802, ?2, 'queued', ?3, ?4, CURRENT_TIMESTAMP)",
                params![seq, serde_json::json!([res]).to_string(), pid, ticks],
            )
            .unwrap();
            assert!(
                try_grant_ticket(
                    &ws,
                    &mut conn,
                    seq,
                    &[res.to_string()],
                    false,
                    false,
                    Some(30),
                    false,
                    5,
                    &HashSet::new(),
                    None,
                    None,
                )
                .unwrap()
                .0
                .is_none(),
                "queued {res} ticket #{seq} for canceled local job MUST NOT be granted"
            );
        }

        // 3. Defense-in-depth: an already-`released` ticket (even without job cancellation) MUST
        //    NEVER be flipped back to `held` by `try_grant_ticket` (regular or enclosed-gate).
        for (seq, res, enclosing_gate) in [(30, "build", None), (31, "build", Some(999))] {
            conn.execute(
                "INSERT INTO resource_tickets (seq, resources_json, state, pid, pid_start_ticks, created_at, released_at)
                 VALUES (?1, ?2, 'released', ?3, ?4, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)",
                params![seq, serde_json::json!([res]).to_string(), pid, ticks],
            )
            .unwrap();
            assert!(
                try_grant_ticket(
                    &ws,
                    &mut conn,
                    seq,
                    &[res.to_string()],
                    false,
                    false,
                    Some(30),
                    false,
                    5,
                    &HashSet::new(),
                    enclosing_gate,
                    None,
                )
                .unwrap()
                .0
                .is_none(),
                "already-released ticket #{seq} MUST NOT be granted"
            );
            let st: String = conn
                .query_row(
                    "SELECT state FROM resource_tickets WHERE seq = ?1",
                    params![seq],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(st, "released");
        }

        let total_allocs: i64 = conn
            .query_row("SELECT COUNT(*) FROM resource_allocations", [], |r| r.get(0))
            .unwrap();
        assert_eq!(
            total_allocs, 0,
            "ZERO resource_allocations may be inserted for canceled/released waiters"
        );
    }

    #[test]
    fn supervise_child_preserves_sigkill_exit_137() {
        let mut cmd = Command::new("bash");
        cmd.args(["-c", "kill -KILL $$"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        unsafe {
            cmd.pre_exec(|| {
                libc::setpgid(0, 0);
                Ok(())
            });
        }
        let mut child = cmd.spawn().expect("spawn sigkill child");
        let sig_flag = AtomicI32::new(0);
        let outcome = supervise_child_with_timeouts(
            &mut child,
            Some(10),
            Instant::now(),
            2,
            Duration::from_secs(2),
            &sig_flag,
            None,
            || {},
        )
        .expect("supervise child");
        assert_eq!(
            outcome.exit_code, 137,
            "SIGKILL child exit must stay 137, never masked to 1"
        );
        assert!(!outcome.overran);
        assert!(!outcome.signaled);
    }
}

#[cfg(test)]
#[path = "resource_pool_tests.rs"]
mod pool_tests;
