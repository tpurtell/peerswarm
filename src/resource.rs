use crate::config::Workspace;
use crate::db::log_event;
use crate::models::{now_epoch, now_iso, ResourceTicket};
use crate::proc_util::{
    ancestor_pids, current_pid_and_ticks, is_process_alive, set_nice, signal_process_group,
};
pub use crate::server_fence_schema::{get_server_fence, LockEnforcementMode, ServerFenceRecord};
use crate::server_fence_schema::{
    is_ticket_enforced_server_in_db, validate_locks_in_catalog, validate_server_lock_enforcement,
    ResourceInvocationMode, V25_GRANT_PROTOCOL,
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
    pub runner_id: Option<&'a str>,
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

/// Remove tickets and allocations belonging to dead or PID-recycled processes.
pub fn reap_dead_tickets(conn: &mut Connection) -> Result<usize> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let count = reap_dead_in_tx(&tx)?;
    tx.commit()?;
    Ok(count)
}

fn reap_dead_in_tx(tx: &rusqlite::Transaction<'_>) -> Result<usize> {
    let live_rows: Vec<(i64, i64, i64, String, Option<i64>, i64, i64)> = {
        let mut stmt = tx.prepare(
            "SELECT seq, pid, pid_start_ticks, state, fenced_job_id, ever_allocated, ever_armed
               FROM resource_tickets
              WHERE state IN ('queued', 'held')",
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
            ))
        })?;
        mapped.collect::<rusqlite::Result<Vec<_>>>()?
    };
    let now = now_iso();
    let mut reaped = 0usize;
    for (seq, pid, ticks, state, fenced_job_id, ever_allocated, ever_armed) in live_rows {
        if !is_process_alive(pid, ticks) {
            if state == "held" && fenced_job_id.is_some() {
                // Durably fenced remote ticket: NEVER reap allocations solely because the local
                // supervisor PID died. Clear `release_by_epoch` so bounded backfill never assumes
                // a release deadline while remote termination is unconfirmed.
                tx.execute(
                    "UPDATE resource_tickets SET release_by_epoch = NULL WHERE seq = ?1 AND release_by_epoch IS NOT NULL",
                    params![seq],
                )?;
                continue;
            }
            let is_server = is_ticket_enforced_server_in_db(tx, seq)?;
            if is_server {
                if state == "queued" {
                    // Binding Note Point 1 + Supplement 1: a queued server ticket may only be
                    // reaped if it was NEVER allocated, NEVER armed, has zero allocations, and has
                    // no active fence record.
                    let has_alloc: bool = tx
                        .query_row(
                            "SELECT 1 FROM resource_allocations WHERE ticket_seq = ?1 LIMIT 1",
                            params![seq],
                            |_| Ok(true),
                        )
                        .optional()?
                        .unwrap_or(false);
                    let has_active_fence: bool = tx
                        .query_row(
                            "SELECT 1 FROM server_fences WHERE ticket_seq = ?1 AND fence_state != 'pre_arm_cancelled' LIMIT 1",
                            params![seq],
                            |_| Ok(true),
                        )
                        .optional()?
                        .unwrap_or(false);
                    if ever_allocated == 0 && ever_armed == 0 && !has_alloc && !has_active_fence {
                        tx.execute(
                            "UPDATE resource_tickets
                                SET state = 'released',
                                    released_at = ?1,
                                    release_by_epoch = NULL,
                                    cancel_reason = COALESCE(cancel_reason, 'queued_owner_dead')
                              WHERE seq = ?2 AND state = 'queued'",
                            params![now, seq],
                        )?;
                        reaped += 1;
                    }
                    continue;
                }

                // Held server ticket: NEVER blindly release! Only a never-armed, uncontacted
                // `pending_check` ticket may be cancelled atomically via `pre_arm_cancel`.
                if ever_armed == 0 {
                    if let Some(fence) = get_server_fence(tx, seq)? {
                        if fence.fence_state == "pending_check" && !fence.host_contacted {
                            pre_arm_cancel_server_ticket_in_tx(tx, seq, "owner_dead")?;
                            reaped += 1;
                            continue;
                        }
                    }
                }
                // Armed, cleaning, host-contacted, or missing fence row: hold allocations, clear
                // `release_by_epoch` so backfill never assumes a bogus deadline, and emit a
                // deduplicated `resource.fence_held` alert ONCE via O(1) PK update on
                // `server_fences.fence_held_alerted_at` (Review #378 I2: zero full-table scan of
                // `events` while holding the SQLite write lock!).
                let cleared_deadline = tx.execute(
                    "UPDATE resource_tickets SET release_by_epoch = NULL WHERE seq = ?1 AND release_by_epoch IS NOT NULL",
                    params![seq],
                )?;
                let fence_opt = get_server_fence(tx, seq)?;
                if let Some(ref f) = fence_opt {
                    if (f.fence_state == "confirmed_clean" && f.cleanup_confirmed_at.is_some())
                        || (f.fence_state == "pre_arm_cancelled"
                            && ever_armed == 0
                            && !f.host_contacted)
                    {
                        tx.execute(
                            "DELETE FROM resource_allocations WHERE ticket_seq = ?1",
                            params![seq],
                        )?;
                        tx.execute(
                            "UPDATE resource_tickets
                                SET state = 'released',
                                    released_at = ?1,
                                    release_by_epoch = NULL,
                                    fenced_job_id = NULL
                              WHERE seq = ?2",
                            params![now, seq],
                        )?;
                        reaped += 1;
                        continue;
                    }
                }
                let should_alert = match fence_opt {
                    Some(ref f) => {
                        if f.fence_held_alerted_at.is_none()
                            && !matches!(
                                f.fence_state.as_str(),
                                "confirmed_clean" | "pre_arm_cancelled"
                            )
                        {
                            tx.execute(
                                "UPDATE server_fences
                                    SET fence_held_alerted_at = ?1,
                                        updated_at = ?1
                                  WHERE ticket_seq = ?2
                                    AND fence_held_alerted_at IS NULL",
                                params![now, seq],
                            )? == 1
                        } else {
                            false
                        }
                    }
                    // Missing fence row fallback: alert only when clearing release_by_epoch (O(1) PK).
                    None => cleared_deadline == 1,
                };
                if should_alert {
                    let details = serde_json::json!({
                        "ticket_seq": seq,
                        "source": "reap_dead_owner",
                        "pid": pid,
                    });
                    let fence_state_desc = fence_opt
                        .map(|f| f.fence_state)
                        .unwrap_or_else(|| "<missing>".to_string());
                    let summary = format!(
                        "Owner PID {pid} died while holding enforced server ticket #{seq} (fence_state={fence_state_desc}, ever_armed={ever_armed}); keeping lock held pending confirmed cleanup"
                    );
                    eprintln!("peerswarm resource: {summary}");
                    log_event(tx, "resource.fence_held", "system", &summary, Some(&details))?;
                }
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
    InsideGate(i64),
    Refused(String),
}

fn check_nesting_in_tx(
    tx: &rusqlite::Transaction<'_>,
    requested: &[String],
) -> Result<NestCheck> {
    let my_pid = std::process::id() as i64;
    let ancestors: HashSet<(i64, i64)> = ancestor_pids(my_pid).into_iter().collect();

    let held_tickets = load_tickets_by_state_in_tx(tx, "held")?;
    let mut enclosing_gate: Option<i64> = None;

    for t in &held_tickets {
        if !ancestors.contains(&(t.pid, t.pid_start_ticks)) {
            continue;
        }
        if !t.is_gate {
            let bf_note = t
                .backfilled_ahead_of
                .map(|b| format!(" (backfilled ahead of ticket #{b})"))
                .unwrap_or_default();
            return Ok(NestCheck::Refused(format!(
                "refusing nested lock acquisition for {:?}: ancestor PID {} already holds non-gate ticket #{} on {:?}{bf_note}; request all needed locks in the outer call",
                requested, t.pid, t.seq, t.resources
            )));
        }
        // Enclosing gate: every requested resource must be declared by the enclosing gate,
        // and enforced_server locks cannot be nested inside a gate in v1 (Review #375 I2:
        // nested gate tickets own zero resource_allocations rows and can never be armed).
        for req in requested {
            if !t.resources.contains(req) {
                return Ok(NestCheck::Refused(format!(
                    "refusing nested lock '{}' inside enclosing gate ticket #{} which only declares {:?}",
                    req, t.seq, t.resources
                )));
            }
            let req_mode: Option<String> = tx
                .query_row(
                    "SELECT enforcement_mode FROM resource_lock_catalog WHERE resource = ?1",
                    params![req],
                    |r| r.get(0),
                )
                .optional()?;
            if req_mode.as_deref() == Some(LockEnforcementMode::EnforcedServer.as_str()) {
                return Ok(NestCheck::Refused(format!(
                    "refusing nested enforced_server lock '{}' inside enclosing gate ticket #{}: \
                     enforced server locks cannot be nested inside a gate in v1 (acquire enforced \
                     server locks directly in a top-level registered runner)",
                    req, t.seq
                )));
            }
        }
        enclosing_gate = Some(t.seq);
    }

    Ok(match enclosing_gate {
        Some(seq) => NestCheck::InsideGate(seq),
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
    acquire_ticket_with_runner(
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
        meta,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn acquire_ticket_with_runner(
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
    runner_id: Option<&str>,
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
    let rec_runner = clean_opt_meta(runner_id);

    // Enqueue atomically after checking nesting
    let (seq, enclosing_gate_seq) = {
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        // Review #370 `[IMPORTANT 5]`: fail closed with a clear user-facing error before INSERT
        // if any lock name is not registered in `resource_lock_catalog`.
        validate_locks_in_catalog(&tx, &canonical)?;
        reap_dead_in_tx(&tx)?;
        let gate_seq = match check_nesting_in_tx(&tx, &canonical)? {
            NestCheck::Clean => None,
            NestCheck::InsideGate(g) => Some(g),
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
                job_id, task, branch, sha, grant_protocol, created_at
            ) VALUES (?1, ?2, ?3, 'queued', ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16)",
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
                V25_GRANT_PROTOCOL,
                now_iso()
            ],
        )?;
        let seq = tx.last_insert_rowid();
        tx.commit()?;
        (seq, gate_seq)
    };

    let deadline = Instant::now() + Duration::from_secs(wait_secs);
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

    loop {
        let sig = RECEIVED_SIGNAL.load(Ordering::SeqCst);
        if sig != 0 {
            let _ = release_ticket_with_reason(conn, seq, "queued_signal");
            return Ok(Err(128 + sig));
        }

        let mut pressure_delayed = false;
        let mut probed_this_iter = false;
        if needs_pressure_check {
            // Only probe host PSI when slots are physically free & FIFO/backfill allows this
            // ticket to grant right now (zero SSH traffic while queued behind held slots!).
            let ready_for_grant = can_ticket_grant_now(
                ws,
                conn,
                seq,
                &canonical,
                exclusive,
                is_gate,
                max_run_secs,
                no_backfill,
                stop_grace_secs,
                &gate_ancestors,
            )?;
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
                            let _ = release_ticket_with_reason(conn, seq, "queued_signal");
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
            let _ = release_ticket_with_reason(conn, seq, "queued_signal");
            return Ok(Err(128 + sig_after_probe));
        }

        // Review #216 (N2): ALWAYS re-check `--wait` deadline after a probe and BEFORE granting so
        // a slow probe can never grant a lease after `--wait` has already expired (while preserving
        // single-shot `--wait 0` semantics for non-probed locks).
        if probed_this_iter && Instant::now() >= deadline {
            let _ = release_ticket_with_reason(conn, seq, "queued_timeout");
            eprintln!(
                "peerswarm resource: timed out after {}s waiting for {:?}",
                wait_secs, canonical
            );
            return Ok(Err(EXIT_WAIT_TIMEOUT));
        }

        if !pressure_delayed {
            let attempt = try_grant_ticket(
                ws,
                conn,
                seq,
                &canonical,
                exclusive,
                is_gate,
                max_run_secs,
                no_backfill,
                stop_grace_secs,
                &gate_ancestors,
                enclosing_gate_seq,
                rec_runner.as_deref(),
            )?;
            if let Some(grant) = attempt {
                return Ok(Ok(grant));
            }
        }

        if Instant::now() >= deadline {
            let _ = release_ticket_with_reason(conn, seq, "queued_timeout");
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
            thread::sleep(sleep_dur);
        }
    }
}

/// Fast read-only eligibility check (mirrors `try_grant_ticket` without mutating SQLite) so
/// pressure-checked tickets only probe local/remote PSI when a slot is actually ready to grant.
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
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    reap_dead_in_tx(&tx)?;
    let held = load_tickets_by_state_in_tx(&tx, "held")?;
    let queued = load_tickets_by_state_in_tx(&tx, "queued")?;
    let allocs = load_allocations_in_tx(&tx)?;
    tx.commit()?;

    for res in canonical {
        let cap = ws.resource_capacity(res) as i64;
        let used: HashSet<i64> = allocs
            .values()
            .filter_map(|m| m.get(res))
            .flatten()
            .copied()
            .collect();
        if exclusive {
            if !used.is_empty() {
                return Ok(false);
            }
        } else if (0..cap).all(|s| used.contains(&s)) {
            return Ok(false);
        }
    }

    let older_overlapping: Vec<&ResourceTicket> = queued
        .iter()
        .filter(|t| {
            t.seq < seq
                && !gate_ancestors.contains(&t.seq)
                && t.resources.iter().any(|r| canonical.contains(r))
        })
        .collect();
    if older_overlapping.is_empty() {
        return Ok(true);
    }
    if is_gate || no_backfill {
        return Ok(false);
    }
    let now_ep = now_epoch();
    let hard_margin = stop_grace_secs as f64 + 5.0;
    let Some(my_rel) = max_run_secs.map(|m| now_ep + m as f64 + hard_margin) else {
        return Ok(false);
    };
    let w_map = compute_blocking_deadlines(ws, &held, &queued, &allocs, seq, now_ep);
    for older in &older_overlapping {
        match w_map.get(&older.seq).copied().flatten() {
            Some(deadline) if my_rel <= deadline => {}
            _ => return Ok(false),
        }
    }
    Ok(true)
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
    runner_id: Option<&str>,
) -> Result<Option<GrantInfo>> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    reap_dead_in_tx(&tx)?;
    let is_server_grant = is_ticket_enforced_server_in_db(&tx, seq)?;

    // Inside an enclosing gate, the gate already holds our turn on the declared resources!
    if enclosing_gate_seq.is_some() {
        if is_server_grant {
            bail!(
                "refusing nested enclosing-gate grant on enforced_server ticket #{seq}: \
                 enforced server locks require direct allocation ownership and cannot be nested inside a gate"
            );
        }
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

    // 1. Check whether slots are physically available for every requested resource right now.
    let mut chosen_slots: BTreeMap<String, Vec<i64>> = BTreeMap::new();
    for res in canonical {
        let cap = ws.resource_capacity(res) as i64;
        let used: HashSet<i64> = allocs
            .values()
            .filter_map(|m| m.get(res))
            .flatten()
            .copied()
            .collect();
        if exclusive {
            if !used.is_empty() {
                tx.commit()?;
                return Ok(None);
            }
            chosen_slots.insert(res.clone(), (0..cap).collect());
        } else {
            let free = (0..cap).find(|s| !used.contains(s));
            match free {
                Some(slot) => {
                    chosen_slots.insert(res.clone(), vec![slot]);
                }
                None => {
                    tx.commit()?;
                    return Ok(None);
                }
            }
        }
    }

    // 2. Check older overlapping queued tickets (FIFO + bounded backfill).
    let older_overlapping: Vec<&ResourceTicket> = queued
        .iter()
        .filter(|t| {
            t.seq < seq
                && !gate_ancestors.contains(&t.seq)
                && t.resources.iter().any(|r| canonical.contains(r))
        })
        .collect();

    let now_ep = now_epoch();
    let hard_margin = stop_grace_secs as f64 + 5.0;
    let release_by = if no_backfill {
        None
    } else {
        max_run_secs.map(|m| now_ep + m as f64 + hard_margin)
    };
    let mut backfilled_ahead_of: Option<i64> = None;

    if !older_overlapping.is_empty() {
        // Only bounded, non-gate requests may backfill ahead of older tickets.
        let Some(my_rel) = release_by else {
            tx.commit()?;
            return Ok(None);
        };
        if is_gate {
            tx.commit()?;
            return Ok(None);
        }

        // Compute blocking deadline W(T) in ticket order for all older queued tickets
        let w_map = compute_blocking_deadlines(ws, &held, &queued, &allocs, seq, now_ep);
        for older in &older_overlapping {
            match w_map.get(&older.seq).copied().flatten() {
                Some(deadline) if my_rel <= deadline => {}
                _ => {
                    tx.commit()?;
                    return Ok(None);
                }
            }
        }
        backfilled_ahead_of = Some(older_overlapping[0].seq);
    }

    // 3. Grant atomically!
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
    if is_server_grant {
        tx.execute(
            "INSERT INTO server_fences (
                ticket_seq, fence_state, host_contacted, runner_id, created_at, updated_at
             ) VALUES (?1, 'pending_check', 0, ?2, ?3, ?3)",
            params![seq, runner_id, granted_at],
        )?;
    }
    let owner: String = tx.query_row(
        "SELECT owner FROM resource_tickets WHERE seq = ?1",
        params![seq],
        |r| r.get(0),
    )?;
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

/// Compute W(T), the earliest time an older queued ticket T could possibly start,
/// preserving the strict no-delay guarantee for bounded backfill.
fn compute_blocking_deadlines(
    ws: &Workspace,
    held: &[ResourceTicket],
    queued: &[ResourceTicket],
    allocs: &HashMap<i64, HashMap<String, Vec<i64>>>,
    before_seq: i64,
    now_ep: f64,
) -> HashMap<i64, Option<f64>> {
    let mut w: HashMap<i64, Option<f64>> = HashMap::new();
    let mut older_queued: Vec<&ResourceTicket> = queued.iter().filter(|t| t.seq < before_seq).collect();
    older_queued.sort_by_key(|t| t.seq);

    for t in &older_queued {
        // Check if any of T's required resources lack free capacity because of held leases
        let mut blocker_deadlines: Vec<Option<f64>> = Vec::new();
        for res in &t.resources {
            let cap = ws.resource_capacity(res);
            let used_count: usize = allocs
                .values()
                .filter_map(|m| m.get(res))
                .map(Vec::len)
                .sum();
            let needs_wait = if t.exclusive { used_count > 0 } else { used_count >= cap };
            if needs_wait {
                for h in held {
                    if h.resources.contains(res) {
                        blocker_deadlines.push(h.release_by_epoch);
                    }
                }
            }
        }
        if !blocker_deadlines.is_empty() {
            // If any blocker is unbounded (None), T may wake any moment -> None (no backfill past T)
            if blocker_deadlines.iter().any(Option::is_none) {
                w.insert(t.seq, None);
            } else {
                let earliest = blocker_deadlines
                    .into_iter()
                    .flatten()
                    .fold(f64::INFINITY, f64::min);
                w.insert(t.seq, Some(earliest));
            }
            continue;
        }

        // All T's resources are physically free; check older queued tickets blocking T
        let mut prev_blockers = Vec::new();
        for prev in &older_queued {
            if prev.seq >= t.seq {
                break;
            }
            if prev.resources.iter().any(|r| t.resources.contains(r)) {
                prev_blockers.push(w.get(&prev.seq).copied().flatten());
            }
        }
        if prev_blockers.is_empty() {
            // T could start right now
            w.insert(t.seq, Some(now_ep));
        } else if prev_blockers.iter().any(Option::is_none) {
            w.insert(t.seq, None);
        } else {
            let earliest = prev_blockers
                .into_iter()
                .flatten()
                .fold(f64::INFINITY, f64::min);
            w.insert(t.seq, Some(earliest));
        }
    }
    w
}

/// Atomically cancel an allocated server ticket still in `pending_check` (`ever_armed = 0` AND
/// `host_contacted = 0`), mutually exclusive with `begin_arming_server_ticket`.
fn pre_arm_cancel_server_ticket_in_tx(
    tx: &rusqlite::Transaction<'_>,
    seq: i64,
    cancel_reason: &str,
) -> Result<()> {
    let reason = cancel_reason.trim();
    if reason.is_empty() {
        bail!("pre_arm_cancel_server_ticket requires a non-empty cancel_reason");
    }
    let row: Option<(String, i64)> = tx
        .query_row(
            "SELECT state, ever_armed FROM resource_tickets WHERE seq = ?1",
            params![seq],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let Some((state, ever_armed)) = row else {
        bail!("server ticket #{seq} not found");
    };
    if state != "held" {
        bail!("cannot pre_arm_cancel server ticket #{seq}: ticket state is '{state}', expected 'held'");
    }
    if ever_armed != 0 {
        bail!(
            "cannot pre_arm_cancel server ticket #{seq}: ticket was already armed (ever_armed = {ever_armed}); confirmed cleanup is required"
        );
    }
    let Some(fence) = get_server_fence(tx, seq)? else {
        bail!("cannot pre_arm_cancel server ticket #{seq}: missing server_fences record");
    };
    if fence.fence_state != "pending_check" {
        bail!(
            "cannot pre_arm_cancel server ticket #{seq}: fence_state is '{}', expected 'pending_check'",
            fence.fence_state
        );
    }
    if fence.host_contacted {
        bail!(
            "cannot pre_arm_cancel server ticket #{seq}: host was already contacted; confirmed cleanup is required"
        );
    }

    let now = now_iso();
    let changed = tx.execute(
        "UPDATE server_fences
            SET fence_state = 'pre_arm_cancelled',
                updated_at = ?1
          WHERE ticket_seq = ?2
            AND fence_state = 'pending_check'
            AND host_contacted = 0",
        params![now, seq],
    )?;
    if changed != 1 {
        bail!(
            "cannot pre_arm_cancel server ticket #{seq}: concurrent state transition prevented pre-arm cancel"
        );
    }
    tx.execute(
        "DELETE FROM resource_allocations WHERE ticket_seq = ?1",
        params![seq],
    )?;
    let ticket_changed = tx.execute(
        "UPDATE resource_tickets
            SET state = 'released',
                released_at = ?1,
                release_by_epoch = NULL,
                cancel_reason = ?2
          WHERE seq = ?3 AND state = 'held'",
        params![now, reason, seq],
    )?;
    if ticket_changed != 1 {
        bail!(
            "cannot pre_arm_cancel server ticket #{seq}: ticket state changed concurrently"
        );
    }
    Ok(())
}

/// Explicitly cancel and release an allocated server ticket still in `pending_check`
/// (`ever_armed = 0`, `host_contacted = 0`) in a single `IMMEDIATE` transaction.
///
/// Mutually exclusive with `begin_arming_server_ticket`: if `arming` won the race, this fails
/// closed and only `confirm_clean_and_release_server_ticket` can release the ticket.
pub fn pre_arm_cancel_server_ticket(
    conn: &mut Connection,
    seq: i64,
    cancel_reason: &str,
) -> Result<()> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    pre_arm_cancel_server_ticket_in_tx(&tx, seq, cancel_reason)?;
    tx.commit()?;
    Ok(())
}

/// Atomically transition a held server ticket from `pending_check` to `arming` (re-checking active
/// allocations in the same `IMMEDIATE` transaction) and set monotone `ever_armed = 1`.
///
/// Mutually exclusive with `pre_arm_cancel_server_ticket`: if `pre_arm_cancel` won the race,
/// this fails closed and cannot arm the ticket.
pub fn begin_arming_server_ticket(
    conn: &mut Connection,
    seq: i64,
    runner_id: Option<&str>,
) -> Result<()> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let row: Option<(String, i64)> = tx
        .query_row(
            "SELECT state, grant_protocol FROM resource_tickets WHERE seq = ?1",
            params![seq],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let Some((state, grant_protocol)) = row else {
        bail!("cannot arm server ticket #{seq}: ticket not found");
    };
    if grant_protocol != V25_GRANT_PROTOCOL {
        bail!(
            "cannot arm server ticket #{seq}: grant_protocol is {grant_protocol}, expected {V25_GRANT_PROTOCOL}"
        );
    }
    if state != "held" {
        bail!("cannot arm server ticket #{seq}: ticket state is '{state}', expected 'held'");
    }
    let alloc_count: i64 = tx.query_row(
        "SELECT COUNT(*) FROM resource_allocations WHERE ticket_seq = ?1",
        params![seq],
        |r| r.get(0),
    )?;
    if alloc_count <= 0 {
        bail!("cannot arm server ticket #{seq}: no active resource_allocations");
    }
    let Some(fence) = get_server_fence(&tx, seq)? else {
        bail!("cannot arm server ticket #{seq}: missing server_fences record");
    };
    if fence.fence_state != "pending_check" {
        bail!(
            "cannot arm server ticket #{seq}: fence_state is '{}', expected 'pending_check'",
            fence.fence_state
        );
    }
    let clean_runner = clean_opt_meta(runner_id);
    let now = now_iso();
    let changed = tx.execute(
        "UPDATE server_fences
            SET fence_state = 'arming',
                runner_id = COALESCE(?1, runner_id),
                updated_at = ?2
          WHERE ticket_seq = ?3 AND fence_state = 'pending_check'",
        params![clean_runner, now, seq],
    )?;
    if changed != 1 {
        bail!("cannot arm server ticket #{seq}: concurrent transition from pending_check");
    }
    // `trg_v25_server_fences_after_arming` sets `ever_armed = 1`; verify in-tx for defense-in-depth.
    let ever_armed: i64 = tx.query_row(
        "SELECT ever_armed FROM resource_tickets WHERE seq = ?1",
        params![seq],
        |r| r.get(0),
    )?;
    if ever_armed != 1 {
        bail!("internal error: ever_armed was not set to 1 when entering arming for ticket #{seq}");
    }
    tx.commit()?;
    Ok(())
}

/// Record that at least one target host has been contacted during `arming`/`armed`.
pub fn mark_server_ticket_host_contacted(conn: &mut Connection, seq: i64) -> Result<()> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let changed = tx.execute(
        "UPDATE server_fences
            SET host_contacted = 1,
                updated_at = ?1
          WHERE ticket_seq = ?2 AND fence_state IN ('arming', 'armed')",
        params![now_iso(), seq],
    )?;
    if changed != 1 {
        let cur = get_server_fence(&tx, seq)?.map(|f| f.fence_state);
        bail!(
            "cannot mark host_contacted on ticket #{seq}: fence_state is {:?}, expected 'arming' or 'armed'",
            cur
        );
    }
    tx.commit()?;
    Ok(())
}

/// Atomically transition a server ticket from `arming` to `armed` (also setting `host_contacted = 1`).
pub fn mark_armed_server_ticket(conn: &mut Connection, seq: i64) -> Result<()> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let changed = tx.execute(
        "UPDATE server_fences
            SET fence_state = 'armed',
                host_contacted = 1,
                updated_at = ?1
          WHERE ticket_seq = ?2 AND fence_state = 'arming'",
        params![now_iso(), seq],
    )?;
    if changed != 1 {
        let cur = get_server_fence(&tx, seq)?.map(|f| f.fence_state);
        bail!(
            "cannot mark server ticket #{seq} armed: fence_state is {:?}, expected 'arming'",
            cur
        );
    }
    tx.commit()?;
    Ok(())
}

/// Atomically transition a server ticket from `arming` or `armed` to `cleaning`, recording
/// `cleanup_started_at` and clearing `release_by_epoch` while teardown is in progress.
pub fn begin_cleanup_server_ticket(conn: &mut Connection, seq: i64) -> Result<()> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let now = now_iso();
    let changed = tx.execute(
        "UPDATE server_fences
            SET fence_state = 'cleaning',
                cleanup_started_at = COALESCE(cleanup_started_at, ?1),
                updated_at = ?1
          WHERE ticket_seq = ?2 AND fence_state IN ('arming', 'armed')",
        params![now, seq],
    )?;
    if changed != 1 {
        let cur = get_server_fence(&tx, seq)?.map(|f| f.fence_state);
        bail!(
            "cannot begin cleanup for server ticket #{seq}: fence_state is {:?}, expected 'arming' or 'armed'",
            cur
        );
    }
    tx.execute(
        "UPDATE resource_tickets SET release_by_epoch = NULL WHERE seq = ?1 AND release_by_epoch IS NOT NULL",
        params![seq],
    )?;
    tx.commit()?;
    Ok(())
}

/// Atomically mark a `cleaning` server ticket as `confirmed_clean` (with `cleanup_confirmed_at`),
/// delete its `resource_allocations`, and release `resource_tickets` in ONE transaction.
pub fn confirm_clean_and_release_server_ticket(conn: &mut Connection, seq: i64) -> Result<()> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let now = now_iso();
    let changed = tx.execute(
        "UPDATE server_fences
            SET fence_state = 'confirmed_clean',
                cleanup_confirmed_at = ?1,
                updated_at = ?1
          WHERE ticket_seq = ?2
            AND fence_state = 'cleaning'
            AND cleanup_started_at IS NOT NULL",
        params![now, seq],
    )?;
    if changed != 1 {
        let cur = get_server_fence(&tx, seq)?.map(|f| f.fence_state);
        bail!(
            "cannot confirm clean for server ticket #{seq}: fence_state is {:?}, expected 'cleaning' with cleanup_started_at",
            cur
        );
    }
    tx.execute(
        "DELETE FROM resource_allocations WHERE ticket_seq = ?1",
        params![seq],
    )?;
    tx.execute(
        "UPDATE resource_tickets
            SET state = 'released',
                released_at = COALESCE(released_at, ?1),
                release_by_epoch = NULL,
                fenced_job_id = NULL
          WHERE seq = ?2 AND state != 'released'",
        params![now, seq],
    )?;
    tx.commit()?;
    Ok(())
}

pub fn release_ticket(conn: &mut Connection, seq: i64) -> Result<()> {
    release_ticket_with_reason(conn, seq, "release")
}

/// Helper used by `exec_with_locks` / `hold_locks` to release a ticket with an explicit audit
/// reason while surfacing/logging any refusal error instead of silently swallowing it (Review #375 I1).
fn release_ticket_logged(conn: &mut Connection, seq: i64, reason: &str) {
    if let Err(err) = release_ticket_with_reason(conn, seq, reason) {
        let summary = format!(
            "Refused releasing ticket #{seq} on '{reason}': {err} (lock remains held pending confirmed cleanup)"
        );
        eprintln!("peerswarm resource: {summary}");
        let details = serde_json::json!({
            "ticket_seq": seq,
            "source": "release_ticket_logged",
            "reason": reason,
        });
        let _ = log_event(conn, "resource.fence_held", "system", &summary, Some(&details));
    }
}

pub fn release_ticket_with_reason(conn: &mut Connection, seq: i64, reason: &str) -> Result<()> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let row: Option<(String, Option<i64>, i64)> = tx
        .query_row(
            "SELECT state, fenced_job_id, ever_armed FROM resource_tickets WHERE seq = ?1",
            params![seq],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    let Some((state, fenced, ever_armed)) = row else {
        tx.commit()?;
        return Ok(());
    };
    if state == "released" {
        tx.commit()?;
        return Ok(());
    }
    if fenced.is_some() {
        // Durably fenced remote ticket: local process exit MUST NOT release the allocation.
        // Clear any bounded release deadline so backfill cannot assume a bogus completion time.
        tx.execute(
            "UPDATE resource_tickets SET release_by_epoch = NULL WHERE seq = ?1",
            params![seq],
        )?;
        tx.commit()?;
        return Ok(());
    }

    if is_ticket_enforced_server_in_db(&tx, seq)? {
        if state == "queued" {
            tx.execute(
                "UPDATE resource_tickets
                    SET state = 'released',
                        released_at = ?1,
                        release_by_epoch = NULL,
                        cancel_reason = COALESCE(cancel_reason, ?2)
                  WHERE seq = ?3 AND state = 'queued'",
                params![now_iso(), reason, seq],
            )?;
            tx.commit()?;
            return Ok(());
        }
        if state == "held" {
            if let Some(fence) = get_server_fence(&tx, seq)? {
                if fence.fence_state == "pending_check" && ever_armed == 0 && !fence.host_contacted {
                    pre_arm_cancel_server_ticket_in_tx(&tx, seq, reason)?;
                    tx.commit()?;
                    return Ok(());
                }
                if fence.fence_state == "confirmed_clean" && fence.cleanup_confirmed_at.is_some() {
                    tx.execute(
                        "DELETE FROM resource_allocations WHERE ticket_seq = ?1",
                        params![seq],
                    )?;
                    tx.execute(
                        "UPDATE resource_tickets
                            SET state = 'released',
                                released_at = COALESCE(released_at, ?1),
                                release_by_epoch = NULL
                          WHERE seq = ?2 AND state != 'released'",
                        params![now_iso(), seq],
                    )?;
                    tx.commit()?;
                    return Ok(());
                }
                bail!(
                    "refusing to release server ticket #{seq} in fence_state '{}' (ever_armed={ever_armed}): confirmed cleanup is required",
                    fence.fence_state
                );
            }
            bail!(
                "refusing to release held server ticket #{seq} without server_fences confirmation"
            );
        }
    }

    tx.execute("DELETE FROM resource_allocations WHERE ticket_seq = ?1", params![seq])?;
    tx.execute(
        "UPDATE resource_tickets SET state = 'released', released_at = ?1 WHERE seq = ?2 AND state != 'released'",
        params![now_iso(), seq],
    )?;
    tx.commit()?;
    Ok(())
}

/// Outcome of attempting to unfence and release a coordinator ticket inside a job finalization
/// transaction (Review #370 `[IMPORTANT 1]`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UnfenceOutcome {
    /// Allocations deleted and ticket transitioned to `'released'`.
    Released,
    /// Ticket is an enforced server ticket whose teardown cleanup is not yet confirmed
    /// (`arming`, `armed`, `cleaning`, `host_contacted = 1`, or missing fence record).
    /// Ticket and allocations remain HELD/FENCED without rolling back job finalization.
    HeldPendingConfirmedCleanup { fence_state: Option<String> },
}

/// Unfence and release a coordinator ticket inside an active SQLite write transaction, returning
/// an explicit `UnfenceOutcome`.
///
/// For `enforced_server` tickets:
/// - `queued` (never allocated/armed): releases cleanly.
/// - `pending_check` with `ever_armed == 0 && !host_contacted`: atomically transitions fence to
///   `'pre_arm_cancelled'` and releases.
/// - `confirmed_clean` with `cleanup_confirmed_at IS NOT NULL`: releases cleanly.
/// - `arming` / `armed` / `cleaning` / `host_contacted = 1` / missing fence: keeps ticket and
///   allocations HELD (clearing `release_by_epoch = NULL` and logging a `resource.fence_held`
///   event) instead of tripping a trigger ABORT that would roll back `finalize_fenced_remote_job_atomic`!
pub fn unfence_and_release_ticket_raw_checked(
    conn: &Connection,
    seq: i64,
    job_id: i64,
) -> Result<UnfenceOutcome> {
    let row: Option<(String, Option<i64>, i64)> = conn
        .query_row(
            "SELECT state, fenced_job_id, ever_armed FROM resource_tickets WHERE seq = ?1",
            params![seq],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    let Some((state, fenced, ever_armed)) = row else {
        return Ok(UnfenceOutcome::Released);
    };
    if let Some(owner_job) = fenced {
        if owner_job != job_id {
            bail!(
                "refusing to unfence ticket #{seq}: fenced to job #{owner_job}, not job #{job_id}"
            );
        }
    }
    if state == "released" {
        return Ok(UnfenceOutcome::Released);
    }

    let mut pre_arm_cancel_reason: Option<&'static str> = None;
    if is_ticket_enforced_server_in_db(conn, seq)? {
        if state == "queued" {
            conn.execute(
                "UPDATE resource_tickets
                    SET fenced_job_id = NULL,
                        state = 'released',
                        released_at = COALESCE(released_at, ?1),
                        release_by_epoch = NULL,
                        cancel_reason = COALESCE(cancel_reason, 'job_finalized')
                  WHERE seq = ?2 AND state = 'queued'",
                params![now_iso(), seq],
            )?;
            return Ok(UnfenceOutcome::Released);
        }

        let fence = get_server_fence(conn, seq)?;
        match fence {
            Some(ref f)
                if f.fence_state == "pending_check" && ever_armed == 0 && !f.host_contacted =>
            {
                let updated = conn.execute(
                    "UPDATE server_fences
                        SET fence_state = 'pre_arm_cancelled',
                            updated_at = ?1
                      WHERE ticket_seq = ?2
                        AND fence_state = 'pending_check'
                        AND host_contacted = 0",
                    params![now_iso(), seq],
                )?;
                if updated != 1 {
                    bail!(
                        "cannot pre_arm_cancel enforced server ticket #{seq} during job #{job_id} \
                         finalization: concurrent state transition prevented pre-arm cancel"
                    );
                }
                pre_arm_cancel_reason = Some("job_finalized");
            }
            Some(ref f)
                if f.fence_state == "confirmed_clean" && f.cleanup_confirmed_at.is_some() => {}
            other => {
                let fence_state = other.map(|f| f.fence_state);
                conn.execute(
                    "UPDATE resource_tickets
                        SET release_by_epoch = NULL
                      WHERE seq = ?1 AND release_by_epoch IS NOT NULL",
                    params![seq],
                )?;
                let state_desc = fence_state.as_deref().unwrap_or("<missing>");
                let summary = format!(
                    "Keeping enforced server ticket #{seq} (job #{job_id}) held in fence_state={state_desc} pending confirmed cleanup"
                );
                eprintln!("peerswarm resource: {summary}");
                let _ = log_event(conn, "resource.fence_held", "system", &summary, None);
                return Ok(UnfenceOutcome::HeldPendingConfirmedCleanup { fence_state });
            }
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
                release_by_epoch = NULL,
                cancel_reason = COALESCE(cancel_reason, ?2)
          WHERE seq = ?3 AND state != 'released'",
        params![now_iso(), pre_arm_cancel_reason, seq],
    )?;
    Ok(UnfenceOutcome::Released)
}

/// Unfence and release a coordinator ticket inside an active SQLite write transaction.
/// Callers MUST invoke this ONLY after remote lifecycle termination is authoritatively confirmed.
/// If the ticket is an armed/cleaning enforced server ticket whose server cleanup is not yet
/// confirmed, keeps the ticket and allocations held rather than aborting job finalization.
pub fn unfence_and_release_ticket_raw(conn: &Connection, seq: i64, job_id: i64) -> Result<()> {
    let _ = unfence_and_release_ticket_raw_checked(conn, seq, job_id)?;
    Ok(())
}

/// Full execution wrapper: preflight -> acquire FIFO/backfill locks -> run CMD in its own process group
/// -> forward SIGTERM/SIGINT/SIGHUP with teardown grace -> enforce --max-run -> release locks.
pub fn exec_with_locks(ws: &Workspace, conn: &mut Connection, opts: ExecOptions<'_>) -> Result<i32> {
    if opts.command.is_empty() {
        bail!("no command specified after `--`");
    }
    // Item #111 per-lock enforcement hook (DEFAULT OFF for all locks):
    // Refuse unregistered `exec` on enforced server-capable locks BEFORE preflight, enqueueing,
    // or arming so unsupported jobs can never strand the FIFO queue.
    let canonical_locks = ws.canonicalize_resources(&opts.locks)?;
    validate_server_lock_enforcement(
        ws,
        conn,
        &canonical_locks,
        ResourceInvocationMode::Exec,
        opts.runner_id,
    )?;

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
    let grant = match acquire_ticket_with_runner(
        ws,
        conn,
        &opts.locks,
        opts.exclusive,
        opts.is_gate,
        opts.wait_secs,
        opts.max_run_secs,
        opts.no_backfill,
        opts.stop_grace_secs,
        opts.owner,
        &cmd_label,
        &ticket_meta,
        opts.runner_id,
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
            release_ticket_logged(conn, seq, "preflight_failed");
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
            release_ticket_logged(conn, seq, "spawn_failed");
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

    let exit_reason = if RECEIVED_SIGNAL.load(Ordering::SeqCst) != 0 {
        "interrupted"
    } else {
        "exit"
    };
    release_ticket_logged(conn, seq, exit_reason);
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

    // Item #111 per-lock enforcement hook (DEFAULT OFF for all locks):
    // Refuse `hold` on enforced server-capable locks BEFORE enqueueing or arming so unsupported
    // jobs can never strand the FIFO queue.
    let canonical_locks = ws.canonicalize_resources(&resolved_locks)?;
    validate_server_lock_enforcement(ws, conn, &canonical_locks, ResourceInvocationMode::Hold, None)?;

    let ticket_meta = TicketMeta {
        task: opts.task,
        branch: opts.branch,
        sha: opts.sha,
    };
    let grant = match acquire_ticket_with_meta(
        ws,
        conn,
        &resolved_locks,
        opts.exclusive,
        opts.is_gate,
        opts.wait_secs,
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

    let hold_reason = if RECEIVED_SIGNAL.load(Ordering::SeqCst) != 0 {
        "interrupted"
    } else {
        "exit"
    };
    release_ticket_logged(conn, grant.ticket_seq, hold_reason);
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
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let row: Option<(String, i64, i64, Option<i64>, i64)> = tx
        .query_row(
            "SELECT state, pid, pid_start_ticks, fenced_job_id, ever_armed FROM resource_tickets WHERE seq = ?1",
            params![seq],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        )
        .ok();
    let Some((state, pid, ticks, fenced_job_id, ever_armed)) = row else {
        bail!("resource ticket #{seq} not found");
    };
    if state == "released" {
        tx.commit()?;
        return Ok(());
    }
    if let Some(job_id) = fenced_job_id {
        if !force {
            bail!(
                "ticket #{seq} is durably fenced to remote job #{job_id}; stop/reconcile the job or pass --force"
            );
        }
    }
    if is_process_alive(pid, ticks) && !force {
        bail!(
            "ticket #{seq} is still owned by live PID {pid}; pass --force to forcibly release"
        );
    }

    if is_ticket_enforced_server_in_db(&tx, seq)? {
        if state == "queued" {
            tx.execute(
                "UPDATE resource_tickets
                    SET fenced_job_id = NULL,
                        state = 'released',
                        released_at = ?1,
                        release_by_epoch = NULL,
                        cancel_reason = COALESCE(cancel_reason, 'manual_cancel')
                  WHERE seq = ?2",
                params![now_iso(), seq],
            )?;
        } else if ever_armed == 0
            && get_server_fence(&tx, seq)?
                .map(|f| f.fence_state == "pending_check" && !f.host_contacted)
                .unwrap_or(false)
        {
            pre_arm_cancel_server_ticket_in_tx(&tx, seq, "manual_cancel")?;
            tx.execute(
                "UPDATE resource_tickets
                    SET fenced_job_id = NULL
                  WHERE seq = ?1 AND fenced_job_id IS NOT NULL",
                params![seq],
            )?;
        } else if get_server_fence(&tx, seq)?
            .map(|f| f.fence_state == "confirmed_clean" && f.cleanup_confirmed_at.is_some())
            .unwrap_or(false)
        {
            tx.execute(
                "DELETE FROM resource_allocations WHERE ticket_seq = ?1",
                params![seq],
            )?;
            tx.execute(
                "UPDATE resource_tickets
                    SET fenced_job_id = NULL,
                        state = 'released',
                        released_at = ?1,
                        release_by_epoch = NULL
                  WHERE seq = ?2",
                params![now_iso(), seq],
            )?;
        } else {
            bail!(
                "refusing manual release of armed/active server ticket #{seq}: server tickets require confirmed cleanup before release (even with --force)"
            );
        }
    } else {
        tx.execute("DELETE FROM resource_allocations WHERE ticket_seq = ?1", params![seq])?;
        tx.execute(
            "UPDATE resource_tickets SET fenced_job_id = NULL, state = 'released', released_at = ?1, release_by_epoch = NULL WHERE seq = ?2",
            params![now_iso(), seq],
        )?;
    }
    log_event(
        &tx,
        "resource.release",
        "operator",
        &format!("Manually released resource ticket #{seq}"),
        None,
    )?;
    tx.commit()?;
    Ok(())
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
}
