//! Best-effort cleanup of canonical job-owned ephemeral containers (PR1).
//! No resource fence or release semantics are changed here. Observing absent
//! containers cannot prove an unsettled Docker launch will never complete.
use crate::config::{parse_pool_count_token, Workspace};
use crate::exclusive_hosts::resource_covered_hosts;
use crate::proc_util::is_process_alive;
use crate::resource::{
    is_provisional_teardown_fence, is_ticket_fenced, load_db_fail_closed_resources,
    resource_requires_fail_closed_teardown_with_set,
};
use crate::{db, jobs, tmux::shell_quote};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::process::{Command, Output};
use std::sync::Mutex;
use std::time::{Duration, Instant};

const SCRIPT: &str = include_str!("ephemeral_cleanup.sh");
pub(crate) const HOOK_TOTAL_SECS: u64 = 25;
const HOOK_KILL_GRACE_SECS: u64 = 2;
const HOOK_TIMEOUT: &str = "23s"; // +2s timeout kill grace: <=25s total.
const SWEEP_INTERVAL: Duration = Duration::from_secs(15);
const MAX_DEFER_INTERVAL: Duration = Duration::from_secs(60 * 60);
const FAILED_DEFER_INTERVAL: Duration = Duration::from_secs(15 * 60);

pub(crate) fn generation(unit: &str) -> Option<&str> {
    let name = unit.strip_suffix(".service").unwrap_or(unit);
    let (prefix, gen) = name.rsplit_once("-r1-")?;
    (!prefix.is_empty()
        && prefix
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
        && gen.len() == 32
        && gen
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)))
    .then_some(gen)
}

pub(crate) fn workspace_id(ws: &Workspace) -> String {
    let canonical = ws
        .state_dir
        .canonicalize()
        .unwrap_or_else(|_| ws.state_dir.clone());
    format!(
        "{:x}",
        Sha256::digest(canonical.as_os_str().as_encoded_bytes())
    )
}

/// systemd-run transient ExecStopPost properties are split with
/// EXTRACT_UNQUOTE|EXTRACT_CUNESCAPE and stored as literal argv over D-Bus.
/// Unlike textual unit files, these properties do not expand percent specifiers.
/// The `:` executable prefix suppresses environment substitution; the complete
/// fixed script is one literal argv for bash.
fn unit_quote(value: &str) -> String {
    let text = value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
        .replace('\r', "\\r")
        .replace('\t', "\\t");
    format!("\"{text}\"")
}

pub(crate) fn stop_post_property(
    ws: &Workspace,
    job_id: i64,
    unit: &str,
    receipt: &str,
) -> Option<String> {
    stop_post_property_with_budget(ws, job_id, unit, receipt, HOOK_TOTAL_SECS)
}

pub(crate) fn stop_post_property_with_budget(
    ws: &Workspace,
    job_id: i64,
    unit: &str,
    receipt: &str,
    total_secs: u64,
) -> Option<String> {
    if crate::config::is_test_env_isolation_active() || crate::tmux::is_test_tmux_isolation_active()
    {
        return None;
    }
    stop_post_argv(&workspace_id(ws), job_id, unit, receipt, total_secs)
}

fn stop_post_argv(
    workspace: &str,
    job_id: i64,
    unit: &str,
    receipt: &str,
    total_secs: u64,
) -> Option<String> {
    let gen = generation(unit)?;
    let timeout_secs = total_secs
        .min(HOOK_TOTAL_SECS)
        .checked_sub(HOOK_KILL_GRACE_SECS)?;
    if timeout_secs == 0 {
        return None;
    }
    let fields = [
        workspace.to_string(),
        job_id.to_string(),
        unit.to_string(),
        gen.to_string(),
        receipt.to_string(),
    ];
    let args = fields
        .iter()
        .map(|v| unit_quote(v))
        .collect::<Vec<_>>()
        .join(" ");
    Some(format!("--property=ExecStopPost=-:/usr/bin/env timeout --kill-after=2s {timeout_secs}s bash -c {} peerswarm-ephemeral cleanup {args}", unit_quote(SCRIPT)))
}

#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd)]
struct Identity {
    id: i64,
    unit: String,
    generation: String,
}

fn parse_inventory(raw: &str) -> Option<BTreeSet<Identity>> {
    raw.lines()
        .map(|line| {
            let mut fields = line.split('|');
            let id: i64 = fields.next()?.parse().ok()?;
            let unit = fields.next()?;
            let gen = fields.next()?;
            if id <= 0
                || generation(unit)? != gen
                || !unit.ends_with(".service")
                || fields.next().is_some()
            {
                return None;
            }
            Some(Identity {
                id,
                unit: unit.to_string(),
                generation: gen.to_string(),
            })
        })
        .collect()
}

/// Run one bounded cleanup/list operation, *only* from the async sweep worker.
/// Remote shell uses the exact same fixed script and literal argv; no remote
/// PeerSwarm binary is required. Host is drawn from the configured worker set.
fn scan_command(
    host: &str,
    mode: &str,
    workspace: &str,
    identity: Option<&Identity>,
) -> std::io::Result<Output> {
    let limit = if mode == "list" { "7s" } else { HOOK_TIMEOUT };
    let mut args = vec![
        "timeout".to_string(),
        "--kill-after=2s".into(),
        limit.into(),
        "bash".into(),
        "-c".into(),
        SCRIPT.into(),
        "peerswarm-ephemeral".into(),
        mode.into(),
        workspace.into(),
    ];
    if let Some(i) = identity {
        args.extend([i.id.to_string(), i.unit.clone(), i.generation.clone()]);
    }
    if host == "local" {
        Command::new(&args[0]).args(&args[1..]).output()
    } else {
        let remote = args
            .iter()
            .map(|arg| shell_quote(arg))
            .collect::<Vec<_>>()
            .join(" ");
        // Local ssh bound includes connection setup and remote script time.
        Command::new("timeout")
            .args([
                "--kill-after=2s",
                "33s",
                "ssh",
                "-n",
                "-o",
                "BatchMode=yes",
                "-o",
                "ConnectTimeout=5",
                "--",
                host,
                &remote,
            ])
            .output()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DeferLog {
    Deferred,
    FailedBackoff,
    CapLogged,
}

#[derive(Default)]
struct Sweep {
    active: bool,
    last: Option<Instant>,
    host_index: usize,
    cursor: HashMap<String, usize>,
    warnings: HashMap<String, String>,
    last_swept: HashMap<String, Instant>,
    last_failed: HashMap<String, Instant>,
    deferred: HashMap<String, DeferLog>,
}
static SWEEP: Mutex<Option<Sweep>> = Mutex::new(None);

fn warn_once_in(ws: &Workspace, state: &Mutex<Option<Sweep>>, key: String, reason: &str) {
    let should_log = {
        let Ok(mut guard) = state.lock() else {
            return;
        };
        let s = guard.get_or_insert_with(Sweep::default);
        if s.warnings.get(&key).is_some_and(|old| old == reason) {
            false
        } else {
            // Keep the process-local alert set bounded. No DB writes in this backstop.
            if s.warnings.len() >= 2048 {
                s.warnings.clear();
            }
            s.warnings.insert(key.clone(), reason.into());
            true
        }
    };
    if should_log {
        db::append_swarm_log(ws, "WARN", "ephemeral-cleanup", &format!("{key}: {reason}"));
    }
}

enum HostLockState {
    Free,
    Exclusive(String),
    Unavailable(&'static str),
}

struct HeldTicket {
    seq: i64,
    resources: Vec<String>,
    allocs: BTreeMap<String, usize>,
    exclusive: bool,
    pid: i64,
    pid_start_ticks: i64,
    fenced_job_id: Option<i64>,
    fence_reason: Option<String>,
}

fn is_held_ticket_active(
    ws: &Workspace,
    db_fail_closed: &std::collections::HashSet<String>,
    t: &HeldTicket,
) -> bool {
    if is_process_alive(t.pid, t.pid_start_ticks) {
        return true;
    }
    if is_provisional_teardown_fence(t.fenced_job_id, t.fence_reason.as_deref()) {
        return t
            .resources
            .iter()
            .any(|r| resource_requires_fail_closed_teardown_with_set(ws, db_fail_closed, r));
    }
    is_ticket_fenced(t.fenced_job_id, t.fence_reason.as_deref())
}

fn format_lock_reason(prefix: &str, resources: &BTreeSet<String>, seqs: &BTreeSet<i64>) -> String {
    let res = resources.iter().cloned().collect::<Vec<_>>().join(", ");
    let ids = seqs
        .iter()
        .map(|s| format!("#{s}"))
        .collect::<Vec<_>>()
        .join(", ");
    let noun = if seqs.len() == 1 { "ticket" } else { "tickets" };
    format!("{prefix}: {res} ({noun} {ids})")
}

fn load_held_tickets(
    ws: &Workspace,
) -> Result<(BTreeMap<i64, HeldTicket>, Vec<i64>, std::collections::HashSet<String>), &'static str> {
    let conn = rusqlite::Connection::open_with_flags(
        &ws.db_path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .map_err(|_| "resource lock state unavailable (db open failed); skipping remote SSH sweep")?;
    conn.busy_timeout(Duration::from_millis(250)).map_err(|_| {
        "resource lock state unavailable (busy_timeout failed); skipping remote SSH sweep"
    })?;
    let db_fail_closed = load_db_fail_closed_resources(&conn);
    let mut stmt = conn
        .prepare(
            "SELECT t.seq, t.resources_json, t.exclusive, t.pid, t.pid_start_ticks,
                    t.fenced_job_id, t.fence_reason, a.resource, a.slot_count
               FROM resource_tickets t
               LEFT JOIN (
                   SELECT ticket_seq, resource, COUNT(*) AS slot_count
                     FROM resource_allocations
                    GROUP BY ticket_seq, resource
               ) a ON a.ticket_seq = t.seq
              WHERE t.state = 'held'
              ORDER BY t.seq ASC",
        )
        .map_err(|_| "resource lock state unavailable (query failed); skipping remote SSH sweep")?;
    let rows = stmt
        .query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, i64>(2)? != 0,
                r.get::<_, i64>(3)?,
                r.get::<_, i64>(4)?,
                r.get::<_, Option<i64>>(5)?,
                r.get::<_, Option<String>>(6)?,
                r.get::<_, Option<String>>(7)?,
                r.get::<_, Option<i64>>(8)?,
            ))
        })
        .map_err(|_| "resource lock state unavailable (scan failed); skipping remote SSH sweep")?;

    let mut by_seq: BTreeMap<i64, HeldTicket> = BTreeMap::new();
    let mut bad_json_seqs = Vec::new();
    for row in rows {
        let (seq, json, exclusive, pid, pid_start_ticks, fenced_job_id, fence_reason, a_res, a_cnt) =
            row.map_err(|_| {
                "resource lock state unavailable (row read failed); skipping remote SSH sweep"
            })?;
        let entry = by_seq.entry(seq).or_insert_with(|| {
            let mut resources = Vec::new();
            match serde_json::from_str::<Vec<String>>(&json) {
                Ok(parsed) => {
                    for r in parsed.into_iter().map(|s| s.trim().to_string()) {
                        if !r.is_empty()
                            && parse_pool_count_token(&r).is_none()
                            && !resources.contains(&r)
                        {
                            resources.push(r);
                        }
                    }
                }
                Err(_) => bad_json_seqs.push(seq),
            }
            HeldTicket {
                seq,
                resources,
                allocs: BTreeMap::new(),
                exclusive,
                pid,
                pid_start_ticks,
                fenced_job_id,
                fence_reason,
            }
        });
        if let Some(res) = a_res.map(|s| s.trim().to_string()).filter(|s| !s.is_empty()) {
            entry.allocs.insert(res.clone(), a_cnt.unwrap_or(0).max(0) as usize);
            if !entry.resources.contains(&res) {
                entry.resources.push(res);
            }
        }
    }
    Ok((by_seq, bad_json_seqs, db_fail_closed))
}

/// Read-only check whether remote `host` currently has an active held exclusive
/// lock (`ticket.exclusive`, `capacity <= 1`, or a single ticket holding all
/// `capacity` slots of a lock covering `host`, plus explicit exclusive unmapped
/// locks). Only `state = 'held'` tickets count; queued and dead unfenced tickets
/// do not. A single malformed `resources_json` row warns and is skipped without
/// halting checks for other rows.
fn host_exclusive_lock(
    ws: &Workspace,
    state: &Mutex<Option<Sweep>>,
    host: &str,
) -> HostLockState {
    if host == "local" {
        return HostLockState::Free;
    }
    let (by_seq, bad_json_seqs, db_fail_closed) = match load_held_tickets(ws) {
        Ok(ok) => ok,
        Err(reason) => return HostLockState::Unavailable(reason),
    };
    for seq in bad_json_seqs {
        warn_once_in(
            ws,
            state,
            format!("ticket #{seq} resources_json"),
            "malformed resources_json; ignoring JSON list for exclusive-lock check",
        );
    }

    let active: Vec<HeldTicket> = by_seq
        .into_values()
        .filter(|t| is_held_ticket_active(ws, &db_fail_closed, t))
        .collect();
    if active.is_empty() {
        return HostLockState::Free;
    }
    let extra_locks: Vec<String> = active
        .iter()
        .flat_map(|t| t.resources.iter().cloned())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let covers = resource_covered_hosts(ws, &extra_locks);
    let target = ws.canonicalize_host_name(host.trim());
    let (mut host_res, mut host_seqs) = (BTreeSet::new(), BTreeSet::new());
    let (mut unmapped_res, mut unmapped_seqs) = (BTreeSet::new(), BTreeSet::new());

    for t in &active {
        for res in &t.resources {
            let covered = covers.get(res).map(Vec::as_slice).unwrap_or(&[]);
            if covered.is_empty() {
                if t.exclusive {
                    unmapped_res.insert(res.clone());
                    unmapped_seqs.insert(t.seq);
                }
            } else if covered.iter().any(|h| h == &target) {
                let cap = ws.resource_capacity(res);
                let slots = t.allocs.get(res).copied().unwrap_or(0);
                if t.exclusive || cap <= 1 || slots >= cap {
                    host_res.insert(res.clone());
                    host_seqs.insert(t.seq);
                }
            }
        }
    }
    if !host_res.is_empty() {
        HostLockState::Exclusive(format_lock_reason("exclusive lock held", &host_res, &host_seqs))
    } else if !unmapped_res.is_empty() {
        HostLockState::Exclusive(format_lock_reason(
            "unmapped exclusive lock held",
            &unmapped_res,
            &unmapped_seqs,
        ))
    } else {
        HostLockState::Free
    }
}

fn record_sweep_clean(state: &Mutex<Option<Sweep>>, host: &str, now: Instant) {
    if let Ok(mut guard) = state.lock() {
        let s = guard.get_or_insert_with(Sweep::default);
        s.last_failed.remove(host);
        s.last_swept.insert(host.into(), now);
    }
}

fn clear_sweep_failure(state: &Mutex<Option<Sweep>>, host: &str) {
    if let Ok(mut guard) = state.lock() {
        if let Some(s) = guard.as_mut() {
            s.last_failed.remove(host);
        }
    }
}

fn record_sweep_failure(state: &Mutex<Option<Sweep>>, host: &str, now: Instant) {
    if let Ok(mut guard) = state.lock() {
        guard
            .get_or_insert_with(Sweep::default)
            .last_failed
            .insert(host.into(), now);
    }
}

#[cfg(test)]
fn sweep_host_with(
    ws: &Workspace,
    host: &str,
    scan: impl FnMut(&str, &str, &str, Option<&Identity>) -> std::io::Result<Output>,
    job_ended: impl FnMut(&crate::models::JobRecord, Instant) -> bool,
) {
    sweep_host_at(ws, host, &SWEEP, Instant::now(), scan, job_ended);
}

fn sweep_host_at(
    ws: &Workspace,
    host: &str,
    state: &Mutex<Option<Sweep>>,
    now: Instant,
    mut scan: impl FnMut(&str, &str, &str, Option<&Identity>) -> std::io::Result<Output>,
    mut job_ended: impl FnMut(&crate::models::JobRecord, Instant) -> bool,
) {
    if host != "local" {
        match host_exclusive_lock(ws, state, host) {
            HostLockState::Unavailable(reason) => {
                warn_once_in(ws, state, format!("host {host} lock-check"), reason);
                return;
            }
            HostLockState::Exclusive(reason) => {
                enum Action {
                    Defer(bool),
                    DeferFailed(bool),
                    SweepCap(bool),
                    SweepInitial,
                }
                let action = {
                    let Ok(mut guard) = state.lock() else {
                        return;
                    };
                    let s = guard.get_or_insert_with(Sweep::default);
                    s.warnings.remove(&format!("host {host} lock-check"));
                    let swept_recent = s
                        .last_swept
                        .get(host)
                        .is_some_and(|t| now.saturating_duration_since(*t) < MAX_DEFER_INTERVAL);
                    let failed_recent = s
                        .last_failed
                        .get(host)
                        .is_some_and(|t| now.saturating_duration_since(*t) < FAILED_DEFER_INTERVAL);
                    if swept_recent {
                        let log = s.deferred.insert(host.into(), DeferLog::Deferred)
                            != Some(DeferLog::Deferred);
                        Action::Defer(log)
                    } else if failed_recent {
                        let log = s.deferred.insert(host.into(), DeferLog::FailedBackoff)
                            != Some(DeferLog::FailedBackoff);
                        Action::DeferFailed(log)
                    } else if s.last_swept.contains_key(host) {
                        let log = s.deferred.insert(host.into(), DeferLog::CapLogged)
                            != Some(DeferLog::CapLogged);
                        Action::SweepCap(log)
                    } else {
                        Action::SweepInitial
                    }
                };
                match action {
                    Action::Defer(log) => {
                        if log {
                            db::append_swarm_log(
                                ws,
                                "INFO",
                                "ephemeral-cleanup",
                                &format!("host {host}: deferring periodic SSH sweep ({reason})"),
                            );
                        }
                        return;
                    }
                    Action::DeferFailed(log) => {
                        if log {
                            db::append_swarm_log(
                                ws,
                                "INFO",
                                "ephemeral-cleanup",
                                &format!(
                                    "host {host}: deferring periodic SSH sweep for {}m after failed sweep ({reason})",
                                    FAILED_DEFER_INTERVAL.as_secs() / 60
                                ),
                            );
                        }
                        return;
                    }
                    Action::SweepCap(log) => {
                        if log {
                            db::append_swarm_log(
                                ws,
                                "INFO",
                                "ephemeral-cleanup",
                                &format!(
                                    "host {host}: exclusive lock held >= {}m since last sweep; running bounded sweep ({reason})",
                                    MAX_DEFER_INTERVAL.as_secs() / 60
                                ),
                            );
                        }
                    }
                    Action::SweepInitial => {}
                }
            }
            HostLockState::Free => {
                let cleared = state.lock().ok().is_some_and(|mut g| {
                    let s = g.get_or_insert_with(Sweep::default);
                    s.warnings.remove(&format!("host {host} lock-check"));
                    s.deferred.remove(host).is_some()
                });
                if cleared {
                    db::append_swarm_log(
                        ws,
                        "INFO",
                        "ephemeral-cleanup",
                        &format!("host {host}: exclusive lock cleared; resuming periodic SSH sweep"),
                    );
                }
            }
        }
    }

    let workspace = workspace_id(ws);
    let result = scan(host, "list", &workspace, None);
    let key = format!("host {host}");
    let Ok(output) = result else {
        record_sweep_failure(state, host, now);
        warn_once_in(ws, state, key, "managed-container discovery unavailable");
        return;
    };
    if !output.status.success() {
        record_sweep_failure(state, host, now);
        warn_once_in(
            ws,
            state,
            key,
            "managed-container discovery failed or identity mismatch; no stop attempted",
        );
        return;
    }
    if !output.stderr.is_empty() {
        // Do not include daemon-controlled labels/strings in logs.
        warn_once_in(
            ws,
            state,
            key.clone(),
            "discovery skipped an invalid or unavailable container",
        );
    }
    let Ok(text) = std::str::from_utf8(&output.stdout) else {
        record_sweep_failure(state, host, now);
        warn_once_in(ws, state, key, "invalid Docker inventory");
        return;
    };
    let Some(ids) = parse_inventory(text) else {
        record_sweep_failure(state, host, now);
        warn_once_in(ws, state, key, "invalid managed identity; no stop attempted");
        return;
    };
    if ids.is_empty() {
        record_sweep_clean(state, host, now);
        return;
    }
    // Open directly read-only; never run migrations, peer sync or DB writes.
    let conn = rusqlite::Connection::open_with_flags(
        &ws.db_path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    );
    let Ok(conn) = conn else {
        record_sweep_failure(state, host, now);
        warn_once_in(ws, state, key, "job registry unavailable; no stop attempted");
        return;
    };
    if conn.busy_timeout(Duration::from_millis(250)).is_err() {
        record_sweep_failure(state, host, now);
        return;
    }
    let mut valid_jobs = Vec::new();
    for id in ids {
        let row_key = format!("host {host} job {} generation {}", id.id, id.generation);
        let Ok(job) = jobs::get_job(&conn, id.id) else {
            warn_once_in(
                ws,
                state,
                row_key,
                "job registry missing or unreadable; no stop attempted",
            );
            continue;
        };
        if job.host != host
            || job.unit_name != id.unit
            || generation(&job.unit_name) != Some(id.generation.as_str())
        {
            warn_once_in(
                ws,
                state,
                row_key,
                "job/host/generation mismatch; no stop attempted",
            );
            continue;
        }
        valid_jobs.push((id, job));
    }
    drop(conn);
    if valid_jobs.is_empty() {
        record_sweep_clean(state, host, now);
        return;
    }
    // Rotate across valid candidates so a stubborn ended container cannot starve
    // others, and skip still-running containers to pick an ended leftover first.
    let start = {
        let Ok(mut guard) = state.lock() else {
            return;
        };
        let s = guard.get_or_insert_with(Sweep::default);
        let next = s.cursor.entry(host.into()).or_default();
        let start = *next % valid_jobs.len();
        *next = next.wrapping_add(1);
        start
    };
    valid_jobs.rotate_left(start);
    let loop_deadline = Instant::now() + Duration::from_secs(12);
    let mut ended: Vec<Identity> = Vec::new();
    let mut timed_out = false;
    for (id, job) in valid_jobs {
        let now_check = Instant::now();
        if now_check >= loop_deadline {
            timed_out = true;
            break;
        }
        let check_deadline = (now_check + Duration::from_secs(4)).min(loop_deadline);
        if job_ended(&job, check_deadline) {
            ended.push(id);
            if ended.len() >= 2 {
                break;
            }
        }
    }
    if ended.is_empty() {
        if timed_out {
            record_sweep_failure(state, host, now);
        } else {
            record_sweep_clean(state, host, now);
        }
        return;
    }
    let more_ended = ended.len() > 1 || timed_out;
    let id = ended.swap_remove(0);
    let key = format!("host {host} job {} generation {}", id.id, id.generation);
    // Once a leftover container has been listed for an ended job, finish
    // removing it even if an exclusive lock arrived mid-sweep.
    match scan(host, "cleanup", &workspace, Some(&id)) {
        Ok(out) if out.status.success() => {
            if more_ended {
                // Leave `last_swept` unchanged so the next round-robin turn
                // clears the next leftover instead of waiting 60 minutes.
                clear_sweep_failure(state, host);
            } else {
                record_sweep_clean(state, host, now);
            }
            db::append_swarm_log(
                ws,
                "INFO",
                "ephemeral-cleanup",
                &format!("{key}: no running owned container observed (not lease proof)"),
            );
        }
        _ => {
            record_sweep_failure(state, host, now);
            warn_once_in(
                ws,
                state,
                key,
                "owned-container stop/verification pending; inspect exact generation",
            );
        }
    }
}

fn sweep_hosts(ws: &Workspace) -> Vec<String> {
    std::iter::once("local".into())
        .chain(ws.config.remote_hosts.iter().map(|h| h.host.clone()))
        .collect()
}

fn schedule_sweep_with(
    state: &Mutex<Option<Sweep>>,
    hosts: &[String],
    now: Instant,
    launch: impl FnOnce(String, Instant) -> bool,
) -> Option<String> {
    if hosts.is_empty() {
        return None;
    }
    let host = {
        let Ok(mut guard) = state.try_lock() else {
            return None;
        };
        let s = guard.get_or_insert_with(Sweep::default);
        if s.active
            || s.last
                .is_some_and(|t| now.saturating_duration_since(t) < SWEEP_INTERVAL)
        {
            return None;
        }
        let host = hosts[s.host_index % hosts.len()].clone();
        s.host_index = s.host_index.wrapping_add(1);
        s.active = true;
        s.last = Some(now);
        host
    };
    if !launch(host.clone(), now) {
        if let Ok(mut g) = state.lock() {
            if let Some(s) = g.as_mut() {
                s.active = false;
            }
        }
        return None;
    }
    Some(host)
}

/// Call from collect_pass. Do not run Docker/SSH/DB work on the collector; a
/// single bounded host sweep task is scheduled independently of its ticks.
/// Tests never schedule the production worker.
pub(crate) fn schedule_sweep(ws: &Workspace) {
    if crate::config::is_test_env_isolation_active() || crate::tmux::is_test_tmux_isolation_active()
    {
        return;
    }
    let hosts = sweep_hosts(ws);
    let ws = ws.clone();
    schedule_sweep_with(&SWEEP, &hosts, Instant::now(), move |host, now| {
        std::thread::Builder::new()
            .name("ephemeral-cleanup".into())
            .spawn(move || {
                // Always clear the scheduling flag even if a worker unwinds.
                struct Reset;
                impl Drop for Reset {
                    fn drop(&mut self) {
                        if let Ok(mut g) = SWEEP.lock() {
                            if let Some(s) = g.as_mut() {
                                s.active = false;
                            }
                        }
                    }
                }
                let _reset = Reset;
                sweep_host_at(
                    &ws,
                    &host,
                    &SWEEP,
                    now,
                    scan_command,
                    jobs::ephemeral_cleanup_job_ended,
                );
            })
            .is_ok()
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::os::unix::fs::PermissionsExt;

    const GEN: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const WS: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    const ID: &str = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";

    fn unit() -> String {
        format!("peerswarm-build-r1-{GEN}.service")
    }

    #[test]
    fn generation_and_inventory_are_exact() {
        assert_eq!(generation(&unit()), Some(GEN));
        assert!(generation("legacy.service").is_none());
        assert!(generation(&format!("wrong/r1-r1-{GEN}.service")).is_none());
        assert_eq!(
            parse_inventory(&format!("1|{}|{GEN}\n1|{}|{GEN}\n", unit(), unit()))
                .unwrap()
                .len(),
            1
        );
        assert!(parse_inventory(&format!("1|{}|other\n", unit())).is_none());
        assert!(parse_inventory(&format!("1|{}|{GEN}|extra\n", unit())).is_none());
        assert!(parse_inventory(&format!("0|{}|{GEN}\n", unit())).is_none());
        assert!(parse_inventory("").unwrap().is_empty());
    }

    #[test]
    fn stop_post_literal_identity_and_bounded_nonfatal_argv() {
        let prop = stop_post_argv(
            WS,
            99,
            &unit(),
            "/x/with space-%x-\"/receipt",
            HOOK_TOTAL_SECS,
        )
        .unwrap();
        assert!(prop.starts_with(
            "--property=ExecStopPost=-:/usr/bin/env timeout --kill-after=2s 23s bash -c "
        ));
        assert!(prop.contains(&format!(
            "peerswarm-ephemeral cleanup \"{WS}\" \"99\" \"{}\" \"{GEN}\"",
            unit()
        )));
        assert!(prop.contains("/x/with space-%x-\\\"/receipt"));
        assert!(stop_post_argv(WS, 99, "old.service", "/receipt", HOOK_TOTAL_SECS).is_none());
    }

    // Mock Docker exclusively: path contains a private executable named docker;
    // no real Docker daemon, systemd invocation or live registry is accessed.
    fn mock(case: &str, mode: &str) -> (Output, bool, bool) {
        let (out, called, receipt) = mock_impl(case, mode, false);
        (out, called, receipt.is_some())
    }

    // Decode the emitted subset of systemd's EXTRACT_UNQUOTE|EXTRACT_CUNESCAPE:
    // words, double quotes and C-escapes. Percent is a literal byte, not an
    // expansion. Reject unsupported escape sequences instead of hiding defects.
    fn decode_transient_property(property: &str) -> Vec<String> {
        let source = property.strip_prefix("--property=ExecStopPost=-:").unwrap();
        let mut args = Vec::new();
        let mut word = String::new();
        let mut quoted = false;
        let mut started = false;
        let mut chars = source.chars();
        while let Some(ch) = chars.next() {
            match ch {
                '"' => {
                    quoted = !quoted;
                    started = true;
                }
                '\\' => {
                    word.push(match chars.next().unwrap() {
                        'n' => '\n',
                        'r' => '\r',
                        't' => '\t',
                        '\\' => '\\',
                        '"' => '"',
                        other => panic!("unexpected C escape {other}"),
                    });
                    started = true;
                }
                ch if ch.is_ascii_whitespace() && !quoted => {
                    if started {
                        args.push(std::mem::take(&mut word));
                        started = false;
                    }
                }
                ch => {
                    word.push(ch);
                    started = true;
                }
            }
        }
        assert!(!quoted);
        if started {
            args.push(word);
        }
        args
    }

    fn mock_impl(case: &str, mode: &str, decode_hook: bool) -> (Output, bool, Option<String>) {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("docker");
        let receipt = root.path().join("receipt %x-\"\\ end");
        fs::write(
            &path,
            r#"#!/bin/bash
set -eu
[[ "$1" == --host && "$2" == unix:///var/run/docker.sock ]] || exit 71
shift 2
case "$1" in
  ps)
    [[ "$CASE" != daemon_down ]] || exit 1
    if [[ ! -e "$ROOT/stopped" ]]; then
      if [[ "$CASE" == mixed_inventory ]]; then echo invalid-id; fi
      echo "$ID"
    fi ;;
  inspect)
    [[ "${@: -1}" == "$ID" ]] || exit 72
    [[ "$CASE" != inspect_fail ]] || exit 1
    w="$WS"; j=99; u="$UNIT"; g="$GEN"; r=no; actual="$ID"; run=true
    case "$CASE" in
      foreign) w=wrong ;;
      generation) g=dddddddddddddddddddddddddddddddd ;;
      restart) r=always ;;
      wrong_id) actual=dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd ;;
      inactive) run=false ;;
      wrong_job) j=100 ;;
    esac
    printf '%s|ephemeral-job|%s|%s|%s|%s|%s|%s\n' "$actual" "$w" "$j" "$u" "$g" "$r" "$run" ;;
  stop)
    [[ "$2" == -t && "$3" == 15 && "$4" == "$ID" && $# == 4 ]] || exit 73
    : > "$ROOT/stop-called"
    [[ "$CASE" != stop_fail ]] || exit 1
    : > "$ROOT/stopped"
    [[ "$CASE" != autoremove_race ]] || exit 1 ;;
  *) exit 74 ;;
esac
"#,
        )
        .unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
        let mut command = if decode_hook {
            assert_eq!(mode, "cleanup");
            let prop = stop_post_argv(WS, 99, &unit(), receipt.to_str().unwrap(), HOOK_TOTAL_SECS)
                .unwrap();
            // The remote systemd-run property traverses one shell-quoted argv
            // first. Decode that layer with a local shell, no SSH/systemd.
            let encoded = Command::new("/bin/bash")
                .args(["-c", &format!("printf '%s' {}", shell_quote(&prop))])
                .output()
                .unwrap();
            assert!(encoded.status.success());
            assert_eq!(encoded.stdout, prop.as_bytes());
            let decoded = decode_transient_property(std::str::from_utf8(&encoded.stdout).unwrap());
            assert_eq!(
                decoded,
                [
                    "/usr/bin/env",
                    "timeout",
                    "--kill-after=2s",
                    "23s",
                    "bash",
                    "-c",
                    SCRIPT,
                    "peerswarm-ephemeral",
                    "cleanup",
                    WS,
                    "99",
                    &unit(),
                    GEN,
                    receipt.to_str().unwrap(),
                ]
            );
            let mut command = Command::new(&decoded[0]);
            command.args(&decoded[1..]);
            command
        } else {
            let mut command = Command::new("/bin/bash");
            command.args([
                "-c",
                SCRIPT,
                "test",
                mode,
                WS,
                "99",
                &unit(),
                GEN,
                receipt.to_str().unwrap(),
            ]);
            command
        };
        let out = command
            .env_clear()
            .env("PATH", format!("{}:/usr/bin:/bin", root.path().display()))
            .env("ROOT", root.path())
            .env("CASE", case)
            .env("ID", ID)
            .env("WS", WS)
            .env("UNIT", unit())
            .env("GEN", GEN)
            .output()
            .unwrap();
        (
            out,
            root.path().join("stop-called").exists(),
            fs::read_to_string(receipt).ok(),
        )
    }

    #[test]
    fn decoded_transient_property_writes_exact_literal_receipt() {
        let (out, called, receipt) = mock_impl("normal", "cleanup", true);
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(called);
        assert_eq!(
            receipt.unwrap(),
            format!(
                "peerswarm-ephemeral-observation-v1 {WS} 99 {} {GEN} no-running-observed\n",
                unit()
            )
        );
        assert!(String::from_utf8_lossy(&out.stderr).contains(&format!("job 99 generation {GEN}")));
    }

    #[test]
    fn list_skips_malformed_container_but_cleanup_fails_closed() {
        let (out, called, receipt) = mock("mixed_inventory", "list");
        assert!(out.status.success() && !called && !receipt);
        assert!(String::from_utf8_lossy(&out.stderr).contains("non-full Docker ID"));
        assert_eq!(
            parse_inventory(std::str::from_utf8(&out.stdout).unwrap())
                .unwrap()
                .len(),
            1
        );
        let (out, called, receipt) = mock("mixed_inventory", "cleanup");
        assert!(!out.status.success() && !called && !receipt);
        let (out, called, receipt) = mock("foreign", "list");
        assert!(out.status.success() && !called && !receipt && out.stdout.is_empty());
    }

    #[test]
    fn sweep_host_db_gate_refuses_missing_row_wrong_host_and_generation() {
        use std::cell::Cell;
        use std::os::unix::process::ExitStatusExt;
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("repo");
        fs::create_dir_all(root.join("peerswarm.state/work")).unwrap();
        fs::write(
            root.join("peerswarm.toml"),
            r#"
[project]
name = "ephemeral-sweep-fixture"
integration_branch = "dev"
state_dir = "peerswarm.state"
master = "agy"
[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-high"
"#,
        )
        .unwrap();
        let ws = Workspace::discover(Some(&root)).unwrap();
        let conn = db::open_workspace_db(&ws).unwrap();
        let run = |row_present: bool,
                   host: &str,
                   row_unit: &str,
                   ended: bool,
                   expected_gate: bool,
                   expected_cleanup: bool| {
            conn.execute("DELETE FROM jobs WHERE id=99", []).unwrap();
            if row_present {
                conn.execute("INSERT INTO jobs (id,name,unit_name,host,workdir,command,log_path,exit_file,started_at,status,exec_mode) VALUES (99,'fixture',?1,?2,'.','true','log','exit',CURRENT_TIMESTAMP,'failed','local')", rusqlite::params![row_unit, host]).unwrap();
            }
            let calls = Cell::new(0);
            let gate = Cell::new(false);
            sweep_host_with(
                &ws,
                "local",
                |h, mode, workspace, identity| {
                    assert_eq!(h, "local");
                    assert_eq!(workspace, workspace_id(&ws));
                    calls.set(calls.get() + 1);
                    let stdout = if mode == "list" {
                        assert!(identity.is_none());
                        format!("99|{}|{GEN}\n", unit()).into_bytes()
                    } else {
                        assert_eq!(mode, "cleanup");
                        let id = identity.unwrap();
                        assert_eq!(id.id, 99);
                        assert_eq!(id.unit, unit());
                        assert_eq!(id.generation, GEN);
                        Vec::new()
                    };
                    Ok(Output {
                        status: std::process::ExitStatus::from_raw(0),
                        stdout,
                        stderr: Vec::new(),
                    })
                },
                |job, _deadline| {
                    assert_eq!(job.id, 99);
                    gate.set(true);
                    ended
                },
            );
            assert_eq!(gate.get(), expected_gate);
            assert_eq!(calls.get(), if expected_cleanup { 2 } else { 1 });
        };
        run(false, "local", &unit(), true, false, false);
        run(true, "foreign", &unit(), true, false, false);
        let wrong = unit().replace(GEN, "dddddddddddddddddddddddddddddddd");
        run(true, "local", &wrong, true, false, false);
        run(true, "local", &unit(), false, true, false);
        run(true, "local", &unit(), true, true, true);
    }

    #[test]
    fn stopped_owned_container_and_autoremove_race_are_observations() {
        for case in ["normal", "autoremove_race"] {
            let (out, called, receipt) = mock(case, "cleanup");
            assert!(
                out.status.success(),
                "{case}: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            assert!(called && receipt);
            assert!(String::from_utf8_lossy(&out.stderr).contains("not lease proof"));
        }
    }

    #[test]
    fn wrong_identity_or_unknown_daemon_never_stops() {
        for case in [
            "foreign",
            "generation",
            "restart",
            "wrong_id",
            "inactive",
            "wrong_job",
            "daemon_down",
            "inspect_fail",
        ] {
            let (out, called, receipt) = mock(case, "cleanup");
            assert!(!out.status.success() && !called && !receipt, "{case}");
        }
    }

    #[test]
    fn failed_stop_still_running_is_pending_and_inventory_never_stops() {
        let (out, called, receipt) = mock("stop_fail", "cleanup");
        assert!(!out.status.success() && called && !receipt);
        let (out, called, receipt) = mock("normal", "list");
        assert!(out.status.success() && !called && !receipt);
        assert_eq!(
            parse_inventory(std::str::from_utf8(&out.stdout).unwrap())
                .unwrap()
                .len(),
            1
        );
    }

    const CLUSTER_DEFER_TOML: &str = r#"
[project]
name = "ephemeral-defer-fixture"
integration_branch = "dev"
state_dir = "peerswarm.state"
master = "agy"
coordinator_host = "raptor"

[telemetry]
host_aliases = { local = "raptor", oliver = "maxq" }

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"

[resources]
order = ["sparks", "gpu0", "gpu1", "rhea", "moa", "kakapo", "cassowary", "kakapo-gpu", "cassowary-gpu", "maxq", "maxq-build", "build", "export-mem", "cpu-gate"]

[resources.definitions.sparks]
capacity = 1
hosts = ["ostrich", "dodo", "emu", "kiwi", "rhea", "moa"]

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

[resources.definitions.kakapo-gpu]
capacity = 1
ssh_host = "kakapo"

[resources.definitions.cassowary]
capacity = 3
ssh_host = "cassowary"

[resources.definitions.cassowary-gpu]
capacity = 1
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

[[remote_hosts]]
host = "maxq"
role = "quant-and-cpu-gate"

[[remote_hosts]]
host = "kakapo"
role = "lan-build-seed"

[[remote_hosts]]
host = "cassowary"
role = "lan-build-seed"

[[remote_hosts]]
host = "ostrich"
role = "spark-rank-0"

[[remote_hosts]]
host = "dodo"
role = "spark-rank-1"

[[remote_hosts]]
host = "emu"
role = "spark-rank-2"

[[remote_hosts]]
host = "kiwi"
role = "spark-rank-3"

[[remote_hosts]]
host = "rhea"
role = "spark-rank-4"

[[remote_hosts]]
host = "moa"
role = "spark-rank-5"
"#;

    fn defer_fixture(toml: &str) -> (tempfile::TempDir, Workspace, rusqlite::Connection) {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("repo");
        fs::create_dir_all(root.join("peerswarm.state/work")).unwrap();
        fs::write(root.join("peerswarm.toml"), toml).unwrap();
        let ws = Workspace::discover(Some(&root)).unwrap();
        let conn = db::open_workspace_db(&ws).unwrap();
        (tmp, ws, conn)
    }

    fn insert_ticket_raw(
        conn: &rusqlite::Connection,
        seq: i64,
        resources_json: &str,
        state: &str,
        exclusive: bool,
        pid: i64,
        ticks: i64,
        fenced_job_id: Option<i64>,
        fence_reason: Option<&str>,
        allocs: &[(&str, i64)],
    ) {
        conn.execute(
            "INSERT INTO resource_tickets (
                seq, resources_json, exclusive, state, pid, pid_start_ticks,
                owner, command, fenced_job_id, fence_reason, created_at, granted_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'claude', 'timing-run', ?7, ?8, CURRENT_TIMESTAMP, ?9)",
            rusqlite::params![
                seq,
                resources_json,
                exclusive as i64,
                state,
                pid,
                ticks,
                fenced_job_id,
                fence_reason,
                (state == "held").then_some("2026-12-23T00:00:00Z"),
            ],
        )
        .unwrap();
        for (res, slot) in allocs {
            conn.execute(
                "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (?1, ?2, ?3)",
                rusqlite::params![seq, res, slot],
            )
            .unwrap();
        }
    }

    fn insert_ticket(
        conn: &rusqlite::Connection,
        seq: i64,
        resources: &[&str],
        state: &str,
        exclusive: bool,
        pid: i64,
        ticks: i64,
        fenced_job_id: Option<i64>,
        fence_reason: Option<&str>,
        allocs: &[(&str, i64)],
    ) {
        insert_ticket_raw(
            conn,
            seq,
            &serde_json::to_string(resources).unwrap(),
            state,
            exclusive,
            pid,
            ticks,
            fenced_job_id,
            fence_reason,
            allocs,
        );
    }

    fn release_ticket(conn: &rusqlite::Connection, seq: i64) {
        conn.execute("DELETE FROM resource_allocations WHERE ticket_seq = ?1", [seq])
            .unwrap();
        conn.execute(
            "UPDATE resource_tickets SET state = 'released', released_at = CURRENT_TIMESTAMP, fenced_job_id = NULL, fence_reason = NULL WHERE seq = ?1",
            [seq],
        )
        .unwrap();
    }

    fn status_output(code: i32, stdout: Vec<u8>) -> std::io::Result<Output> {
        use std::os::unix::process::ExitStatusExt;
        Ok(Output {
            status: std::process::ExitStatus::from_raw(code << 8),
            stdout,
            stderr: Vec::new(),
        })
    }

    #[test]
    fn schedule_sweep_rotates_without_redistributing_skipped_turns_and_enforces_60m_cap() {
        let (_tmp, ws, conn) = defer_fixture(CLUSTER_DEFER_TOML);
        let (pid, ticks) = crate::proc_util::current_pid_and_ticks();
        // Verify production schedule_sweep honors cfg(test) isolation and sweep_hosts includes local + remotes.
        schedule_sweep(&ws);
        let configured_hosts = sweep_hosts(&ws);
        assert_eq!(configured_hosts[0], "local");
        assert!(configured_hosts.contains(&"moa".to_string()));
        assert!(configured_hosts.contains(&"maxq".to_string()));

        let state: Mutex<Option<Sweep>> = Mutex::new(None);
        let hosts = vec!["local".to_string(), "moa".to_string(), "maxq".to_string()];
        let t0 = Instant::now();
        let scanned: std::cell::RefCell<Vec<(String, String)>> = std::cell::RefCell::new(Vec::new());

        // Active-worker guard & spawn-failure rollback on schedule_sweep_with.
        assert_eq!(schedule_sweep_with(&state, &hosts, t0, |_, _| false), None);
        assert!(!state.lock().unwrap().as_ref().unwrap().active);
        // Reset state for clean round-robin trace.
        *state.lock().unwrap() = None;

        let tick = |now: Instant| -> Option<String> {
            schedule_sweep_with(&state, &hosts, now, |host, ts| {
                // While active, a re-entrant schedule call must be ignored.
                assert_eq!(schedule_sweep_with(&state, &hosts, ts + SWEEP_INTERVAL, |_, _| true), None);
                sweep_host_at(
                    &ws,
                    &host,
                    &state,
                    ts,
                    |h, mode, _, _| {
                        scanned.borrow_mut().push((h.to_string(), mode.to_string()));
                        status_output(0, Vec::new())
                    },
                    |_, _| true,
                );
                state.lock().unwrap().as_mut().unwrap().active = false;
                true
            })
        };

        // Initial unlocked cycle: local -> moa -> maxq; SWEEP_INTERVAL rejects early ticks.
        assert_eq!(tick(t0).as_deref(), Some("local"));
        assert_eq!(tick(t0 + Duration::from_secs(5)), None);
        assert_eq!(state.lock().unwrap().as_ref().unwrap().last, Some(t0));
        assert_eq!(tick(t0 + Duration::from_secs(15)).as_deref(), Some("moa"));
        assert_eq!(tick(t0 + Duration::from_secs(30)).as_deref(), Some("maxq"));
        assert_eq!(
            scanned.borrow().as_slice(),
            &[
                ("local".into(), "list".into()),
                ("moa".into(), "list".into()),
                ("maxq".into(), "list".into()),
            ]
        );
        scanned.borrow_mut().clear();

        // Lock `moa` (capacity=1, exclusive=false) and run 2 full 3-host cycles.
        insert_ticket(&conn, 42, &["moa"], "held", false, pid, ticks, None, None, &[("moa", 0)]);
        for i in 0..6u64 {
            let ts = t0 + Duration::from_secs(45 + i * 15);
            let scheduled = tick(ts).unwrap();
            assert_eq!(scheduled, hosts[(i as usize) % hosts.len()]);
            assert_eq!(state.lock().unwrap().as_ref().unwrap().last, Some(ts));
        }
        // `moa` received 0 SSH calls, and `local`/`maxq` did NOT receive `moa`'s skipped turns!
        assert_eq!(
            scanned.borrow().as_slice(),
            &[
                ("local".into(), "list".into()),
                ("maxq".into(), "list".into()),
                ("local".into(), "list".into()),
                ("maxq".into(), "list".into()),
            ]
        );
        let log_mid = fs::read_to_string(&ws.swarm_log_path).unwrap();
        assert_eq!(
            log_mid
                .lines()
                .filter(|l| l.contains("host moa: deferring periodic SSH sweep"))
                .count(),
            1,
            "deferral log must be deduplicated: {log_mid}"
        );
        scanned.borrow_mut().clear();

        // Advance past 60m cap while `moa` is STILL locked (last_swept["moa"] was t0 + 15s).
        let t_cap = t0 + Duration::from_secs(15) + MAX_DEFER_INTERVAL;
        assert_eq!(tick(t_cap).as_deref(), Some("local"));
        assert_eq!(tick(t_cap + Duration::from_secs(15)).as_deref(), Some("moa"));
        assert_eq!(tick(t_cap + Duration::from_secs(30)).as_deref(), Some("maxq"));
        assert_eq!(
            scanned.borrow().as_slice(),
            &[
                ("local".into(), "list".into()),
                ("moa".into(), "list".into()),
                ("maxq".into(), "list".into()),
            ]
        );
        let log_cap = fs::read_to_string(&ws.swarm_log_path).unwrap();
        assert_eq!(
            log_cap
                .lines()
                .filter(|l| l.contains("host moa: exclusive lock held >= 60m since last sweep; running bounded sweep"))
                .count(),
            1,
            "{log_cap}"
        );
        scanned.borrow_mut().clear();

        // Next cycle (< 60m after cap sweep): `moa` defers again!
        assert_eq!(tick(t_cap + Duration::from_secs(45)).as_deref(), Some("local"));
        assert_eq!(tick(t_cap + Duration::from_secs(60)).as_deref(), Some("moa"));
        assert_eq!(tick(t_cap + Duration::from_secs(75)).as_deref(), Some("maxq"));
        assert_eq!(
            scanned.borrow().as_slice(),
            &[
                ("local".into(), "list".into()),
                ("maxq".into(), "list".into()),
            ]
        );
        scanned.borrow_mut().clear();

        // Release lock: `moa` sweeps cleanly on its next round-robin turn and logs resume once.
        release_ticket(&conn, 42);
        assert_eq!(tick(t_cap + Duration::from_secs(90)).as_deref(), Some("local"));
        assert_eq!(tick(t_cap + Duration::from_secs(105)).as_deref(), Some("moa"));
        assert!(scanned.borrow().iter().any(|(h, m)| h == "moa" && m == "list"));
        let log_end = fs::read_to_string(&ws.swarm_log_path).unwrap();
        assert!(
            log_end.contains("host moa: exclusive lock cleared; resuming periodic SSH sweep"),
            "{log_end}"
        );
    }

    #[test]
    fn initial_sweep_runs_while_locked_and_failed_ssh_never_updates_last_swept() {
        let (_tmp, ws, conn) = defer_fixture(CLUSTER_DEFER_TOML);
        let (pid, ticks) = crate::proc_util::current_pid_and_ticks();
        insert_ticket(&conn, 42, &["moa"], "held", true, pid, ticks, None, None, &[("moa", 0)]);
        conn.execute(
            "INSERT INTO jobs (id,name,unit_name,host,workdir,command,log_path,exit_file,started_at,status,exec_mode)
             VALUES (99,'moa-job',?1,'moa','.','true','log','exit',CURRENT_TIMESTAMP,'failed','remote_supervised')",
            rusqlite::params![unit()],
        )
        .unwrap();

        let state: Mutex<Option<Sweep>> = Mutex::new(None);
        let t0 = Instant::now();

        // 1. Fresh state (`last_swept == None`): runs even while locked; failed list SSH does NOT set `last_swept`.
        let mut calls = 0;
        sweep_host_at(
            &ws,
            "moa",
            &state,
            t0,
            |_, _, _, _| {
                calls += 1;
                status_output(1, Vec::new())
            },
            |_, _| true,
        );
        assert_eq!(calls, 1);
        assert!(!state.lock().unwrap().as_ref().unwrap().last_swept.contains_key("moa"));

        // 2. Within 15m after failed list on locked host, turn backs off (0 SSH); at 15m it retries.
        calls = 0;
        sweep_host_at(
            &ws,
            "moa",
            &state,
            t0 + Duration::from_secs(150),
            |_, _, _, _| {
                calls += 1;
                status_output(0, Vec::new())
            },
            |_, _| true,
        );
        assert_eq!(calls, 0);

        // At 15m retry, failed cleanup SSH ALSO must not set `last_swept` (records `last_failed`).
        calls = 0;
        let t_retry = t0 + FAILED_DEFER_INTERVAL;
        sweep_host_at(
            &ws,
            "moa",
            &state,
            t_retry,
            |_, mode, _, _| {
                calls += 1;
                if mode == "list" {
                    status_output(0, format!("99|{}|{GEN}\n", unit()).into_bytes())
                } else {
                    status_output(1, Vec::new())
                }
            },
            |_, _| true,
        );
        assert_eq!(calls, 2);
        assert!(!state.lock().unwrap().as_ref().unwrap().last_swept.contains_key("moa"));
        assert_eq!(state.lock().unwrap().as_ref().unwrap().last_failed.get("moa"), Some(&t_retry));

        // 3. After the 15m failed-cleanup backoff, active container (`!job_ended`) counts as clean,
        //    clears `last_failed`, and records `last_swept` so subsequent turns defer for 60m.
        calls = 0;
        let t_ok = t_retry + FAILED_DEFER_INTERVAL;
        sweep_host_at(
            &ws,
            "moa",
            &state,
            t_ok,
            |_, mode, _, _| {
                calls += 1;
                assert_eq!(mode, "list");
                status_output(0, format!("99|{}|{GEN}\n", unit()).into_bytes())
            },
            |_, _| false,
        );
        assert_eq!(calls, 1);
        assert_eq!(state.lock().unwrap().as_ref().unwrap().last_swept.get("moa"), Some(&t_ok));
        assert!(!state.lock().unwrap().as_ref().unwrap().last_failed.contains_key("moa"));

        // 4. Subsequent turn within 60m now defers with 0 SSH calls!
        calls = 0;
        sweep_host_at(
            &ws,
            "moa",
            &state,
            t_ok + Duration::from_secs(150),
            |_, _, _, _| {
                calls += 1;
                status_output(0, Vec::new())
            },
            |_, _| true,
        );
        assert_eq!(calls, 0);
    }

    #[test]
    fn locked_host_drains_multiple_leftovers_past_running_container_before_setting_last_swept() {
        let (_tmp, ws, conn) = defer_fixture(CLUSTER_DEFER_TOML);
        let (pid, ticks) = crate::proc_util::current_pid_and_ticks();
        insert_ticket(&conn, 42, &["moa"], "held", true, pid, ticks, None, None, &[("moa", 0)]);

        // 1 running container (#100) + 3 ended leftovers (#101, #102, #103) on locked `moa`.
        let gens = [
            (100i64, "11111111111111111111111111111111", "running"),
            (101i64, "22222222222222222222222222222222", "failed"),
            (102i64, "33333333333333333333333333333333", "failed"),
            (103i64, "44444444444444444444444444444444", "failed"),
        ];
        for (jid, g, status) in gens {
            let u = format!("peerswarm-job{jid}-r1-{g}.service");
            conn.execute(
                "INSERT INTO jobs (id,name,unit_name,host,workdir,command,log_path,exit_file,started_at,status,exec_mode)
                 VALUES (?1,'moa-multi',?2,'moa','.','true','log','exit',CURRENT_TIMESTAMP,?3,'remote_supervised')",
                rusqlite::params![jid, u, status],
            )
            .unwrap();
        }

        let state: Mutex<Option<Sweep>> = Mutex::new(None);
        let t0 = Instant::now();
        // Simulate steady-state daemon whose previous sweep on `moa` just crossed the 60m cap.
        state
            .lock()
            .unwrap()
            .get_or_insert_with(Sweep::default)
            .last_swept
            .insert("moa".into(), t0);
        let t_cap = t0 + MAX_DEFER_INTERVAL;

        let mut remaining: BTreeSet<i64> = [100, 101, 102, 103].into_iter().collect();
        let mut cleaned: Vec<i64> = Vec::new();
        let inventory_for = |rem: &BTreeSet<i64>| -> Vec<u8> {
            gens.iter()
                .filter(|(jid, _, _)| rem.contains(jid))
                .map(|(jid, g, _)| format!("{jid}|peerswarm-job{jid}-r1-{g}.service|{g}\n"))
                .collect::<String>()
                .into_bytes()
        };

        // 3 consecutive turns (2.5m apart, NOT 60m apart!) drain all 3 ended leftovers while
        // skipping running container #100. `last_swept` only updates after the 3rd leftover clears.
        for turn in 0..3u64 {
            let ts = t_cap + Duration::from_secs(turn * 150);
            let inv = inventory_for(&remaining);
            let mut stopped = None;
            sweep_host_at(
                &ws,
                "moa",
                &state,
                ts,
                |_, mode, _, id| {
                    if mode == "list" {
                        status_output(0, inv.clone())
                    } else {
                        let cid = id.unwrap().id;
                        assert_ne!(cid, 100, "running container must never be stopped");
                        stopped = Some(cid);
                        status_output(0, Vec::new())
                    }
                },
                |job, _| job.status != "running",
            );
            let cid = stopped.expect("expected one ended leftover to be cleaned on this turn");
            assert!(remaining.remove(&cid));
            cleaned.push(cid);
            let recorded = state.lock().unwrap().as_ref().unwrap().last_swept.get("moa").copied();
            if turn < 2 {
                assert_eq!(recorded, Some(t0), "last_swept must not advance while ended leftovers remain");
            } else {
                assert_eq!(recorded, Some(ts), "last_swept must update once the final leftover is removed");
            }
        }
        assert_eq!(cleaned.iter().copied().collect::<BTreeSet<_>>(), [101, 102, 103].into_iter().collect());
        assert_eq!(remaining, [100].into_iter().collect());

        // Turn 4 (2.5m later): now cleanly deferred under the 60m window (0 SSH calls).
        let mut calls = 0;
        sweep_host_at(
            &ws,
            "moa",
            &state,
            t_cap + Duration::from_secs(450),
            |_, _, _, _| {
                calls += 1;
                status_output(0, Vec::new())
            },
            |_, _| false,
        );
        assert_eq!(calls, 0);
    }

    #[test]
    fn locked_host_backs_off_15m_after_failed_list_or_cleanup_while_unlocked_retries_immediately() {
        let (_tmp, ws, conn) = defer_fixture(CLUSTER_DEFER_TOML);
        let (pid, ticks) = crate::proc_util::current_pid_and_ticks();
        insert_ticket(&conn, 42, &["moa"], "held", true, pid, ticks, None, None, &[("moa", 0)]);
        conn.execute(
            "INSERT INTO jobs (id,name,unit_name,host,workdir,command,log_path,exit_file,started_at,status,exec_mode)
             VALUES (99,'moa-fail',?1,'moa','.','true','log','exit',CURRENT_TIMESTAMP,'failed','remote_supervised')",
            rusqlite::params![unit()],
        )
        .unwrap();

        let state: Mutex<Option<Sweep>> = Mutex::new(None);
        let t0 = Instant::now();

        // 1. Locked `moa`: failed `list` records `last_failed` and backs off for 15m (0 SSH during window).
        let mut calls = 0;
        sweep_host_at(
            &ws,
            "moa",
            &state,
            t0,
            |_, _, _, _| {
                calls += 1;
                status_output(1, Vec::new())
            },
            |_, _| true,
        );
        assert_eq!(calls, 1);
        for offset_secs in [150, 300, 14 * 60] {
            calls = 0;
            sweep_host_at(
                &ws,
                "moa",
                &state,
                t0 + Duration::from_secs(offset_secs),
                |_, _, _, _| {
                    calls += 1;
                    status_output(0, Vec::new())
                },
                |_, _| true,
            );
            assert_eq!(calls, 0, "locked host must defer within 15m of failed list (offset={offset_secs}s)");
        }
        let log_backoff = fs::read_to_string(&ws.swarm_log_path).unwrap();
        assert_eq!(
            log_backoff
                .lines()
                .filter(|l| l.contains("host moa: deferring periodic SSH sweep for 15m after failed sweep"))
                .count(),
            1,
            "15m failed-sweep backoff log must be deduplicated: {log_backoff}"
        );

        // 2. At 15m: retries; failed `cleanup` backs off another 15m.
        let t15 = t0 + FAILED_DEFER_INTERVAL;
        calls = 0;
        sweep_host_at(
            &ws,
            "moa",
            &state,
            t15,
            |_, mode, _, _| {
                calls += 1;
                if mode == "list" {
                    status_output(0, format!("99|{}|{GEN}\n", unit()).into_bytes())
                } else {
                    status_output(1, Vec::new())
                }
            },
            |_, _| true,
        );
        assert_eq!(calls, 2);
        calls = 0;
        sweep_host_at(
            &ws,
            "moa",
            &state,
            t15 + Duration::from_secs(150),
            |_, _, _, _| {
                calls += 1;
                status_output(0, Vec::new())
            },
            |_, _| true,
        );
        assert_eq!(calls, 0, "locked host must defer 15m after failed cleanup");

        // 3. At 30m: retries and succeeds -> clears `last_failed`, sets `last_swept`, enters 60m defer.
        let t30 = t15 + FAILED_DEFER_INTERVAL;
        calls = 0;
        sweep_host_at(
            &ws,
            "moa",
            &state,
            t30,
            |_, mode, _, _| {
                calls += 1;
                if mode == "list" {
                    status_output(0, format!("99|{}|{GEN}\n", unit()).into_bytes())
                } else {
                    status_output(0, Vec::new())
                }
            },
            |_, _| true,
        );
        assert_eq!(calls, 2);
        assert!(!state.lock().unwrap().as_ref().unwrap().last_failed.contains_key("moa"));
        assert_eq!(state.lock().unwrap().as_ref().unwrap().last_swept.get("moa"), Some(&t30));

        // 4. Unlocked `maxq`: failed `list` STILL retries immediately on the next turn (2.5m later).
        calls = 0;
        sweep_host_at(
            &ws,
            "maxq",
            &state,
            t0,
            |_, _, _, _| {
                calls += 1;
                status_output(1, Vec::new())
            },
            |_, _| true,
        );
        assert_eq!(calls, 1);
        assert_eq!(state.lock().unwrap().as_ref().unwrap().last_failed.get("maxq"), Some(&t0));
        calls = 0;
        sweep_host_at(
            &ws,
            "maxq",
            &state,
            t0 + Duration::from_secs(150),
            |_, _, _, _| {
                calls += 1;
                status_output(0, Vec::new())
            },
            |_, _| true,
        );
        assert_eq!(calls, 1, "unlocked host must retry immediately after failed sweep");
        assert!(!state.lock().unwrap().as_ref().unwrap().last_failed.contains_key("maxq"));
    }

    #[test]
    fn mid_sweep_lock_arrival_still_finishes_removing_listed_leftover() {
        let (_tmp, ws, conn) = defer_fixture(CLUSTER_DEFER_TOML);
        let (pid, ticks) = crate::proc_util::current_pid_and_ticks();
        conn.execute(
            "INSERT INTO jobs (id,name,unit_name,host,workdir,command,log_path,exit_file,started_at,status,exec_mode)
             VALUES (99,'moa-leftover',?1,'moa','.','true','log','exit',CURRENT_TIMESTAMP,'failed','remote_supervised')",
            rusqlite::params![unit()],
        )
        .unwrap();

        let state: Mutex<Option<Sweep>> = Mutex::new(None);
        let t0 = Instant::now();
        let mut modes = Vec::new();
        sweep_host_at(
            &ws,
            "moa",
            &state,
            t0,
            |h, mode, _, _| {
                assert_eq!(h, "moa");
                modes.push(mode.to_string());
                if mode == "list" {
                    status_output(0, format!("99|{}|{GEN}\n", unit()).into_bytes())
                } else {
                    status_output(0, Vec::new())
                }
            },
            |_, _| {
                // New exclusive lock lands mid-sweep; already-listed leftover MUST still be cleaned.
                insert_ticket(&conn, 88, &["moa"], "held", true, pid, ticks, None, None, &[("moa", 0)]);
                true
            },
        );
        assert_eq!(modes, vec!["list", "cleanup"]);
        assert_eq!(state.lock().unwrap().as_ref().unwrap().last_swept.get("moa"), Some(&t0));
    }

    #[test]
    fn exclusive_predicate_covers_multislot_gpu_sparks_local_queued_dead_fenced_and_aliases() {
        let toml = CLUSTER_DEFER_TOML.replace("ssh_host = \"maxq\"\n", "ssh_host = \"oliver\"\n");
        let (_tmp, ws, mut conn) = defer_fixture(&toml);
        let (pid, ticks) = crate::proc_util::current_pid_and_ticks();
        let dead_pid = 999_999_999i64;
        let state: Mutex<Option<Sweep>> = Mutex::new(None);
        let t0 = Instant::now();
        let t1 = t0 + Duration::from_secs(60);

        // Pre-seed recent `last_swept` on all test hosts (steady-state daemon).
        {
            let mut g = state.lock().unwrap();
            let s = g.get_or_insert_with(Sweep::default);
            for h in ["local", "moa", "rhea", "ostrich", "kakapo", "maxq"] {
                s.last_swept.insert(h.into(), t0);
            }
        }
        let sweep_once = |host: &str| -> usize {
            let mut calls = 0;
            sweep_host_at(
                &ws,
                host,
                &state,
                t1,
                |_, _, _, _| {
                    calls += 1;
                    status_output(0, Vec::new())
                },
                |_, _| true,
            );
            calls
        };

        // Shared partial slots (kakapo 1/3) and 2 independent non-exclusive maxq-build (2 x 1/2) -> NOT deferred.
        insert_ticket(&conn, 1, &["kakapo"], "held", false, pid, ticks, None, None, &[("kakapo", 0)]);
        insert_ticket(&conn, 2, &["maxq-build"], "held", false, pid, ticks, None, None, &[("maxq-build", 0)]);
        insert_ticket(&conn, 3, &["maxq-build"], "held", false, pid, ticks, None, None, &[("maxq-build", 1)]);
        assert_eq!(sweep_once("kakapo"), 1);
        assert_eq!(sweep_once("maxq"), 1);
        for seq in [1, 2, 3] {
            release_ticket(&conn, seq);
        }

        // Multi-slot --exclusive (kakapo 3/3) -> DEFERRED; single-ticket 3/3 (exclusive=false) -> DEFERRED.
        insert_ticket(
            &conn,
            4,
            &["kakapo"],
            "held",
            true,
            pid,
            ticks,
            None,
            None,
            &[("kakapo", 0), ("kakapo", 1), ("kakapo", 2)],
        );
        assert_eq!(sweep_once("kakapo"), 0);
        assert_eq!(sweep_once("maxq"), 1);
        release_ticket(&conn, 4);
        insert_ticket(
            &conn,
            5,
            &["kakapo"],
            "held",
            false,
            pid,
            ticks,
            None,
            None,
            &[("kakapo", 0), ("kakapo", 1), ("kakapo", 2)],
        );
        assert_eq!(sweep_once("kakapo"), 0);
        release_ticket(&conn, 5);

        // Capacity-1 GPU sublock (`kakapo-gpu`) and host-aliased `maxq` (`ssh_host = "oliver"`) -> DEFERRED.
        insert_ticket(&conn, 6, &["kakapo", "kakapo-gpu"], "held", false, pid, ticks, None, None, &[("kakapo", 0), ("kakapo-gpu", 0)]);
        insert_ticket(&conn, 7, &["maxq"], "held", false, pid, ticks, None, None, &[("maxq", 0)]);
        assert_eq!(sweep_once("kakapo"), 0);
        assert_eq!(sweep_once("maxq"), 0);
        release_ticket(&conn, 6);
        release_ticket(&conn, 7);

        // Multi-host `sparks` defers all covered Sparks (`ostrich`, `rhea`, `moa`), not `maxq`/`kakapo`/`local`.
        insert_ticket(&conn, 8, &["sparks"], "held", false, pid, ticks, None, None, &[("sparks", 0)]);
        assert_eq!(sweep_once("ostrich"), 0);
        assert_eq!(sweep_once("rhea"), 0);
        assert_eq!(sweep_once("moa"), 0);
        assert_eq!(sweep_once("maxq"), 1);
        assert_eq!(sweep_once("local"), 1);
        release_ticket(&conn, 8);

        // Local locks (`gpu0`, `gpu1`, `export-mem`, `build --exclusive`) never defer local or remote hosts.
        insert_ticket(&conn, 9, &["gpu0", "gpu1", "export-mem", "build"], "held", true, pid, ticks, None, None, &[("gpu0", 0), ("gpu1", 0), ("export-mem", 0)]);
        assert_eq!(sweep_once("local"), 1);
        assert_eq!(sweep_once("moa"), 1);
        release_ticket(&conn, 9);

        // Queued exclusive ticket -> NOT deferred; dead unfenced PID -> NOT deferred.
        insert_ticket(&conn, 10, &["moa"], "queued", true, pid, ticks, None, None, &[]);
        assert_eq!(sweep_once("moa"), 1);
        release_ticket(&conn, 10);
        insert_ticket(&conn, 11, &["moa"], "held", true, dead_pid, 1, None, None, &[("moa", 0)]);
        assert_eq!(sweep_once("moa"), 1);
        assert_eq!(crate::resource::reap_dead_tickets(&ws, &mut conn).unwrap(), 1);

        // Dead provisional CPU-only fence -> NOT deferred; fail-closed provisional & durable fences -> DEFERRED.
        insert_ticket(&conn, 12, &["kakapo"], "held", true, dead_pid, 1, None, Some("teardown in progress"), &[("kakapo", 0)]);
        assert_eq!(sweep_once("kakapo"), 1);
        release_ticket(&conn, 12);
        insert_ticket(&conn, 13, &["kakapo-gpu"], "held", false, dead_pid, 1, None, Some("teardown in progress"), &[("kakapo-gpu", 0)]);
        insert_ticket(&conn, 14, &["moa"], "held", false, dead_pid, 1, Some(77), Some("remote teardown unconfirmed"), &[("moa", 0)]);
        assert_eq!(sweep_once("kakapo"), 0);
        assert_eq!(sweep_once("moa"), 0);
        release_ticket(&conn, 13);
        release_ticket(&conn, 14);

        // Unmapped non-exclusive -> NOT deferred; unmapped explicit exclusive -> DEFERRED (remote only).
        insert_ticket(&conn, 15, &["mystery-pool"], "held", false, pid, ticks, None, None, &[]);
        assert_eq!(sweep_once("moa"), 1);
        release_ticket(&conn, 15);
        insert_ticket(&conn, 16, &["mystery-pool"], "held", true, pid, ticks, None, None, &[]);
        assert_eq!(sweep_once("moa"), 0);
        assert_eq!(sweep_once("local"), 1);
        release_ticket(&conn, 16);
    }

    #[test]
    fn malformed_resources_json_warns_single_row_and_unreadable_db_logs_and_skips() {
        let (_tmp, ws, conn) = defer_fixture(CLUSTER_DEFER_TOML);
        let (pid, ticks) = crate::proc_util::current_pid_and_ticks();
        let state: Mutex<Option<Sweep>> = Mutex::new(None);
        let t0 = Instant::now();
        let t1 = t0 + Duration::from_secs(60);
        {
            let mut g = state.lock().unwrap();
            let s = g.get_or_insert_with(Sweep::default);
            for h in ["moa", "rhea", "maxq"] {
                s.last_swept.insert(h.into(), t0);
            }
        }
        let sweep_once = |w: &Workspace, host: &str| -> usize {
            let mut calls = 0;
            sweep_host_at(
                w,
                host,
                &state,
                t1,
                |_, _, _, _| {
                    calls += 1;
                    status_output(0, Vec::new())
                },
                |_, _| true,
            );
            calls
        };

        // Ticket #7 has corrupt resources_json (no allocs); ticket #8 has corrupt JSON WITH rhea alloc;
        // ticket #42 is a valid exclusive lock on moa.
        insert_ticket_raw(&conn, 7, "not-valid-json", "held", true, pid, ticks, None, None, &[]);
        insert_ticket_raw(&conn, 8, "{broken", "held", false, pid, ticks, None, None, &[("rhea", 0)]);
        insert_ticket(&conn, 42, &["moa"], "held", false, pid, ticks, None, None, &[("moa", 0)]);

        // `maxq` is NOT blocked by ticket #7's malformed JSON; `moa` and `rhea` still defer!
        assert_eq!(sweep_once(&ws, "maxq"), 1);
        assert_eq!(sweep_once(&ws, "moa"), 0);
        assert_eq!(sweep_once(&ws, "rhea"), 0);
        let log = fs::read_to_string(&ws.swarm_log_path).unwrap();
        assert!(
            log.contains("ticket #7 resources_json: malformed resources_json"),
            "{log}"
        );
        assert!(
            log.contains("ticket #8 resources_json: malformed resources_json"),
            "{log}"
        );

        // Unreadable/missing DB logs a warning and skips remote SSH without touching `last_swept`.
        let mut missing_ws = ws.clone();
        missing_ws.db_path = ws.state_dir.join("missing.db");
        assert_eq!(sweep_once(&missing_ws, "maxq"), 0);
        assert_eq!(sweep_once(&missing_ws, "local"), 1);
        let log2 = fs::read_to_string(&ws.swarm_log_path).unwrap();
        assert!(log2.contains("host maxq lock-check: resource lock state unavailable"), "{log2}");
    }
}
