//! `peerswarm resource exclusive-hosts`: the one source saying which hosts are in use, so host
//! cleanup, previews and storage scans skip them before any SSH (#585 design review #1799 A10).
//!
//! A host is in use when a held or queued `exclusive` ticket maps to it, a held or queued ticket
//! holds one of its capacity-1 serving locks (its own capacity-1 shared lock, or a lock several
//! hosts share such as `sparks`), or an `exclusive` ticket names a lock that maps to no host (then
//! every host is in use). Reads the lease tables through [`resource_status`], which reaps dead
//! tickets exactly as `peerswarm resource status` does; nothing else is written.

use crate::config::Workspace;
use crate::models::now_iso;
use crate::resource::{local_coordinator_host_label, resource_status, LeaseHolderAttribution, ResourceStatusReport};
use anyhow::Result;
use rusqlite::Connection;
use serde::Serialize;
use std::collections::BTreeMap;

pub const EXCLUSIVE_HOSTS_SCHEMA: u32 = 1;
const HOLDER_MAX_CHARS: usize = 80;

pub const REASON_UNMAPPED_EXCLUSIVE: &str = "unmapped_exclusive";
pub const REASON_EXCLUSIVE_HELD: &str = "exclusive_held";
pub const REASON_SERVING_LOCK_HELD: &str = "serving_lock_held";
pub const REASON_EXCLUSIVE_QUEUED: &str = "exclusive_queued";
pub const REASON_SERVING_LOCK_QUEUED: &str = "serving_lock_queued";

/// Tickets to leave out, so a caller can re-check after taking its own lease.
#[derive(Debug, Default, Clone)]
pub struct ExclusiveHostsOptions {
    pub ignore_tickets: Vec<i64>,
    pub ignore_jobs: Vec<i64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ExclusiveHostsReport {
    pub schema: u32,
    pub reaped: usize,
    pub generated_at: String,
    pub unmapped_exclusive: bool,
    pub unmapped_tickets: Vec<UnmappedTicket>,
    pub hosts: BTreeMap<String, ExclusiveHostEntry>,
}

/// An active ticket naming at least one lock that maps to no configured host.
#[derive(Debug, Clone, Serialize)]
pub struct UnmappedTicket {
    pub seq: i64,
    /// `"held" | "queued"`
    pub state: String,
    pub exclusive: bool,
    /// Only the locks that map to no host.
    pub resources: Vec<String>,
    pub holder: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ExclusiveHostEntry {
    pub host: String,
    pub is_local: bool,
    pub in_use: bool,
    pub reason: Option<String>,
    pub holder: Option<String>,
    pub ticket_seq: Option<i64>,
    pub blocking_resources: Vec<String>,
    pub shared_lock: Option<String>,
    /// Capacity of `shared_lock` (0 when the host has none).
    pub capacity: usize,
    pub pressure_check: bool,
    pub conflict_group: Option<String>,
}

/// One active ticket rebuilt from the per-resource rows of [`ResourceStatusReport`].
#[derive(Debug, Clone)]
struct TicketView {
    seq: i64,
    held: bool,
    exclusive: bool,
    resources: Vec<String>,
    owner: String,
    attribution: LeaseHolderAttribution,
    job_ids: Vec<i64>,
    commands: Vec<String>,
}

/// Which hosts each lock covers, plus the per-host lock facts.
struct HostMap {
    local: String,
    hosts: Vec<String>,
    /// Lock name -> hosts it covers (empty = maps to no host).
    covers: BTreeMap<String, Vec<String>>,
    /// Canonical lock order (configured order, then the rest by name).
    order: Vec<String>,
}

impl HostMap {
    fn build(ws: &Workspace, extra_locks: &[String]) -> Self {
        let local = local_coordinator_host_label(ws);
        let canon = |h: &str| ws.canonicalize_host_name(h.trim());
        let mut order: Vec<String> = ws.config.resources.order.clone();
        for k in ws.config.resources.definitions.keys() {
            if !order.contains(k) {
                order.push(k.clone());
            }
        }
        let mut extra: Vec<String> = extra_locks.iter().filter(|r| !order.contains(r)).cloned().collect();
        extra.sort();
        extra.dedup();
        order.extend(extra);

        let mut hosts: Vec<String> = vec![local.clone()];
        let push_host = |hosts: &mut Vec<String>, h: String| {
            if !h.is_empty() && !hosts.contains(&h) {
                hosts.push(h);
            }
        };
        for r in &ws.config.remote_hosts {
            push_host(&mut hosts, canon(&r.host));
        }
        let spark_role_hosts: Vec<String> = ws
            .config
            .remote_hosts
            .iter()
            .filter(|r| r.role.trim().to_ascii_lowercase().starts_with("spark"))
            .map(|r| canon(&r.host))
            .filter(|h| !h.is_empty())
            .collect();

        let mut covers: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for name in &order {
            let def = ws.config.resources.definitions.get(name);
            let mut covered: Vec<String> = Vec::new();
            if let Some(d) = def {
                for h in &d.hosts {
                    let c = canon(h);
                    if !c.is_empty() && !covered.contains(&c) {
                        covered.push(c);
                    }
                }
                if covered.is_empty() {
                    if let Some(sh) = d.ssh_host.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                        covered.push(canon(sh));
                    } else if name == "sparks" && !spark_role_hosts.is_empty() {
                        covered = spark_role_hosts.clone();
                    } else {
                        covered.push(local.clone());
                    }
                }
            } else if matches!(name.as_str(), "build" | "cpu-gate" | "gpu0" | "gpu1" | "sparks") {
                covered.push(local.clone());
            } else {
                // Undefined lock: only a lock named after a known host maps (legacy configs).
                let c = canon(name);
                if hosts.contains(&c) {
                    covered.push(c);
                }
            }
            for h in &covered {
                push_host(&mut hosts, h.clone());
            }
            covers.insert(name.clone(), covered);
        }
        HostMap { local, hosts, covers, order }
    }

    fn covered(&self, lock: &str) -> &[String] {
        self.covers.get(lock).map(Vec::as_slice).unwrap_or(&[])
    }

    fn is_shared_by_hosts(&self, lock: &str) -> bool {
        self.covered(lock).len() >= 2
    }

    /// Locks covering `host`, in canonical order.
    fn locks_for(&self, host: &str) -> Vec<&str> {
        self.order
            .iter()
            .filter(|l| self.covered(l).iter().any(|h| h == host))
            .map(String::as_str)
            .collect()
    }

    /// The lease a cleanup on `host` takes: its build lock, else its counting lock, else its only
    /// own lock, else the lock it shares with other hosts.
    fn shared_lock<'a>(&'a self, ws: &Workspace, host: &str) -> Option<&'a str> {
        let locks = self.locks_for(host);
        let own: Vec<&str> = locks.iter().copied().filter(|l| !self.is_shared_by_hosts(l)).collect();
        own.iter()
            .copied()
            .find(|l| *l == "build" || l.ends_with("-build"))
            .or_else(|| own.iter().copied().find(|l| ws.resource_capacity(l) > 1))
            .or_else(|| own.first().copied())
            .or_else(|| locks.iter().copied().find(|l| self.is_shared_by_hosts(l)))
    }

    fn conflict_group<'a>(&'a self, host: &str) -> Option<&'a str> {
        self.locks_for(host).into_iter().find(|l| self.is_shared_by_hosts(l))
    }
}

fn collect_tickets(rep: &ResourceStatusReport) -> Vec<TicketView> {
    let mut by_seq: BTreeMap<i64, TicketView> = BTreeMap::new();
    for entry in &rep.resources {
        for h in &entry.holders {
            let t = by_seq.entry(h.seq).or_insert_with(|| TicketView {
                seq: h.seq,
                held: true,
                exclusive: h.exclusive,
                resources: Vec::new(),
                owner: h.owner.clone(),
                attribution: h.holder.clone(),
                job_ids: Vec::new(),
                commands: Vec::new(),
            });
            if !t.resources.contains(&entry.name) {
                t.resources.push(entry.name.clone());
            }
            if !h.command.trim().is_empty() && !t.commands.contains(&h.command) {
                t.commands.push(h.command.clone());
            }
            for jid in [h.job_id, h.fenced_job_id, h.holder.job_id].into_iter().flatten() {
                if !t.job_ids.contains(&jid) {
                    t.job_ids.push(jid);
                }
            }
        }
        for q in &entry.queued {
            let t = by_seq.entry(q.seq).or_insert_with(|| TicketView {
                seq: q.seq,
                held: false,
                exclusive: q.exclusive,
                resources: q.resources.clone(),
                owner: q.owner.clone(),
                attribution: q.holder.clone(),
                job_ids: Vec::new(),
                commands: Vec::new(),
            });
            for jid in [q.job_id, q.holder.job_id].into_iter().flatten() {
                if !t.job_ids.contains(&jid) {
                    t.job_ids.push(jid);
                }
            }
        }
    }
    by_seq.into_values().collect()
}

/// Extract an explicit strict subset of Spark hostnames targeted by a command (G7).
///
/// Recognizes `SPARK_HOSTS=...`, `EXPERT_HOSTS=...`, `CUTEAFD_SPARK_HOSTS=...`, `--sparks ...`,
/// and `--spark-hosts ...` (with `=` or whitespace separator and optional quotes). Returns
/// `Some(ordered_subset)` ONLY when every listed host is a known host in `spark_hosts`, no shell
/// variable expansion (`$`) is present, and `1 <= subset.len() < spark_hosts.len()`. Fails closed
/// to `None` (meaning all Sparks are covered) whenever unspecified or dynamic.
pub fn explicit_spark_targets(commands: &[String], spark_hosts: &[String]) -> Option<Vec<String>> {
    if spark_hosts.len() < 2 {
        return None;
    }
    let mut found: Vec<String> = Vec::new();
    let mut saw_explicit = false;

    let mut parse_value = |raw: &str| -> bool {
        let trimmed = raw.trim().trim_matches(|c| c == '\'' || c == '"');
        if trimmed.is_empty() || trimmed.contains('$') {
            return false;
        }
        let mut any = false;
        for part in trimmed.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            let no_user = part.rsplit('@').next().unwrap_or(part);
            let base = no_user.split(':').next().unwrap_or(no_user).trim();
            if !spark_hosts.iter().any(|h| h == base) {
                return false;
            }
            if !found.iter().any(|h| h == base) {
                found.push(base.to_string());
            }
            any = true;
        }
        if any {
            saw_explicit = true;
        }
        any
    };

    for cmd in commands {
        if cmd.trim().is_empty() {
            continue;
        }
        let tokens: Vec<&str> = cmd
            .split(|c: char| c.is_whitespace() || matches!(c, ';' | '&' | '|' | '(' | ')'))
            .filter(|t| !t.is_empty())
            .collect();
        let mut idx = 0;
        while idx < tokens.len() {
            let tok = tokens[idx];
            if let Some(val) = tok
                .strip_prefix("SPARK_HOSTS=")
                .or_else(|| tok.strip_prefix("EXPERT_HOSTS="))
                .or_else(|| tok.strip_prefix("CUTEAFD_SPARK_HOSTS="))
                .or_else(|| tok.strip_prefix("--sparks="))
                .or_else(|| tok.strip_prefix("--spark-hosts="))
            {
                if !parse_value(val) {
                    return None;
                }
            } else if matches!(tok, "--sparks" | "--spark-hosts") {
                let Some(next_tok) = tokens.get(idx + 1) else {
                    return None;
                };
                if !parse_value(next_tok) {
                    return None;
                }
                idx += 1;
            }
            idx += 1;
        }
    }
    if !saw_explicit || found.is_empty() || found.len() >= spark_hosts.len() {
        return None;
    }
    Some(spark_hosts.iter().filter(|h| found.contains(h)).cloned().collect())
}

fn clean_label(raw: &str) -> String {
    raw.split_whitespace()
        .map(|w| w.chars().filter(|c| !c.is_control()).collect::<String>())
        .filter(|w| !w.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
}

/// `<peer or owner> job #<id>` / `<peer or owner> task <slug>`, at most 80 characters. Built only
/// from the owner label, peer, job id and task slug: never from the ticket's command.
fn holder_label(t: &TicketView) -> Option<String> {
    let who = t
        .attribution
        .peer
        .as_deref()
        .map(clean_label)
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| clean_label(&t.owner));
    let what = if let Some(jid) = t.attribution.job_id.or_else(|| t.job_ids.first().copied()) {
        format!("job #{jid}")
    } else if let Some(task) = t
        .attribution
        .task
        .as_deref()
        .and_then(|s| s.split_whitespace().next())
        .map(clean_label)
        .filter(|s| !s.is_empty())
    {
        format!("task {task}")
    } else {
        String::new()
    };
    let label = match (who.is_empty(), what.is_empty()) {
        (true, true) => return None,
        (false, true) => who,
        (true, false) => what,
        (false, false) => format!("{who} {what}"),
    };
    Some(label.chars().take(HOLDER_MAX_CHARS).collect::<String>().trim_end().to_string())
}

fn reason_rank(reason: &str) -> u8 {
    match reason {
        REASON_UNMAPPED_EXCLUSIVE => 0,
        REASON_EXCLUSIVE_HELD => 1,
        REASON_SERVING_LOCK_HELD => 2,
        REASON_EXCLUSIVE_QUEUED => 3,
        _ => 4,
    }
}

/// Build the in-use report from an already loaded `resource status` report (no DB access).
pub fn exclusive_hosts_from_status(
    ws: &Workspace,
    rep: &ResourceStatusReport,
    opts: &ExclusiveHostsOptions,
    generated_at: String,
) -> ExclusiveHostsReport {
    exclusive_hosts_from_status_with_commands(ws, rep, opts, generated_at, &BTreeMap::new())
}

fn exclusive_hosts_from_status_with_commands(
    ws: &Workspace,
    rep: &ResourceStatusReport,
    opts: &ExclusiveHostsOptions,
    generated_at: String,
    extra_commands: &BTreeMap<i64, Vec<String>>,
) -> ExclusiveHostsReport {
    let tickets: Vec<TicketView> = collect_tickets(rep)
        .into_iter()
        .filter(|t| !opts.ignore_tickets.contains(&t.seq))
        .filter(|t| !t.job_ids.iter().any(|j| opts.ignore_jobs.contains(j)))
        .map(|mut t| {
            if let Some(extra) = extra_commands.get(&t.seq) {
                for cmd in extra {
                    if !cmd.trim().is_empty() && !t.commands.contains(cmd) {
                        t.commands.push(cmd.clone());
                    }
                }
            }
            t
        })
        .collect();
    let all_locks: Vec<String> = rep.resources.iter().map(|e| e.name.clone()).collect();
    let map = HostMap::build(ws, &all_locks);

    // G7: Precompute narrowed Spark host subsets for non-exclusive multi-host `sparks` tickets.
    let mut narrowed_sparks_by_seq: BTreeMap<i64, Vec<String>> = BTreeMap::new();
    let sparks_covered = map.covered("sparks");
    if sparks_covered.len() >= 2 {
        for t in &tickets {
            if !t.exclusive && t.resources.iter().any(|r| r == "sparks") {
                if let Some(subset) = explicit_spark_targets(&t.commands, sparks_covered) {
                    narrowed_sparks_by_seq.insert(t.seq, subset);
                }
            }
        }
    }

    let mut unmapped_tickets = Vec::new();
    // (rank, seq, lock) candidates that put every host in use.
    let mut global: Vec<(u8, i64, String)> = Vec::new();
    for t in &tickets {
        let unmapped: Vec<String> = t.resources.iter().filter(|r| map.covered(r).is_empty()).cloned().collect();
        if unmapped.is_empty() {
            continue;
        }
        if t.exclusive {
            for r in &unmapped {
                global.push((reason_rank(REASON_UNMAPPED_EXCLUSIVE), t.seq, r.clone()));
            }
        }
        unmapped_tickets.push(UnmappedTicket {
            seq: t.seq,
            state: if t.held { "held" } else { "queued" }.to_string(),
            exclusive: t.exclusive,
            resources: unmapped,
            holder: holder_label(t),
        });
    }
    let unmapped_exclusive = !global.is_empty();

    let mut hosts = BTreeMap::new();
    for host in &map.hosts {
        let shared_lock = map.shared_lock(ws, host);
        let serving: Vec<&str> = map
            .locks_for(host)
            .into_iter()
            .filter(|l| ws.resource_capacity(l) == 1 && (Some(*l) == shared_lock || map.is_shared_by_hosts(l)))
            .collect();
        let mut cands = global.clone();
        for t in &tickets {
            for r in &t.resources {
                let reason = if t.exclusive && map.covered(r).iter().any(|h| h == host) {
                    if t.held { REASON_EXCLUSIVE_HELD } else { REASON_EXCLUSIVE_QUEUED }
                } else if serving.contains(&r.as_str()) {
                    if r == "sparks" {
                        if let Some(subset) = narrowed_sparks_by_seq.get(&t.seq) {
                            if !subset.iter().any(|h| h == host) {
                                continue;
                            }
                        }
                    }
                    if t.held { REASON_SERVING_LOCK_HELD } else { REASON_SERVING_LOCK_QUEUED }
                } else {
                    continue;
                };
                cands.push((reason_rank(reason), t.seq, r.clone()));
            }
        }
        let winner = cands.iter().min_by_key(|(rank, seq, _)| (*rank, *seq)).cloned();
        let mut blocking: Vec<String> = Vec::new();
        for (_, _, r) in &cands {
            if !blocking.contains(r) {
                blocking.push(r.clone());
            }
        }
        blocking.sort_by_key(|r| map.order.iter().position(|o| o == r).unwrap_or(usize::MAX));
        let (reason, holder, ticket_seq) = match winner {
            Some((rank, seq, _)) => {
                let reason = match rank {
                    0 => REASON_UNMAPPED_EXCLUSIVE,
                    1 => REASON_EXCLUSIVE_HELD,
                    2 => REASON_SERVING_LOCK_HELD,
                    3 => REASON_EXCLUSIVE_QUEUED,
                    _ => REASON_SERVING_LOCK_QUEUED,
                };
                let holder = tickets.iter().find(|t| t.seq == seq).and_then(holder_label);
                (Some(reason.to_string()), holder, Some(seq))
            }
            None => (None, None, None),
        };
        let def = shared_lock.and_then(|l| ws.config.resources.definitions.get(l));
        hosts.insert(
            host.clone(),
            ExclusiveHostEntry {
                host: host.clone(),
                is_local: *host == map.local,
                in_use: reason.is_some(),
                reason,
                holder,
                ticket_seq,
                blocking_resources: blocking,
                shared_lock: shared_lock.map(str::to_string),
                capacity: shared_lock.map(|l| ws.resource_capacity(l)).unwrap_or(0),
                pressure_check: def.and_then(|d| d.pressure_check).unwrap_or(false),
                conflict_group: map.conflict_group(host).map(str::to_string),
            },
        );
    }

    ExclusiveHostsReport {
        schema: EXCLUSIVE_HOSTS_SCHEMA,
        reaped: rep.reaped,
        generated_at,
        unmapped_exclusive,
        unmapped_tickets,
        hosts,
    }
}

/// Shared in-process entry point for the CLI, the dashboard server and `disk --scan-out --host`.
/// Reaps dead tickets like `resource status` (count in `reaped`); otherwise read-only.
/// The locks a cleanup of `host` reserves (#585): every lock covering it (its own locks, and each
/// lock it shares with other hosts, its conflict group) except locks marked `gc_reserve = false`,
/// in canonical order. `is_local`: `host` is the coordinator.
pub fn cleanup_domain(ws: &Workspace, host: &str, is_local: bool) -> Vec<String> {
    let map = HostMap::build(ws, &[]);
    let host = if is_local { map.local.clone() } else { host.to_string() };
    map.locks_for(&host)
        .into_iter()
        .filter(|l| ws.config.resources.definitions.get(*l).is_none_or(|d| d.gc_reserve))
        .map(str::to_string)
        .collect()
}

/// The lock a cleanup of `host` takes for its own work (see `HostMap::shared_lock`).
pub fn cleanup_shared_lock(ws: &Workspace, host: &str, is_local: bool) -> Option<String> {
    let map = HostMap::build(ws, &[]);
    let host = if is_local { map.local.clone() } else { host.to_string() };
    map.shared_lock(ws, &host).map(str::to_string)
}

pub fn exclusive_hosts(ws: &Workspace, conn: &mut Connection, opts: &ExclusiveHostsOptions) -> Result<ExclusiveHostsReport> {
    let rep = resource_status(ws, conn)?;
    let mut extra_commands: BTreeMap<i64, Vec<String>> = BTreeMap::new();
    for t in collect_tickets(&rep) {
        if let Ok(cmd) = conn.query_row(
            "SELECT command FROM resource_tickets WHERE seq = ?1",
            [t.seq],
            |r| r.get::<_, String>(0),
        ) {
            if !cmd.trim().is_empty() {
                extra_commands.entry(t.seq).or_default().push(cmd);
            }
        }
        for jid in &t.job_ids {
            if let Ok(cmd) = conn.query_row(
                "SELECT command FROM jobs WHERE id = ?1",
                [jid],
                |r| r.get::<_, String>(0),
            ) {
                if !cmd.trim().is_empty() {
                    extra_commands.entry(t.seq).or_default().push(cmd);
                }
            }
        }
    }
    Ok(exclusive_hosts_from_status_with_commands(ws, &rep, opts, now_iso(), &extra_commands))
}

#[cfg(test)]
#[path = "exclusive_hosts_tests.rs"]
mod tests;
