//! `peerswarm resource exclusive-hosts`: the one source saying which hosts are in use, so host
//! cleanup, previews and storage scans skip them before any SSH (#585 design review #1799 A10).
//!
//! A host is in use when a held or queued `exclusive` ticket maps to it, a held or queued ticket
//! holds one of its capacity-1 serving locks (its own capacity-1 shared lock, or a lock several
//! hosts share such as `sparks`), or an `exclusive` ticket names a lock that maps to no host (then
//! every host is in use). Reads the lease tables through [`resource_status`], which reaps dead
//! tickets exactly as `peerswarm resource status` does; nothing else is written.

use crate::config::{parse_pool_count_token, Workspace};
use crate::models::now_iso;
use crate::resource::{local_coordinator_host_label, resource_status, LeaseHolderAttribution, ResourceStatusReport};
use anyhow::Result;
use rusqlite::{Connection, OptionalExtension};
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

/// One command string paired with its verified execution workdir (if known).
#[derive(Debug, Clone, PartialEq, Eq)]
struct CommandSource {
    command: String,
    workdir: Option<std::path::PathBuf>,
}

/// One active ticket rebuilt from the per-resource rows of [`ResourceStatusReport`].
#[derive(Debug, Clone)]
struct TicketView {
    seq: i64,
    held: bool,
    exclusive: bool,
    resources: Vec<String>,
    /// Multi-slot (`capacity > 1`) resources where this held ticket owns ALL `capacity` slots
    /// (e.g. `sparks:8` acquiring all 3/3 slots on `kakapo` with `exclusive_members = true`).
    full_cap_resources: Vec<String>,
    owner: String,
    attribution: LeaseHolderAttribution,
    job_ids: Vec<i64>,
    commands: Vec<CommandSource>,
    /// True if any linked ticket/job command source could not be loaded (fail closed).
    opaque_commands: bool,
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
                full_cap_resources: Vec::new(),
                owner: h.owner.clone(),
                attribution: h.holder.clone(),
                job_ids: Vec::new(),
                commands: Vec::new(),
                opaque_commands: false,
            });
            if !t.resources.contains(&entry.name) {
                t.resources.push(entry.name.clone());
            }
            if entry.capacity > 1
                && h.slots.len() >= entry.capacity
                && !t.full_cap_resources.contains(&entry.name)
            {
                t.full_cap_resources.push(entry.name.clone());
            }
            if !h.command.trim().is_empty() {
                let src = CommandSource { command: h.command.clone(), workdir: None };
                if !t.commands.contains(&src) {
                    t.commands.push(src);
                }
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
                full_cap_resources: Vec::new(),
                owner: q.owner.clone(),
                attribution: q.holder.clone(),
                job_ids: Vec::new(),
                commands: Vec::new(),
                opaque_commands: false,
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

#[derive(Debug, Clone)]
struct ShellWord {
    text: String,
    /// True iff `text` starts with `<IDENT>=` where `<IDENT>` is a valid shell variable name
    /// and every character through the first `=` was unquoted and unescaped.
    unquoted_assign_prefix: bool,
    /// True iff the entire word came from a single `'...'` quoted span.
    whole_single_quoted: bool,
    /// True iff any quoting or escaping appeared in the word.
    any_quoted: bool,
    /// True iff `text` starts with `--...=` where every character through `=` was unquoted.
    unquoted_flag_eq_prefix: bool,
}

fn is_shell_ident(s: &str) -> bool {
    let mut chars = s.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

fn split_env_assignment(s: &str) -> Option<(&str, &str)> {
    let (k, v) = s.split_once('=')?;
    is_shell_ident(k).then_some((k, v))
}

fn is_spark_env_key(key: &str) -> bool {
    key == "SPARK_HOSTS"
}

fn cmd_basename(cmd: &str) -> &str {
    cmd.rsplit('/').next().unwrap_or(cmd)
}

fn is_python_cmd(base: &str) -> bool {
    base == "python"
        || base == "python3"
        || base
            .strip_prefix("python3.")
            .is_some_and(|rest| !rest.is_empty() && rest.chars().all(|c| c.is_ascii_digit()))
}

#[derive(Debug, Clone)]
struct TrustedRepoRoots {
    repo_roots: Vec<std::path::PathBuf>,
    peers_dirs: Vec<std::path::PathBuf>,
}

impl TrustedRepoRoots {
    fn from_workspace(ws: &Workspace) -> Self {
        let mut repo_roots = vec![ws.repo_root.clone()];
        if let Ok(canon) = ws.repo_root.canonicalize() {
            if !repo_roots.contains(&canon) {
                repo_roots.push(canon);
            }
        }
        let peers = ws.state_dir.join("peers");
        let mut peers_dirs = vec![peers.clone()];
        if let Ok(canon) = peers.canonicalize() {
            if !peers_dirs.contains(&canon) {
                peers_dirs.push(canon);
            }
        }
        Self { repo_roots, peers_dirs }
    }

    fn is_trusted_root_lexical(&self, dir: &std::path::Path) -> bool {
        use std::path::Component;
        if !dir.is_absolute()
            || dir.components().any(|c| matches!(c, Component::ParentDir | Component::CurDir))
        {
            return false;
        }
        if self.repo_roots.iter().any(|r| r == dir) {
            return true;
        }
        for peers_dir in &self.peers_dirs {
            if let Ok(rel) = dir.strip_prefix(peers_dir) {
                let comps: Vec<&std::ffi::OsStr> = rel
                    .components()
                    .filter_map(|c| match c {
                        Component::Normal(s) => Some(s),
                        _ => None,
                    })
                    .collect();
                if comps.len() != rel.components().count() {
                    continue;
                }
                // Match `<state_dir>/peers/<peer>/main` or `<state_dir>/peers/<peer>/tasks/<task>`.
                let ok = (comps.len() == 2 && comps[1] == "main")
                    || (comps.len() == 3 && comps[1] == "tasks");
                if ok {
                    return true;
                }
            }
        }
        false
    }

    fn is_trusted_root(&self, dir: &std::path::Path) -> bool {
        if !self.is_trusted_root_lexical(dir) {
            return false;
        }
        // If the directory exists on disk (e.g., symlink check), its canonical path must also be trusted.
        match dir.canonicalize() {
            Ok(canon) => self.is_trusted_root_lexical(&canon),
            Err(_) => true,
        }
    }

    fn resolve_trusted_local_workdir(&self, host: &str, workdir: &str) -> Option<std::path::PathBuf> {
        if host.trim() != "local" {
            return None;
        }
        let trimmed = workdir.trim();
        if trimmed.is_empty() {
            return None;
        }
        let p = std::path::Path::new(trimmed);
        (p.is_absolute() && self.is_trusted_root(p)).then(|| p.to_path_buf())
    }

    fn strip_trusted_launcher_rel_lexical<'a>(&self, abs: &'a str) -> Option<&'a str> {
        if !abs.starts_with('/') || abs.split('/').any(|seg| seg == ".." || seg == ".") {
            return None;
        }
        for rel in ["run.sh", "scripts/launch/run-family.sh", "scripts/bench/golden-run.py"] {
            let suffix = format!("/{rel}");
            if let Some(root_str) = abs.strip_suffix(&suffix) {
                if !root_str.is_empty() && self.is_trusted_root(std::path::Path::new(root_str)) {
                    return Some(rel);
                }
            }
        }
        None
    }

    /// Verify a launcher path both lexically AND by canonicalizing the launcher file itself so a
    /// symlink inside a trusted root pointing outside (or a missing file) cannot narrow Spark
    /// coverage.
    fn verify_trusted_absolute_launcher<'a>(&self, abs: &'a str) -> Option<&'a str> {
        let rel = self.strip_trusted_launcher_rel_lexical(abs)?;
        let canon = std::path::Path::new(abs).canonicalize().ok()?;
        if !canon.is_file() {
            return None;
        }
        let canon_str = canon.to_str()?;
        let canon_rel = self.strip_trusted_launcher_rel_lexical(canon_str)?;
        (canon_rel == rel).then_some(rel)
    }

    /// Resolve a verified relative launcher against its actual trusted working directory and
    /// canonicalize the file on disk. Fails closed if `workdir` is untrusted, the file is missing,
    /// or a symlink escapes the trusted repo roots.
    fn verify_trusted_relative_launcher(&self, workdir: &std::path::Path, rel: &str) -> bool {
        if !self.is_trusted_root(workdir) {
            return false;
        }
        let candidate = workdir.join(rel);
        let Some(candidate_str) = candidate.to_str() else {
            return false;
        };
        self.verify_trusted_absolute_launcher(candidate_str) == Some(rel)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum VerifiedSparkLauncher {
    /// `./run.sh` or `scripts/launch/run-family.sh`: verified to bound Spark hosts strictly via
    /// `SPARK_HOSTS` env or `--set SPARK_HOSTS=...` (`scripts/launch/run-family.sh:104`).
    RunFamily,
    /// `scripts/bench/golden-run.py`: verified to bound Spark hosts strictly via CLI
    /// `--spark-hosts H1,H2,...` (`scripts/bench/golden-run.py:474-481, 2388`).
    GoldenRun,
}

fn classify_verified_spark_launcher(
    path: &str,
    workdir: Option<&std::path::Path>,
    roots: &TrustedRepoRoots,
) -> Option<VerifiedSparkLauncher> {
    if path.is_empty() || path.starts_with('-') || path.split('/').any(|seg| seg == "..") {
        return None;
    }
    if path.starts_with('/') {
        let rel = roots.verify_trusted_absolute_launcher(path)?;
        return match rel {
            "run.sh" | "scripts/launch/run-family.sh" => Some(VerifiedSparkLauncher::RunFamily),
            "scripts/bench/golden-run.py" => Some(VerifiedSparkLauncher::GoldenRun),
            _ => None,
        };
    }
    // Reject bare `run.sh` (which resolves via `PATH`); require explicit `./run.sh` or exact repo-relative path.
    let (rel, launcher) = if path == "./run.sh" {
        ("run.sh", VerifiedSparkLauncher::RunFamily)
    } else {
        match path.strip_prefix("./").unwrap_or(path) {
            "scripts/launch/run-family.sh" => ("scripts/launch/run-family.sh", VerifiedSparkLauncher::RunFamily),
            "scripts/bench/golden-run.py" => ("scripts/bench/golden-run.py", VerifiedSparkLauncher::GoldenRun),
            _ => return None,
        }
    };
    // Resolve and verify the relative launcher against the actual trusted workdir; fail closed if unavailable.
    let wd = workdir?;
    roots.verify_trusted_relative_launcher(wd, rel).then_some(launcher)
}

/// Lex a single simple POSIX-like command fail-closed.
///
/// Strips trailing `#` comments at unquoted word boundaries. Rejects compound chains (`;`, `&&`,
/// `||`, `|`), backgrounding (`&`), multi-line scripts (`\n`), subshells (`(`, `)`),
/// redirections/heredocs (`<`, `>`), command/variable expansions (`$`, `` ` ``), and unclosed
/// quotes or dangling escapes.
fn lex_simple_command(cmd: &str) -> Option<Vec<ShellWord>> {
    let trimmed = cmd.trim();
    if trimmed.is_empty() {
        return None;
    }
    let mut words: Vec<ShellWord> = Vec::new();
    let mut chars = trimmed.chars().peekable();
    while let Some(&ch) = chars.peek() {
        if matches!(ch, ' ' | '\t' | '\r') {
            chars.next();
            continue;
        }
        // Unquoted `#` at a word boundary starts a comment to end-of-line.
        if ch == '#' {
            for c in chars.by_ref() {
                if c == '\n' {
                    break;
                }
            }
            // Any non-whitespace after a newline makes this a multi-command script -> fail closed.
            if chars.any(|c| !c.is_whitespace()) {
                return None;
            }
            break;
        }
        if matches!(ch, '\n' | ';' | '&' | '|' | '(' | ')' | '<' | '>' | '`' | '$') {
            return None;
        }
        let mut text = String::new();
        let mut any_quoted = false;
        let mut saw_unquoted_eq = false;
        let mut saw_quoted_before_eq = false;
        let mut single_quote_spans = 0usize;
        let mut other_spans = 0usize;

        while let Some(&c) = chars.peek() {
            if matches!(c, ' ' | '\t' | '\r') {
                break;
            }
            if matches!(c, '\n' | ';' | '&' | '|' | '(' | ')' | '<' | '>' | '`' | '$') {
                return None;
            }
            match c {
                '\'' => {
                    chars.next();
                    any_quoted = true;
                    single_quote_spans += 1;
                    if !saw_unquoted_eq {
                        saw_quoted_before_eq = true;
                    }
                    let mut closed = false;
                    for qc in chars.by_ref() {
                        if qc == '\'' {
                            closed = true;
                            break;
                        }
                        text.push(qc);
                    }
                    if !closed {
                        return None;
                    }
                }
                '"' => {
                    chars.next();
                    any_quoted = true;
                    other_spans += 1;
                    if !saw_unquoted_eq {
                        saw_quoted_before_eq = true;
                    }
                    let mut closed = false;
                    while let Some(qc) = chars.next() {
                        match qc {
                            '"' => {
                                closed = true;
                                break;
                            }
                            '$' | '`' => return None,
                            '\\' => {
                                let next = chars.next()?;
                                match next {
                                    '"' | '\\' | '$' | '`' => text.push(next),
                                    '\n' => {}
                                    other => {
                                        text.push('\\');
                                        text.push(other);
                                    }
                                }
                            }
                            other => text.push(other),
                        }
                    }
                    if !closed {
                        return None;
                    }
                }
                '\\' => {
                    chars.next();
                    any_quoted = true;
                    other_spans += 1;
                    if !saw_unquoted_eq {
                        saw_quoted_before_eq = true;
                    }
                    let next = chars.next()?;
                    if next != '\n' {
                        text.push(next);
                    }
                }
                other => {
                    chars.next();
                    other_spans += 1;
                    if other == '=' && !saw_unquoted_eq {
                        saw_unquoted_eq = true;
                    }
                    text.push(other);
                }
            }
        }

        let unquoted_assign_prefix = saw_unquoted_eq
            && !saw_quoted_before_eq
            && text.split_once('=').is_some_and(|(k, _)| is_shell_ident(k));
        let unquoted_flag_eq_prefix =
            saw_unquoted_eq && !saw_quoted_before_eq && text.starts_with("--");
        let whole_single_quoted = single_quote_spans == 1 && other_spans == 0;
        words.push(ShellWord {
            text,
            unquoted_assign_prefix,
            whole_single_quoted,
            any_quoted,
            unquoted_flag_eq_prefix,
        });
    }
    if words.is_empty() { None } else { Some(words) }
}

fn parse_spark_host_list(raw: &str, spark_hosts: &[String]) -> Option<Vec<String>> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.contains('$') {
        return None;
    }
    let mut out: Vec<String> = Vec::new();
    for part in trimmed.split(',') {
        let part = part.trim();
        if part.is_empty() {
            return None;
        }
        let host_port = match part.split_once('@') {
            Some((user, rest)) => {
                if user.is_empty()
                    || !user
                        .chars()
                        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'))
                {
                    return None;
                }
                rest
            }
            None => part,
        };
        let base = match host_port.split_once(':') {
            Some((host, port)) => {
                if port.is_empty() || !port.chars().all(|c| c.is_ascii_digit()) {
                    return None;
                }
                host
            }
            None => host_port,
        };
        if !spark_hosts.iter().any(|h| h == base) {
            return None;
        }
        if !out.iter().any(|h| h == base) {
            out.push(base.to_string());
        }
    }
    if out.is_empty() { None } else { Some(out) }
}

fn merge_hosts(dst: &mut Vec<String>, src: &[String]) {
    for h in src {
        if !dst.iter().any(|x| x == h) {
            dst.push(h.clone());
        }
    }
}

fn same_host_set(a: &[String], b: &[String]) -> bool {
    a.len() == b.len() && a.iter().all(|h| b.contains(h))
}

/// Extract explicit Spark targets from a SINGLE unambiguous simple command invoking a verified
/// launcher (`./run.sh`, `scripts/launch/run-family.sh`, or `scripts/bench/golden-run.py`).
///
/// Fails closed (`None`) on arbitrary scripts/binaries, compound commands, comments-only,
/// shell/inline-code wrappers (`bash -c`, `sh -c`, `python -c`), dynamic variables (`$`),
/// mismatched env/flag mechanisms (e.g. `SPARK_HOSTS=...` on `golden-run.py`), or
/// unrecognized/conflicting target values.
fn parse_single_command_spark_targets(
    cmd: &str,
    workdir: Option<&std::path::Path>,
    spark_hosts: &[String],
    roots: &TrustedRepoRoots,
) -> Option<Vec<String>> {
    let words = lex_simple_command(cmd)?;
    let mut idx = 0usize;
    let mut env_spark_hosts: Option<Vec<String>> = None;
    let mut env_spark_count: Option<usize> = None;

    // 1. Leading shell env assignments (`KEY=VAL` before the command word).
    while idx < words.len() && words[idx].unquoted_assign_prefix {
        let (key, val) = words[idx].text.split_once('=')?;
        if is_spark_env_key(key) {
            env_spark_hosts = Some(parse_spark_host_list(val, spark_hosts)?);
        } else if key == "SPARK_COUNT" {
            let n = val.trim().parse::<usize>().ok()?;
            env_spark_count = Some(n);
        }
        idx += 1;
    }
    if idx >= words.len() {
        return None;
    }

    // 2. Unwrap `env [opts] [KEY=VAL ...] CMD ...` (bounded).
    for _ in 0..4 {
        if idx >= words.len() || cmd_basename(&words[idx].text) != "env" {
            break;
        }
        idx += 1;
        while idx < words.len() {
            let w = &words[idx].text;
            if w == "--" {
                idx += 1;
                break;
            }
            if matches!(w.as_str(), "-i" | "--ignore-environment") {
                // `-i` clears inherited/leading env assignments prior to this `env`.
                env_spark_hosts = None;
                env_spark_count = None;
                idx += 1;
            } else if matches!(w.as_str(), "-0" | "--null" | "-v" | "--debug") {
                idx += 1;
            } else if matches!(w.as_str(), "-u" | "--unset") {
                let next = words.get(idx + 1)?;
                if is_spark_env_key(&next.text) || next.text == "SPARK_COUNT" {
                    return None;
                }
                idx += 2;
            } else if let Some(k) = w.strip_prefix("--unset=") {
                if is_spark_env_key(k) || k == "SPARK_COUNT" {
                    return None;
                }
                idx += 1;
            } else if w.starts_with('-') {
                // Reject `-C`/`--chdir`, `-S`/`--split-string`, and any unknown `env` flag fail-closed.
                return None;
            } else {
                break;
            }
        }
        while idx < words.len() {
            let Some((key, val)) = split_env_assignment(&words[idx].text) else {
                break;
            };
            if is_spark_env_key(key) {
                env_spark_hosts = Some(parse_spark_host_list(val, spark_hosts)?);
            } else if key == "SPARK_COUNT" {
                let n = val.trim().parse::<usize>().ok()?;
                env_spark_count = Some(n);
            }
            idx += 1;
        }
    }
    if idx >= words.len() {
        return None;
    }

    // 3. Require a verified launcher with known target-bounding semantics; fail closed otherwise.
    let cmd_word = &words[idx].text;
    if cmd_word.is_empty() {
        return None;
    }
    let base = cmd_basename(cmd_word);
    let (launcher, args_start) = if is_python_cmd(base) {
        let mut a = idx + 1;
        while a < words.len() {
            let opt = &words[a].text;
            if matches!(
                opt.as_str(),
                "-u" | "-B" | "-E" | "-I" | "-O" | "-OO" | "-P" | "-s" | "-S" | "-v" | "-q" | "-b" | "-bb" | "-d"
            ) {
                a += 1;
            } else if matches!(opt.as_str(), "-W" | "-X") {
                words.get(a + 1)?;
                a += 2;
            } else if opt.starts_with('-') {
                // Reject `-c`, `-m`, `-`, `-i`, and unknown interpreter flags fail-closed.
                return None;
            } else {
                break;
            }
        }
        let script = words.get(a)?;
        match classify_verified_spark_launcher(&script.text, workdir, roots)? {
            VerifiedSparkLauncher::GoldenRun => (VerifiedSparkLauncher::GoldenRun, a + 1),
            VerifiedSparkLauncher::RunFamily => return None,
        }
    } else if matches!(base, "bash" | "sh") {
        // Only allow direct execution of a verified shell launcher (`bash ./run.sh`); reject `-c`, `-lc`, etc.
        let script = words.get(idx + 1)?;
        match classify_verified_spark_launcher(&script.text, workdir, roots)? {
            VerifiedSparkLauncher::RunFamily => (VerifiedSparkLauncher::RunFamily, idx + 2),
            VerifiedSparkLauncher::GoldenRun => return None,
        }
    } else {
        (classify_verified_spark_launcher(cmd_word, workdir, roots)?, idx + 1)
    };

    // 4. Parse only the verified target mechanism owned by this launcher.
    match launcher {
        VerifiedSparkLauncher::RunFamily => {
            let mut set_spark_hosts: Option<Vec<String>> = None;
            let mut set_spark_count: Option<usize> = None;
            let mut a = args_start;
            while a < words.len() {
                let w = &words[a];
                if !w.any_quoted && w.text == "--" {
                    // `run.sh`/`run-family.sh` does not accept `--`; fail closed if options follow.
                    return None;
                }
                if matches!(w.text.as_str(), "--sparks" | "--spark-hosts")
                    || w.text.starts_with("--sparks=")
                    || w.text.starts_with("--spark-hosts=")
                {
                    // Not a valid `run.sh`/`run-family.sh` flag; fail closed.
                    return None;
                }
                let set_kv = if !w.any_quoted && w.text == "--set" {
                    let next = words.get(a + 1)?;
                    a += 2;
                    Some(next.text.as_str())
                } else if w.unquoted_flag_eq_prefix {
                    if let Some(rest) = w.text.strip_prefix("--set=") {
                        a += 1;
                        Some(rest)
                    } else {
                        a += 1;
                        None
                    }
                } else {
                    a += 1;
                    None
                };
                if let Some(kv) = set_kv {
                    let (key, val) = kv.split_once('=')?;
                    if key == "SPARK_HOSTS" {
                        let parsed = parse_spark_host_list(val, spark_hosts)?;
                        if let Some(prev) = &set_spark_hosts {
                            if !same_host_set(prev, &parsed) {
                                return None;
                            }
                        }
                        set_spark_hosts = Some(parsed);
                    } else if key == "SPARK_COUNT" {
                        let n = val.trim().parse::<usize>().ok()?;
                        if let Some(prev) = set_spark_count {
                            if prev != n {
                                return None;
                            }
                        }
                        set_spark_count = Some(n);
                    }
                }
            }
            let found = match (env_spark_hosts, set_spark_hosts) {
                (Some(e), Some(s)) => {
                    if !same_host_set(&e, &s) {
                        return None;
                    }
                    e
                }
                (Some(e), None) => e,
                (None, Some(s)) => s,
                (None, None) => return None,
            };
            let count = match (env_spark_count, set_spark_count) {
                (Some(e), Some(s)) if e != s => return None,
                (Some(e), _) => Some(e),
                (None, s) => s,
            };
            if let Some(cnt) = count {
                if cnt == 0 || cnt != found.len() {
                    return None;
                }
            }
            Some(found)
        }
        VerifiedSparkLauncher::GoldenRun => {
            // `scripts/bench/golden-run.py` strictly uses `--spark-hosts` CLI flag and ignores `SPARK_HOSTS` env.
            let mut found: Option<Vec<String>> = None;
            let mut a = args_start;
            while a < words.len() {
                let w = &words[a];
                if !w.any_quoted && w.text == "--" {
                    if words[a + 1..].iter().any(|t| {
                        matches!(t.text.as_str(), "--sparks" | "--spark-hosts")
                            || t.text.starts_with("--sparks=")
                            || t.text.starts_with("--spark-hosts=")
                    }) {
                        return None;
                    }
                    break;
                }
                if matches!(w.text.as_str(), "--sparks") || w.text.starts_with("--sparks=") {
                    return None;
                }
                let allow_flag_eq =
                    w.unquoted_flag_eq_prefix || (w.whole_single_quoted && w.text.contains(','));
                if allow_flag_eq {
                    if let Some(val) = w.text.strip_prefix("--spark-hosts=") {
                        if found.is_some() {
                            return None;
                        }
                        found = Some(parse_spark_host_list(val, spark_hosts)?);
                        a += 1;
                        continue;
                    }
                }
                if !w.any_quoted && w.text == "--spark-hosts" {
                    if found.is_some() {
                        return None;
                    }
                    let next = words.get(a + 1)?;
                    found = Some(parse_spark_host_list(&next.text, spark_hosts)?);
                    a += 2;
                    continue;
                }
                a += 1;
            }
            found
        }
    }
}

/// Extract an explicit strict subset of Spark hostnames targeted across all associated non-empty
/// command sources (G7).
///
/// Every non-empty command in `commands` MUST be a single unambiguous simple command invoking a
/// verified Spark launcher (`./run.sh`, `scripts/launch/run-family.sh`, or
/// `scripts/bench/golden-run.py`) with its verified target option (`SPARK_HOSTS` / `--set SPARK_HOSTS=...`
/// for `run.sh`/`run-family.sh`, or `--spark-hosts` for `golden-run.py`). If ANY non-empty command
/// source invokes an unverified script/binary, is opaque, compound (`;`, `&&`, `||`, `|`),
/// shell-wrapped (`bash -c`, `python -c`), dynamic (`$`), or ambiguous, this fails closed to `None`
/// (all Sparks covered). When multiple non-empty sources all establish explicit targets, their union
/// is returned provided `1 <= union.len() < spark_hosts.len()`.
fn explicit_spark_targets_with_roots(
    commands: &[CommandSource],
    spark_hosts: &[String],
    roots: &TrustedRepoRoots,
) -> Option<Vec<String>> {
    if spark_hosts.len() < 2 {
        return None;
    }
    let mut found: Vec<String> = Vec::new();
    let mut saw_nonempty = false;

    for src in commands {
        if src.command.trim().is_empty() {
            continue;
        }
        saw_nonempty = true;
        let targets = parse_single_command_spark_targets(
            &src.command,
            src.workdir.as_deref(),
            spark_hosts,
            roots,
        )?;
        merge_hosts(&mut found, &targets);
    }
    if !saw_nonempty || found.is_empty() || found.len() >= spark_hosts.len() {
        return None;
    }
    Some(spark_hosts.iter().filter(|h| found.contains(h)).cloned().collect())
}

#[cfg(test)]
fn explicit_spark_targets_for_workspace(
    ws: &Workspace,
    commands: &[(&str, Option<&std::path::Path>)],
    spark_hosts: &[String],
) -> Option<Vec<String>> {
    let roots = TrustedRepoRoots::from_workspace(ws);
    let srcs: Vec<CommandSource> = commands
        .iter()
        .map(|(c, w)| CommandSource {
            command: (*c).to_string(),
            workdir: w.map(std::path::Path::to_path_buf),
        })
        .collect();
    explicit_spark_targets_with_roots(&srcs, spark_hosts, &roots)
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

#[derive(Debug, Default)]
struct TicketCommandInfo {
    commands: Vec<CommandSource>,
    /// True when a ticket or linked job command could not be loaded (missing row or DB error).
    opaque: bool,
}

fn load_ticket_commands(
    conn: &Connection,
    tickets: &[TicketView],
    roots: &TrustedRepoRoots,
) -> BTreeMap<i64, TicketCommandInfo> {
    let mut out: BTreeMap<i64, TicketCommandInfo> = BTreeMap::new();
    for t in tickets {
        let info = out.entry(t.seq).or_default();
        let mut linked_job_ids: Vec<i64> = t.job_ids.clone();
        let mut ticket_cmd: Option<String> = None;
        match conn
            .query_row(
                "SELECT command, job_id, fenced_job_id FROM resource_tickets WHERE seq = ?1",
                [t.seq],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<i64>>(1)?, r.get::<_, Option<i64>>(2)?)),
            )
            .optional()
        {
            Ok(Some((cmd, job_id, fenced_job_id))) => {
                if !cmd.trim().is_empty() {
                    ticket_cmd = Some(cmd);
                }
                for jid in [job_id, fenced_job_id].into_iter().flatten() {
                    if !linked_job_ids.contains(&jid) {
                        linked_job_ids.push(jid);
                    }
                }
            }
            Ok(None) | Err(_) => {
                info.opaque = true;
            }
        }
        let mut job_workdirs: Vec<std::path::PathBuf> = Vec::new();
        let push_src = |src: CommandSource, info: &mut TicketCommandInfo| {
            if !src.command.trim().is_empty() && !info.commands.contains(&src) {
                info.commands.push(src);
            }
        };
        // Also collect any jobs linked via `jobs.ticket_seq = t.seq` (not subject to status's LIMIT 300).
        match conn.prepare("SELECT id, host, command, workdir FROM jobs WHERE ticket_seq = ?1") {
            Ok(mut st) => match st.query_map([t.seq], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                ))
            }) {
                Ok(rows) => {
                    for row in rows {
                        match row {
                            Ok((jid, host, cmd, workdir)) => {
                                if !linked_job_ids.contains(&jid) {
                                    linked_job_ids.push(jid);
                                }
                                match roots.resolve_trusted_local_workdir(&host, &workdir) {
                                    Some(wd) => {
                                        if !job_workdirs.contains(&wd) {
                                            job_workdirs.push(wd.clone());
                                        }
                                        push_src(CommandSource { command: cmd, workdir: Some(wd) }, info);
                                    }
                                    None => {
                                        info.opaque = true;
                                    }
                                }
                            }
                            Err(_) => {
                                info.opaque = true;
                            }
                        }
                    }
                }
                Err(_) => {
                    info.opaque = true;
                }
            },
            Err(_) => {
                info.opaque = true;
            }
        }
        for jid in &linked_job_ids {
            match conn
                .query_row("SELECT host, command, workdir FROM jobs WHERE id = ?1", [jid], |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?))
                })
                .optional()
            {
                Ok(Some((host, cmd, workdir))) => match roots.resolve_trusted_local_workdir(&host, &workdir) {
                    Some(wd) => {
                        if !job_workdirs.contains(&wd) {
                            job_workdirs.push(wd.clone());
                        }
                        push_src(CommandSource { command: cmd, workdir: Some(wd) }, info);
                    }
                    None => {
                        info.opaque = true;
                    }
                },
                Ok(None) | Err(_) => {
                    info.opaque = true;
                }
            }
        }
        // Only inherit a workdir onto `resource_tickets.command` when all linked jobs share a
        // single unambiguous trusted workdir; otherwise keep `workdir: None` (requires absolute path).
        let ticket_wd = if job_workdirs.len() == 1 { Some(job_workdirs[0].clone()) } else { None };
        if let Some(cmd) = ticket_cmd {
            push_src(CommandSource { command: cmd, workdir: ticket_wd }, info);
        }
    }
    out
}

struct EvaluatedExclusiveHosts {
    report: ExclusiveHostsReport,
    tickets: Vec<TicketView>,
    sparks_covered: Vec<String>,
    narrowed_sparks_by_seq: BTreeMap<i64, Vec<String>>,
}

/// Build the in-use report from an already loaded `resource status` report (no DB access).
/// Tickets with linked jobs or queued tickets without DB command inspection fail closed for G7 narrowing.
pub fn exclusive_hosts_from_status(
    ws: &Workspace,
    rep: &ResourceStatusReport,
    opts: &ExclusiveHostsOptions,
    generated_at: String,
) -> ExclusiveHostsReport {
    evaluate_exclusive_hosts(ws, rep, opts, generated_at, None).report
}

/// Build the in-use report from an already loaded `resource status` report, loading ticket and
/// linked job commands from `conn` for G7 narrowing (read-only on `conn`).
pub fn exclusive_hosts_from_status_with_conn(
    ws: &Workspace,
    conn: &Connection,
    rep: &ResourceStatusReport,
    opts: &ExclusiveHostsOptions,
    generated_at: String,
) -> ExclusiveHostsReport {
    let all_tickets = collect_tickets(rep);
    let roots = TrustedRepoRoots::from_workspace(ws);
    let db_cmds = load_ticket_commands(conn, &all_tickets, &roots);
    evaluate_exclusive_hosts(ws, rep, opts, generated_at, Some(&db_cmds)).report
}

fn evaluate_exclusive_hosts(
    ws: &Workspace,
    rep: &ResourceStatusReport,
    opts: &ExclusiveHostsOptions,
    generated_at: String,
    db_commands: Option<&BTreeMap<i64, TicketCommandInfo>>,
) -> EvaluatedExclusiveHosts {
    let tickets: Vec<TicketView> = collect_tickets(rep)
        .into_iter()
        .filter(|t| !opts.ignore_tickets.contains(&t.seq))
        .filter(|t| !t.job_ids.iter().any(|j| opts.ignore_jobs.contains(j)))
        .map(|mut t| {
            match db_commands {
                Some(map) => match map.get(&t.seq) {
                    Some(info) => {
                        if info.opaque {
                            t.opaque_commands = true;
                        }
                        // Replace status-only commands with DB-resolved workdir-bound CommandSources.
                        t.commands = info.commands.clone();
                    }
                    None => {
                        t.opaque_commands = true;
                    }
                },
                None => {
                    // Without DB access we cannot inspect linked job commands or queued ticket commands.
                    if !t.job_ids.is_empty() || !t.held {
                        t.opaque_commands = true;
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
    let sparks_covered = map.covered("sparks").to_vec();
    if sparks_covered.len() >= 2 {
        let roots = TrustedRepoRoots::from_workspace(ws);
        for t in &tickets {
            if !t.exclusive && !t.opaque_commands && t.resources.iter().any(|r| r == "sparks") {
                if let Some(subset) =
                    explicit_spark_targets_with_roots(&t.commands, &sparks_covered, &roots)
                {
                    narrowed_sparks_by_seq.insert(t.seq, subset);
                }
            }
        }
    }

    let mut unmapped_tickets = Vec::new();
    // (rank, seq, lock) candidates that put every host in use.
    let mut global: Vec<(u8, i64, String)> = Vec::new();
    for t in &tickets {
        let unmapped: Vec<String> = t
            .resources
            .iter()
            .filter(|r| {
                // Counted pool tokens (`gpu:1`, `sparks:2`, ...) are mapped via `rep.pools`, not
                // unmapped concrete locks.
                if let Some((pool_name, _)) = parse_pool_count_token(r) {
                    if ws.allocatable_pool(pool_name).is_some() {
                        return false;
                    }
                }
                map.covered(r).is_empty()
            })
            .cloned()
            .collect();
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

    // Queued `<pool>:<N>` saturation map (#1285): queued pool count requests mark eligible pool
    // member hosts as busy (`REASON_SERVING_LOCK_QUEUED`) ONLY when
    // `|F_all(P)| <= Σ feasible_queued_demand(P)` (and `feasible_queued_demand > 0`), respecting
    // `opts.ignore_tickets` and `opts.ignore_jobs`.
    let mut saturated_pool_host_blocks: BTreeMap<String, Vec<(i64, String, Option<String>)>> =
        BTreeMap::new();
    for pool_summary in &rep.pools {
        let mut effective_demand: usize = 0;
        let mut first_feasible: Option<&crate::resource::QueueSummary> = None;
        for q in &pool_summary.queued {
            if q.infeasible_reason.is_some() {
                continue;
            }
            if opts.ignore_tickets.contains(&q.seq) {
                continue;
            }
            if [q.job_id, q.holder.job_id]
                .into_iter()
                .flatten()
                .any(|jid| opts.ignore_jobs.contains(&jid))
            {
                continue;
            }
            let (_, p_counts) = ws.parse_ticket_tokens(&q.resources);
            let cnt = p_counts.get(&pool_summary.name).copied().unwrap_or(0);
            if cnt == 0 {
                continue;
            }
            effective_demand = effective_demand.saturating_add(cnt);
            if first_feasible.is_none() {
                first_feasible = Some(q);
            }
        }
        if effective_demand == 0 || pool_summary.free_members.len() > effective_demand {
            continue;
        }
        let Some(q) = first_feasible else {
            continue;
        };
        let label = {
            let trimmed = q.owner.trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.chars().take(HOLDER_MAX_CHARS).collect::<String>())
            }
        };
        for member in &pool_summary.eligible_members {
            for covered_host in map.covered(member) {
                saturated_pool_host_blocks
                    .entry(covered_host.clone())
                    .or_default()
                    .push((q.seq, pool_summary.name.clone(), label.clone()));
            }
        }
    }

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
                let reason = if (t.exclusive || (t.held && t.full_cap_resources.contains(r)))
                    && map.covered(r).iter().any(|h| h == host)
                {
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
        if let Some(pool_blocks) = saturated_pool_host_blocks.get(host) {
            for (seq, pool_name, _) in pool_blocks {
                cands.push((reason_rank(REASON_SERVING_LOCK_QUEUED), *seq, pool_name.clone()));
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
                let holder = tickets
                    .iter()
                    .find(|t| t.seq == seq)
                    .and_then(holder_label)
                    .or_else(|| {
                        saturated_pool_host_blocks
                            .get(host)
                            .and_then(|v| v.iter().find(|(s, _, _)| *s == seq))
                            .and_then(|(_, _, h)| h.clone())
                    });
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

    let report = ExclusiveHostsReport {
        schema: EXCLUSIVE_HOSTS_SCHEMA,
        reaped: rep.reaped,
        generated_at,
        unmapped_exclusive,
        unmapped_tickets,
        hosts,
    };
    EvaluatedExclusiveHosts { report, tickets, sparks_covered, narrowed_sparks_by_seq }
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

/// Map each configured (and extra) resource lock to the canonical host names it covers.
pub(crate) fn resource_covered_hosts(
    ws: &Workspace,
    extra_locks: &[String],
) -> BTreeMap<String, Vec<String>> {
    HostMap::build(ws, extra_locks).covers
}

/// The lock a cleanup of `host` takes for its own work (see `HostMap::shared_lock`).
pub fn cleanup_shared_lock(ws: &Workspace, host: &str, is_local: bool) -> Option<String> {
    let map = HostMap::build(ws, &[]);
    let host = if is_local { map.local.clone() } else { host.to_string() };
    map.shared_lock(ws, &host).map(str::to_string)
}

pub fn exclusive_hosts(ws: &Workspace, conn: &mut Connection, opts: &ExclusiveHostsOptions) -> Result<ExclusiveHostsReport> {
    let rep = resource_status(ws, conn)?;
    Ok(exclusive_hosts_from_status_with_conn(ws, conn, &rep, opts, now_iso()))
}

/// Returns `Ok(true)` ONLY when `host` is a Spark covered by the multi-host `"sparks"` lock,
/// the live lease state currently marks `host` as NOT in use (no `unmapped_exclusive`, no
/// exclusive lock, no host-specific serving lock, and no `sparks` ticket covering `host`), AND
/// at least one active (held or queued) ticket touches `"sparks"` — with EVERY such `"sparks"`
/// ticket being non-exclusive and narrowed by verified launcher target parsing to a strict subset that
/// excludes `host`. Fails closed to `Ok(false)` otherwise.
pub fn sparks_lock_narrowed_away_from_host(
    ws: &Workspace,
    conn: &mut Connection,
    host: &str,
    ignore_tickets: &[i64],
) -> Result<bool> {
    let canon_host = ws.canonicalize_host_name(host.trim());
    let rep = resource_status(ws, conn)?;
    let opts = ExclusiveHostsOptions {
        ignore_tickets: ignore_tickets.to_vec(),
        ignore_jobs: Vec::new(),
    };
    let all_tickets = collect_tickets(&rep);
    let roots = TrustedRepoRoots::from_workspace(ws);
    let db_cmds = load_ticket_commands(conn, &all_tickets, &roots);
    let eval = evaluate_exclusive_hosts(ws, &rep, &opts, now_iso(), Some(&db_cmds));

    if eval.report.unmapped_exclusive {
        return Ok(false);
    }
    let Some(entry) = eval.report.hosts.get(&canon_host) else {
        return Ok(false);
    };
    if entry.in_use {
        return Ok(false);
    }
    if eval.sparks_covered.len() < 2 || !eval.sparks_covered.iter().any(|h| h == &canon_host) {
        return Ok(false);
    }

    let mut saw_sparks_ticket = false;
    for t in &eval.tickets {
        if !t.resources.iter().any(|r| r == "sparks") {
            continue;
        }
        saw_sparks_ticket = true;
        if t.exclusive {
            return Ok(false);
        }
        let Some(subset) = eval.narrowed_sparks_by_seq.get(&t.seq) else {
            return Ok(false);
        };
        if subset.iter().any(|h| h == &canon_host) {
            return Ok(false);
        }
    }
    Ok(saw_sparks_ticket)
}

#[cfg(test)]
#[path = "exclusive_hosts_tests.rs"]
mod tests;
