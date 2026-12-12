use crate::config::{local_hostname_short, Workspace};
use crate::db::log_event;
use crate::models::now_iso;
use crate::proc_util::{mounts_overlapping_path, pids_using_paths_strict};
use crate::state::{list_worktrees, WorktreeStatus};
use anyhow::{bail, Result};
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, SystemTime};

#[derive(Debug, Clone, Serialize)]
pub struct DiskEntry {
    pub path: String,
    pub bytes: u64,
    pub human: String,
    pub kind: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct RemoteDiskEntry {
    pub host: String,
    pub role: String,
    pub reachable: bool,
    pub summary: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct DiskReport {
    pub repo_root: String,
    pub state_entries: Vec<DiskEntry>,
    pub rust_targets: Vec<DiskEntry>,
    pub worktrees: Vec<WorktreeStatus>,
    pub extra_caches: Vec<DiskEntry>,
    pub remotes: Vec<RemoteDiskEntry>,
}

pub fn disk_report(
    ws: &Workspace,
    conn: &Connection,
    include_remotes: bool,
) -> Result<DiskReport> {
    let mut state_entries = Vec::new();
    for (label, path) in [
        ("peers", ws.peers_dir.clone()),
        ("caches", ws.caches_dir.clone()),
        ("work", ws.work_dir.clone()),
    ] {
        let bytes = dir_size_bytes(&path);
        state_entries.push(DiskEntry {
            path: path.display().to_string(),
            bytes,
            human: human_bytes(bytes),
            kind: label.to_string(),
        });
    }

    let mut target_roots = vec![ws.state_dir.clone()];
    for extra in &ws.config.worktrees.extra_roots {
        target_roots.push(expand_path(&ws.repo_root, extra));
    }
    let rust_targets = find_rust_target_dirs(&target_roots);

    let mut extra_caches = Vec::new();
    for extra in &ws.config.caches.extra_paths {
        let p = expand_path(&ws.repo_root, extra);
        if p.exists() {
            let bytes = dir_size_bytes(&p);
            extra_caches.push(DiskEntry {
                path: p.display().to_string(),
                bytes,
                human: human_bytes(bytes),
                kind: "extra_cache".to_string(),
            });
        }
    }

    let worktrees = list_worktrees(ws, conn, None)?;
    let remotes = if include_remotes {
        probe_remote_disks(ws)
    } else {
        Vec::new()
    };

    Ok(DiskReport {
        repo_root: ws.repo_root.display().to_string(),
        state_entries,
        rust_targets,
        worktrees,
        extra_caches,
        remotes,
    })
}

/// One mount of one container, as `docker inspect` reports it.
struct DockerMount {
    source: PathBuf,
    running: bool,
    name: String,
    short_id: String,
}

enum DockerMountState {
    Mounts(Vec<DockerMount>),
    Unavailable(String),
}

/// Every mount of every container (`docker ps -a`), with whether that container is running.
fn live_docker_bind_sources(docker: &str) -> DockerMountState {
    let ids = match run_probe(docker, &["ps", "-aq"]) {
        Ok(Some(out)) => out,
        Ok(None) => return DockerMountState::Mounts(Vec::new()),
        Err(e) => return DockerMountState::Unavailable(e),
    };
    let ids: Vec<&str> = ids.split_whitespace().collect();
    if ids.is_empty() {
        return DockerMountState::Mounts(Vec::new());
    }
    let mut args = vec!["inspect"];
    args.extend(ids);
    match run_probe(docker, &args) {
        Ok(out) => match parse_docker_inspect(&out.unwrap_or_default()) {
            Ok(v) => DockerMountState::Mounts(v),
            Err(e) => DockerMountState::Unavailable(format!("docker inspect output unreadable: {e}")),
        },
        Err(e) => DockerMountState::Unavailable(e),
    }
}

fn parse_docker_inspect(out: &str) -> Result<Vec<DockerMount>, String> {
    #[derive(Deserialize)]
    struct Container {
        #[serde(rename = "Id", default)]
        id: String,
        #[serde(rename = "Name", default)]
        name: String,
        #[serde(rename = "State", default)]
        state: Option<State>,
        #[serde(rename = "Mounts", default)]
        mounts: Option<Vec<Mount>>,
    }
    #[derive(Deserialize)]
    struct State {
        #[serde(rename = "Running", default)]
        running: bool,
        #[serde(rename = "Paused", default)]
        paused: bool,
        #[serde(rename = "Restarting", default)]
        restarting: bool,
    }
    #[derive(Deserialize)]
    struct Mount {
        #[serde(rename = "Source", default)]
        source: String,
    }
    let all: Vec<Container> = serde_json::from_str(out).map_err(|e| e.to_string())?;
    let mut v = Vec::new();
    for c in all {
        let running = c.state.as_ref().is_some_and(|s| s.running || s.paused || s.restarting);
        let name = c.name.trim_start_matches('/').to_string();
        let short_id: String = c.id.chars().take(12).collect();
        for m in c.mounts.unwrap_or_default().into_iter().filter(|m| !m.source.is_empty()) {
            let p = PathBuf::from(&m.source);
            v.push(DockerMount { source: p.canonicalize().unwrap_or(p), running, name: name.clone(), short_id: short_id.clone() });
        }
    }
    Ok(v)
}

/// Why container mount `m` keeps `canon`, if it does. A mount of the repo root, the state root, the
/// cache root or any folder above them is a broad context mount (a duel container mounts the repo
/// read-only, say) and keeps nothing under it. Any other mount keeps its source and everything
/// under it; a running container's mount also keeps every folder above it, since removing one of
/// them would remove what the container uses. A stopped container's mount keeps nothing above it.
fn container_mount_reason(m: &DockerMount, canon: &Path, broad: &[PathBuf]) -> Option<String> {
    if broad.iter().any(|b| b.starts_with(&m.source)) {
        return None;
    }
    let hit = canon.starts_with(&m.source) || (m.running && m.source.starts_with(canon));
    hit.then(|| format!("container mount {} ({} {}, {})", m.source.display(), if m.name.is_empty() { "unnamed" } else { &m.name },
        m.short_id, if m.running { "running" } else { "stopped" }))
}

fn find_rust_target_dirs(roots: &[PathBuf]) -> Vec<DiskEntry> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for root in roots {
        if !root.exists() {
            continue;
        }
        walk_for_targets(root, 0, 5, &mut seen, &mut out);
    }
    out.sort_by(|a, b| b.bytes.cmp(&a.bytes));
    out
}

fn walk_for_targets(
    dir: &Path,
    depth: usize,
    max_depth: usize,
    seen: &mut HashSet<PathBuf>,
    out: &mut Vec<DiskEntry>,
) {
    if depth > max_depth {
        return;
    }
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(ft) = entry.file_type() else { continue };
        if !ft.is_dir() || ft.is_symlink() {
            continue;
        }
        let name = entry.file_name();
        let name_str = name.to_string_lossy();
        if name_str == ".git" || name_str == "node_modules" {
            continue;
        }
        if (name_str == "target" || name_str.starts_with("target-"))
            && (path.join("CACHEDIR.TAG").exists()
                || path.join("debug").is_dir()
                || path.join("release").is_dir())
        {
            if seen.insert(path.clone()) {
                let bytes = dir_size_bytes(&path);
                out.push(DiskEntry {
                    path: path.display().to_string(),
                    bytes,
                    human: human_bytes(bytes),
                    kind: "rust_target".to_string(),
                });
            }
            continue;
        }
        walk_for_targets(&path, depth + 1, max_depth, seen, out);
    }
}

pub(crate) fn shell_quote_remote_path(raw: &str) -> String {
    let quote_lit = |s: &str| -> String { format!("'{}'", s.replace('\'', "'\"'\"'")) };
    if raw == "~" {
        "\"$HOME\"".to_string()
    } else if let Some(rest) = raw.strip_prefix("~/") {
        format!("\"$HOME\"/{}", quote_lit(rest))
    } else {
        quote_lit(raw)
    }
}

fn build_remote_disk_cmd(watch_paths: &[String]) -> String {
    if watch_paths.is_empty() {
        "df -h /".to_string()
    } else {
        let quoted: Vec<String> = watch_paths
            .iter()
            .map(|p| shell_quote_remote_path(p))
            .collect();
        format!("df -h /; du -sh -- {} 2>/dev/null || true", quoted.join(" "))
    }
}

fn probe_remote_disks(ws: &Workspace) -> Vec<RemoteDiskEntry> {
    let mut out = Vec::new();
    for r in &ws.config.remote_hosts {
        if r.host.starts_with('-') || r.host.trim().is_empty() {
            out.push(RemoteDiskEntry {
                host: r.host.clone(),
                role: r.role.clone(),
                reachable: false,
                summary: "refused invalid remote host name".to_string(),
            });
            continue;
        }
        let paths_expr = build_remote_disk_cmd(&r.watch_paths);
        let res = Command::new("ssh")
            .args([
                "-o",
                "BatchMode=yes",
                "-o",
                "ConnectTimeout=5",
                "--",
                &r.host,
                &paths_expr,
            ])
            .output();
        match res {
            Ok(o) if o.status.success() => out.push(RemoteDiskEntry {
                host: r.host.clone(),
                role: r.role.clone(),
                reachable: true,
                summary: String::from_utf8_lossy(&o.stdout).trim().to_string(),
            }),
            Ok(o) => out.push(RemoteDiskEntry {
                host: r.host.clone(),
                role: r.role.clone(),
                reachable: false,
                summary: String::from_utf8_lossy(&o.stderr).trim().to_string(),
            }),
            Err(e) => out.push(RemoteDiskEntry {
                host: r.host.clone(),
                role: r.role.clone(),
                reachable: false,
                summary: e.to_string(),
            }),
        }
    }
    out
}

pub fn dir_size_bytes(path: &Path) -> u64 {
    if !path.exists() {
        return 0;
    }
    // Use `du -s -B1` for true allocated bytes (avoids apparent-size inflation on Btrfs reflinks/hardlinks)
    if let Ok(out) = Command::new("du").args(["-s", "-B1", "--"]).arg(path).output() {
        if out.status.success() {
            if let Some(first) = String::from_utf8_lossy(&out.stdout).split_whitespace().next() {
                if let Ok(v) = first.parse::<u64>() {
                    return v;
                }
            }
        }
    }
    0
}

pub fn human_bytes(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut val = bytes as f64;
    let mut idx = 0;
    while val >= 1024.0 && idx < UNITS.len() - 1 {
        val /= 1024.0;
        idx += 1;
    }
    if idx == 0 {
        format!("{bytes} B")
    } else {
        format!("{val:.1} {}", UNITS[idx])
    }
}

fn expand_path(repo_root: &Path, raw: &str) -> PathBuf {
    if let Some(rest) = raw.strip_prefix("~/") {
        let home = std::env::var("HOME").unwrap_or_else(|_| "/root".to_string());
        PathBuf::from(home).join(rest)
    } else if raw.starts_with('/') {
        PathBuf::from(raw)
    } else {
        repo_root.join(raw)
    }
}

// ===================== #73: working-set checker, audited removal, GC =====================
//
// One checker decides whether a path is live, for both `worktree remove` and `gc`. A path is
// live if any rule below holds; we never judge liveness by name. Hard-protected paths are never
// removed, even with `--force`. Unpushed worktree work is archived (bundle + patch) first, and
// every removal writes an audit row (`events` kind `gc.remove`) before it deletes anything.
// First release is local-only; `--host` refuses other hosts.

/// Cleanup kinds, in plan order.
pub const KINDS: [&str; 5] = ["worktrees", "task-caches", "builds", "tmp", "kache"];
/// The recent-change rule (#466): a path changed within the chosen age (`--older-than-hours`, at
/// most 24 h) is in use, so it is never removed. The age can never be below `MIN_AGE_HOURS`, so a
/// path changed in the last 3 hours is always kept; 1 day (or more) keeps the old 24 h rule exactly.
/// Every other in-use rule (references, units, processes, containers, mounts, PRs, pins) is
/// unchanged and independent of the age.
pub const MIN_AGE_HOURS: u64 = 3;
/// The oldest age accepted: 10 years. `check_age` refuses anything outside `MIN_AGE_HOURS..=MAX_AGE_HOURS`
/// before any arithmetic, so an age can never wrap into a smaller cutoff.
pub const MAX_AGE_HOURS: u64 = 10 * 365 * 24;
const RECENT_MAX: Duration = Duration::from_secs(24 * 3600);

/// An age in seconds; saturates rather than wraps (ages are checked by `check_age` first).
fn age_secs(older_hours: u64) -> u64 {
    older_hours.saturating_mul(3600)
}

/// The recent-change window for a cleanup of paths untouched for `older_hours`.
fn recent_window(older_hours: u64) -> Duration {
    Duration::from_secs(age_secs(older_hours.max(MIN_AGE_HOURS))).min(RECENT_MAX)
}
/// Shared stores directly under the cache root: hard-protected, never a `task-caches` candidate.
/// (`builds` and `wip-run` hold the `builds` kind's candidates; the `kache` kind evicts through kache.)
pub(crate) const SHARED_CACHE_STORES: &[&str] = &[
    "kache", "sccache", "jit", "cargo-home", "cargo-home-x86_64", "builds", "worktrees", "tools",
    "wip-run", "wip-slots", "git-mirrors", "gate-venv", "export-cache", "export-workers",
    "native-store", "ocr-runs", "run-config", "targets", "tests", "tmp", "hwq", "bench",
    "fidelity", "fidelity-publications", "console", "instances", "placement-inputs", "v4-placement-inputs",
    "placement-groups", "placement-sets",
];
/// Shared stores under `caches/builds/` (from cache-gc, prune-placement-inputs, wip.sh, cuteafd-dev.sh
/// and the corpus/release scripts): hard-protected, never a `builds` candidate. `wip-<instance>`
/// (wip.sh `WIP_INSTANCE`) is protected too.
const PROTECTED_BUILD_STORES: &[&str] = &[
    "compiler-cache", "codex-runs", "placement-inputs", "v4-placement-inputs",
    "placement-groups", "placement-sets", "wip", "wip-dev-image",
    "dev-cache-fallback", "long-context-bank", "release-inventory",
];
/// A recent-change reason, which naming a worktree to remove waives (and only that reason).
fn is_recent_reason(r: &str) -> bool {
    r.starts_with("modified ") && r.contains(" min ago (within ") && r.ends_with(" h)")
}

/// External probe programs (tests substitute fakes).
#[derive(Debug, Clone)]
pub struct Probes {
    pub systemctl: String,
    pub docker: String,
    pub gh: String,
}

impl Default for Probes {
    fn default() -> Self {
        Self { systemctl: "systemctl".into(), docker: "docker".into(), gh: "gh".into() }
    }
}

/// Who asked for a removal (recorded in every audit row).
#[derive(Debug, Clone)]
pub struct Actor {
    pub name: String,
    pub session: Option<String>,
}

impl Actor {
    /// A configured peer, `operator` or `operator-ui`, plus an optional opaque session id.
    pub fn new(ws: &Workspace, name: &str, session: Option<String>) -> Result<Self> {
        let name = name.trim();
        if !(ws.config.peers.contains_key(name) || name == "operator" || name == "operator-ui") {
            bail!("unknown --actor '{name}': use a configured peer, operator or operator-ui");
        }
        if let Some(s) = &session {
            if s.is_empty() || s.len() > 128 || !s.chars().all(|c| c.is_ascii_alphanumeric() || "._:-".contains(c)) {
                bail!("invalid --session: use an opaque id of up to 128 [A-Za-z0-9._:-] characters");
            }
        }
        Ok(Self { name: name.to_string(), session })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Candidate {
    pub kind: String,
    pub path: String,
    pub bytes: u64,
    /// Seconds since the newest modification anywhere inside the path.
    pub age: u64,
    pub owner: Option<String>,
    pub branch: Option<String>,
    pub live: bool,
    pub live_reasons: Vec<String>,
    /// What else to know about this path that does not keep it: for `kache`, how its size was
    /// found and what kache suggests running next.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Plan {
    pub host: String,
    pub generated_at: String,
    pub older_than_hours: u64,
    pub duration_ms: u64,
    pub categories: std::collections::BTreeMap<String, Vec<Candidate>>,
}

#[derive(Debug, Serialize)]
pub struct Removal {
    pub kind: String,
    pub path: String,
    /// Bytes freed: the folder's size, or for `kache` the disk bytes kache says it reclaimed.
    pub bytes: u64,
    pub archive: Vec<String>,
    pub audit_event_id: i64,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<String>,
}

#[derive(Debug, Default, Serialize)]
pub struct ApplyReport {
    pub removed: Vec<Removal>,
    pub skipped: Vec<Candidate>,
    /// `{kind, path, status, error}`; `status` is `unknown` when a subprocess timed out (what it
    /// removed is not known), else `error`.
    pub failed: Vec<serde_json::Value>,
    /// The step's deadline (#585: 1,500 s) came between two removals, so the rest was left for the
    /// next cleanup. Everything removed before it has its audit row.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub deadline_reached: bool,
}

/// The host name GC acts on; any other `--host` is refused (local-only first release).
pub fn check_host(ws: &Workspace, host: Option<&str>) -> Result<String> {
    let local = ws.canonical_host_name.clone().or_else(local_hostname_short).unwrap_or_else(|| "local".into());
    match host {
        None | Some("local") => Ok(local),
        Some(h) if h == local || Some(h.to_string()) == local_hostname_short() => Ok(local),
        Some(h) => bail!("gc --host {h}: only this host ({local}) is supported in this release (#73 is local-only)"),
    }
}

pub fn parse_kinds(raw: &[String]) -> Result<Vec<&'static str>> {
    let mut out = Vec::new();
    for k in raw.iter().flat_map(|r| r.split(',')).map(str::trim).filter(|k| !k.is_empty()) {
        let Some(kind) = KINDS.iter().find(|x| **x == k) else {
            bail!("unknown gc kind '{k}' (kinds: {})", KINDS.join(", "));
        };
        if !out.contains(kind) {
            out.push(*kind);
        }
    }
    Ok(out)
}

struct DbRef {
    label: String,
    paths: Vec<PathBuf>,
    branch: Option<String>,
    task: Option<String>,
    text: String,
}

struct LiveContext {
    db_refs: Vec<DbRef>,
    units: Result<Vec<String>, String>,
    docker: DockerMountState,
    /// Repo, state and cache roots (canonical): a mount at or above one of them keeps nothing.
    broad_roots: Vec<PathBuf>,
    pr_heads: Option<Result<HashSet<String>, String>>,
    pins: Result<Vec<PathBuf>, String>,
    /// Changed within this long: in use (see `recent_window`).
    recent: Duration,
    /// What the placement-inputs publications use (#471), or why they could not be read.
    publications: Result<PublicationRefs, String>,
}

impl LiveContext {
    fn load(ws: &Workspace, conn: &Connection, probes: &Probes, want_prs: bool) -> Result<Self> {
        Ok(Self {
            db_refs: load_db_refs(ws, conn)?,
            units: active_user_units(&probes.systemctl),
            docker: live_docker_bind_sources(&probes.docker),
            broad_roots: [&ws.repo_root, &ws.state_dir, &ws.caches_dir].iter().map(|p| p.canonicalize().unwrap_or_else(|_| p.to_path_buf())).collect(),
            pr_heads: (want_prs && ws.config.github.enabled).then(|| open_pr_heads(ws, &probes.gh)),
            pins: load_pins(&ws.caches_dir),
            recent: RECENT_MAX,
            publications: load_publication_refs(&ws.caches_dir),
        })
    }

    /// The same checks, with the recent-change window of a cleanup of paths untouched for `older_hours`.
    fn for_age(self, older_hours: u64) -> Self {
        Self { recent: recent_window(older_hours), ..self }
    }

    /// Every rule except the `/proc` scan, which `add_pid_reasons` runs once for many paths.
    fn candidate(&self, ws: &Workspace, conn: &Connection, kind: &str, path: &Path, owner: Option<String>) -> Candidate {
        let canon = path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
        let ps = canon.display().to_string();
        let mut reasons = Vec::new();
        if let Some(r) = hard_protected(ws, &self.pins, &canon) {
            reasons.push(format!("hard-protected: {r}"));
        }
        let (bytes, age) = match scan_tree(&canon) {
            Ok((bytes, newest)) => {
                let age = SystemTime::now().duration_since(newest).unwrap_or_default();
                if age < self.recent {
                    reasons.push(format!("modified {} min ago (within {} h)", age.as_secs() / 60, self.recent.as_secs() / 3600));
                }
                (bytes, age.as_secs())
            }
            Err(e) => {
                reasons.push(format!("cannot scan tree (fail closed): {e}"));
                (0, 0)
            }
        };
        if canon.starts_with(&self.broad_roots[2]) {
            match &self.publications {
                Ok(refs) => reasons.extend(refs.reasons(&canon)),
                Err(e) => reasons.push(format!("placement-inputs publications could not be read (fail closed): {e}")),
            }
        }
        let (mut branch, mut task, mut notes) = (None, None, Vec::new());
        if kind == "worktrees" {
            if let Some(gitdir) = orphan_worktree_gitdir(&canon) {
                // Its git metadata is gone, so git can neither archive nor remove it; the other checks still apply.
                notes.push(format!("orphan worktree: its git metadata {} is gone, so it is removed as a plain folder (nothing to archive through git)", gitdir.display()));
            } else {
                match crate::state::owning_repo_for_worktree(&canon) {
                    None => reasons.push("not a git worktree (no owning repository)".into()),
                    Some(owner_repo) => {
                        branch = git_out(&canon, &["symbolic-ref", "--quiet", "--short", "HEAD"]);
                        if let Err(e) = crate::state::verify_submodules(&canon, &owner_repo) {
                            reasons.push(format!("{e:#}"));
                        }
                    }
                }
            }
            task = conn
                .query_row("SELECT task_slug FROM worktrees WHERE path = ?1", params![ps], |r| r.get::<_, String>(0))
                .ok()
                .or_else(|| canon.file_name().map(|n| n.to_string_lossy().into_owned()));
        }
        for r in &self.db_refs {
            let hit = r.paths.iter().any(|p| p.starts_with(&canon))
                || mentions(&r.text, &ps)
                || (branch.is_some() && r.branch == branch)
                || (task.is_some() && r.task == task);
            if hit {
                reasons.push(format!("referenced by {}", r.label));
            }
        }
        match &self.units {
            Ok(blocks) => {
                for b in blocks.iter().filter(|b| mentions(b, &ps)) {
                    let id = b.lines().find_map(|l| l.strip_prefix("Id=")).unwrap_or("?");
                    reasons.push(format!("active user unit {id}"));
                }
            }
            Err(e) => reasons.push(format!("systemd user-unit check failed (fail closed): {e}")),
        }
        match &self.docker {
            DockerMountState::Mounts(ms) => {
                reasons.extend(ms.iter().filter_map(|m| container_mount_reason(m, &canon, &self.broad_roots)));
            }
            DockerMountState::Unavailable(e) => reasons.push(format!("container check failed (fail closed): {e}")),
        }
        match mounts_overlapping_path(&canon) {
            Ok(v) if !v.is_empty() => reasons.push(format!("overlapping mount(s): {}", v.join(", "))),
            Ok(_) => {}
            Err(e) => reasons.push(format!("mount check failed (fail closed): {e:#}")),
        }
        match (&branch, &self.pr_heads) {
            (Some(b), Some(Ok(heads))) if heads.contains(b) => reasons.push(format!("head of an open PR ({b})")),
            (Some(_), Some(Err(e))) => reasons.push(format!("open-PR check failed (fail closed): {e}")),
            _ => {}
        }
        Candidate { kind: kind.into(), path: ps, bytes, age, owner, branch, live: !reasons.is_empty(), live_reasons: reasons, notes }
    }
}

/// The placement-input stores under `caches/builds` (cuteafd's `scripts/dev/prune-placement-inputs`).
const PUBLICATION_STORES: [&str; 2] = ["placement-inputs", "v4-placement-inputs"];
/// A JSON file in a cache folder is hashed against the publications' records only this deep and this small.
const RECORDED_FILE_DEPTH: usize = 4;
const RECORDED_FILE_MAX_BYTES: u64 = 64 << 20;

/// What the placement-inputs publications depend on (#471). A publication is a directory in a store
/// holding `INPUTS.json`. It names files by absolute path (export homes and other folders under the
/// cache root) and the PMUL packet by content: `pmul_aot_inputs` holds the sha256 of
/// `<packet>/roles/sm120/manifest.json`, `.../sm121/manifest.json` and the worker's `PROGRAMS.json`.
/// A cache folder that holds such a path or such a file is in use.
#[derive(Debug, Default)]
struct PublicationRefs {
    /// Absolute path under the cache root -> the publication naming it.
    paths: Vec<(PathBuf, String)>,
    /// Full SparkInfer revisions recorded by frozen sets (#670).
    revisions: HashSet<String>,
    /// sha256 -> what records it.
    shas: std::collections::HashMap<String, String>,
}

impl PublicationRefs {
    fn reasons(&self, canon: &Path) -> Vec<String> {
        let mut out: Vec<String> = Vec::new();
        let mut add = |r: String| if !out.contains(&r) { out.push(r) };
        for (p, by) in &self.paths {
            if p.starts_with(canon) {
                add(format!("used by placement-inputs publication {by} (it names {})", p.display()));
            }
        }
        if let Some(name) = canon.file_name() {
            for token in name.to_string_lossy().to_ascii_lowercase().split(|c: char| !c.is_ascii_hexdigit()) {
                if (8..=40).contains(&token.len()) && self.revisions.iter().any(|rev| rev.starts_with(token)) {
                    add(format!("placement-sets references SparkInfer revision {token}"));
                }
            }
        }
        if !self.shas.is_empty() {
            match recorded_files(canon, &self.shas) {
                Ok(hits) => hits.into_iter().for_each(|(file, by)| add(format!("holds {}, which placement publication or set {by} records by sha256", file.display()))),
                Err(e) => add(format!("could not check it against the placement-inputs publications (fail closed): {e}")),
            }
        }
        out
    }
}

/// Reads every publication in the stores under `caches/builds`. A store that is missing has none; a
/// store, publication or `INPUTS.json` that cannot be read is an error, so cleanup keeps cache folders.
fn load_publication_refs(caches: &Path) -> Result<PublicationRefs, String> {
    let caches = caches.canonicalize().unwrap_or_else(|_| caches.to_path_buf());
    let mut refs = PublicationRefs::default();
    for store in PUBLICATION_STORES {
        let dir = caches.join("builds").join(store);
        let current = std::fs::read_link(dir.join("current")).ok().and_then(|t| t.file_name().map(|n| n.to_string_lossy().into_owned()));
        let entries = match std::fs::read_dir(&dir) {
            Ok(e) => e,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(format!("{}: {e}", dir.display())),
        };
        for entry in entries {
            let entry = entry.map_err(|e| format!("{}: {e}", dir.display()))?;
            if !entry.file_type().map_err(|e| format!("{}: {e}", entry.path().display()))?.is_dir() {
                continue;
            }
            let inputs = entry.path().join("INPUTS.json");
            let raw = match std::fs::read(&inputs) {
                Ok(raw) => raw,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(format!("{}: {e}", inputs.display())),
            };
            let v: serde_json::Value = serde_json::from_slice(&raw).map_err(|e| format!("{}: {e}", inputs.display()))?;
            let name = entry.file_name().to_string_lossy().into_owned();
            let by = format!("{store}/{name}{}", if current.as_deref() == Some(name.as_str()) { " (current)" } else { "" });
            // Omitted: nothing recorded. Present, it must be an object of sha256 strings.
            if let Some(recorded) = v.get("pmul_aot_inputs") {
                let Some(m) = recorded.as_object() else {
                    return Err(format!("{}: pmul_aot_inputs is not an object", inputs.display()));
                };
                for (key, sha) in m {
                    let Some(sha) = sha.as_str().filter(|h| h.len() == 64 && h.chars().all(|c| c.is_ascii_hexdigit())) else {
                        return Err(format!("{}: pmul_aot_inputs.{key} is not a sha256", inputs.display()));
                    };
                    refs.shas.entry(sha.to_ascii_lowercase()).or_insert_with(|| format!("{by} (pmul_aot_inputs.{key})"));
                }
            }
            let mut stack = vec![&v];
            while let Some(x) = stack.pop() {
                match x {
                    serde_json::Value::String(t) if Path::new(t).is_absolute() => {
                        // As written (it may no longer exist) and resolved (through any symlink, such as
                        // caches/builds/<alias> -> <packet>): either one inside the cache root counts.
                        let p = Path::new(t);
                        for q in [Some(p.to_path_buf()), resolve_existing_prefix(p)].into_iter().flatten() {
                            if q.starts_with(&caches) && !refs.paths.iter().any(|(r, _)| *r == q) {
                                refs.paths.push((q, by.clone()));
                            }
                        }
                    }
                    serde_json::Value::Array(a) => stack.extend(a),
                    serde_json::Value::Object(o) => stack.extend(o.values()),
                    _ => {}
                }
            }
        }
    }
    frozen_sets::collect(&caches.join("builds"), &mut refs)
        .map_err(|e| format!("cannot establish frozen placement references: {e:#}"))?;
    Ok(refs)
}

mod frozen_sets;

/// `p` with its longest existing prefix resolved through symlinks and the rest appended unchanged, so
/// `<alias>/missing-file` (alias a symlink to a packet) still points into the packet. `None` when no
/// prefix resolves.
fn resolve_existing_prefix(p: &Path) -> Option<PathBuf> {
    let mut base = p;
    let mut rest = Vec::new();
    loop {
        if let Ok(real) = base.canonicalize() {
            return Some(rest.iter().rev().fold(real, |acc: PathBuf, part| acc.join(part)));
        }
        rest.push(base.file_name()?.to_os_string());
        base = base.parent()?;
    }
}

/// The JSON files under `root` (at most `RECORDED_FILE_DEPTH` deep, symlinks not followed) whose
/// sha256 is one the publications record, with the record.
fn recorded_files(root: &Path, shas: &std::collections::HashMap<String, String>) -> std::io::Result<Vec<(PathBuf, String)>> {
    use sha2::{Digest, Sha256};
    let mut hits = Vec::new();
    let mut stack = vec![(root.to_path_buf(), 0usize)];
    while let Some((dir, depth)) = stack.pop() {
        for entry in std::fs::read_dir(&dir)? {
            let entry = entry?;
            let kind = entry.file_type()?;
            let path = entry.path();
            if kind.is_dir() && depth + 1 < RECORDED_FILE_DEPTH {
                stack.push((path, depth + 1));
            } else if kind.is_file() && path.extension().is_some_and(|e| e == "json") && entry.metadata()?.len() <= RECORDED_FILE_MAX_BYTES {
                let sha = format!("{:x}", Sha256::digest(std::fs::read(&path)?));
                if let Some(by) = shas.get(&sha) {
                    hits.push((path, by.clone()));
                }
            }
        }
    }
    hits.sort();
    Ok(hits)
}

/// Live processes with their cwd, root, exe or an open file under each candidate (one `/proc` pass).
fn add_pid_reasons(cands: &mut [Candidate]) {
    let paths: Vec<PathBuf> = cands.iter().filter(|c| c.kind != "kache").map(|c| PathBuf::from(&c.path)).collect();
    let scan = pids_using_paths_strict(&paths);
    for c in cands.iter_mut().filter(|c| c.kind != "kache") {
        match &scan {
            Ok(map) => {
                if let Some(v) = map.get(Path::new(&c.path)).filter(|v| !v.is_empty()) {
                    let list: Vec<String> = v.iter().take(5).map(|(pid, comm)| format!("{pid} {comm}")).collect();
                    c.live_reasons.push(format!("in use by process(es): {}", list.join(", ")));
                }
            }
            Err(e) => c.live_reasons.push(format!("process scan failed (fail closed): {e:#}")),
        }
        c.live = !c.live_reasons.is_empty();
    }
}

fn load_db_refs(ws: &Workspace, conn: &Connection) -> Result<Vec<DbRef>> {
    let abs = |raw: String| {
        let p = PathBuf::from(raw);
        let p = if p.is_absolute() { p } else { ws.repo_root.join(p) };
        p.canonicalize().unwrap_or(p)
    };
    let queries = [
        ("item", "SELECT CAST(id AS TEXT), worktree_path, NULL, branch, NULL, NULL FROM items WHERE status NOT IN ('done', 'cancelled')"),
        ("merge", "SELECT CAST(id AS TEXT), NULL, NULL, branch, NULL, NULL FROM merges WHERE status IN ('pending', 'testing', 'approved')"),
        ("review", "SELECT CAST(id AS TEXT), artifact_path, NULL, branch, NULL, NULL FROM reviews WHERE status IN ('pending', 'in_progress', 'changes_requested')"),
        ("job", "SELECT CAST(id AS TEXT), workdir, NULL, NULL, NULL, command FROM jobs WHERE status IN ('running', 'staging', 'dispatching')"),
        ("lease", "SELECT CAST(t.seq AS TEXT), j1.workdir, j2.workdir, t.branch, t.task, t.command FROM resource_tickets t
                   LEFT JOIN jobs j1 ON j1.id = t.job_id LEFT JOIN jobs j2 ON j2.id = t.fenced_job_id WHERE t.state IN ('queued', 'held')"),
        ("subagent", "SELECT id, worktree_path, NULL, NULL, NULL, NULL FROM subagents WHERE status = 'running'"),
    ];
    let mut out = Vec::new();
    for (label, sql) in queries {
        let mut stmt = conn.prepare(sql)?;
        let rows = stmt.query_map([], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?, r.get::<_, Option<String>>(2)?,
                r.get::<_, Option<String>>(3)?, r.get::<_, Option<String>>(4)?, r.get::<_, Option<String>>(5)?))
        })?;
        for row in rows {
            let (id, p1, p2, branch, task, text) = row?;
            out.push(DbRef {
                label: format!("active {label} #{id}"),
                paths: [p1, p2].into_iter().flatten().filter(|p| !p.is_empty()).map(abs).collect(),
                branch: branch.filter(|b| !b.is_empty()),
                task: task.filter(|t| !t.is_empty()),
                text: text.unwrap_or_default(),
            });
        }
    }
    Ok(out)
}

/// True if `text` names `path` itself or something inside it (not a sibling sharing a prefix).
fn mentions(text: &str, path: &str) -> bool {
    text.match_indices(path).any(|(i, _)| {
        !matches!(text[i + path.len()..].chars().next(), Some(c) if c.is_alphanumeric() || "-_.".contains(c))
    })
}

fn run_probe(prog: &str, args: &[&str]) -> Result<Option<String>, String> {
    match Command::new(prog).args(args).output() {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(format!("{prog}: {e}")),
        Ok(o) if o.status.success() => Ok(Some(String::from_utf8_lossy(&o.stdout).into_owned())),
        Ok(o) => Err(format!("{prog} exited {:?}: {}", o.status.code(), String::from_utf8_lossy(&o.stderr).trim())),
    }
}

/// `systemctl --user show` blocks (Id, ExecStart, WorkingDirectory) of running or changing services.
fn active_user_units(systemctl: &str) -> Result<Vec<String>, String> {
    let Some(list) = run_probe(systemctl, &["--user", "list-units", "--type=service", "--state=active,activating,reloading,deactivating", "--no-legend", "--plain"])? else {
        return Ok(Vec::new());
    };
    let ids: Vec<&str> = list.lines().filter_map(|l| l.split_whitespace().next()).collect();
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let mut args = vec!["--user", "show", "-p", "Id", "-p", "ExecStart", "-p", "WorkingDirectory", "--"];
    args.extend(ids);
    let shown = run_probe(systemctl, &args)?.unwrap_or_default();
    Ok(shown.split("\n\n").filter(|b| !b.trim().is_empty()).map(str::to_string).collect())
}

fn open_pr_heads(ws: &Workspace, gh: &str) -> Result<HashSet<String>, String> {
    let mut args = vec!["pr", "list", "--state", "open", "--limit", "1000", "--json", "headRefName"];
    if let Some(repo) = &ws.config.github.repo {
        args.extend(["-R", repo.as_str()]);
    }
    let out = Command::new(gh).args(&args).current_dir(&ws.repo_root).output().map_err(|e| format!("{gh}: {e}"))?;
    if !out.status.success() {
        return Err(format!("{gh} exited {:?}: {}", out.status.code(), String::from_utf8_lossy(&out.stderr).trim()));
    }
    let text = String::from_utf8_lossy(&out.stdout);
    if text.trim().is_empty() {
        return Ok(HashSet::new());
    }
    let v: Vec<serde_json::Value> = serde_json::from_str(&text).map_err(|e| format!("gh output: {e}"))?;
    Ok(v.iter().filter_map(|x| x["headRefName"].as_str().map(str::to_string)).collect())
}

/// Paths pinned in `<caches>/evidence-pins.json` (protected through expiry + 7 days grace).
fn load_pins(caches: &Path) -> Result<Vec<PathBuf>, String> {
    let file = caches.join("evidence-pins.json");
    let raw = match std::fs::read(&file) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(format!("{}: {e}", file.display())),
        Ok(b) => b,
    };
    let bad = |what: &str| format!("{}: {what}", file.display());
    let v: serde_json::Value = serde_json::from_slice(&raw).map_err(|e| bad(&e.to_string()))?;
    if v["schema"] != 1 {
        return Err(bad("schema must be 1"));
    }
    let caches = caches.canonicalize().map_err(|e| bad(&e.to_string()))?;
    let today = chrono::Utc::now().date_naive();
    let mut out = Vec::new();
    for pin in v["pins"].as_array().ok_or_else(|| bad("missing pins array"))? {
        let (Some(rel), Some(exp)) = (pin["path"].as_str(), pin["expires"].as_str()) else {
            return Err(bad("pin without path/expires"));
        };
        if rel.is_empty() || Path::new(rel).components().any(|c| !matches!(c, std::path::Component::Normal(_))) {
            return Err(bad(&format!("pin path {rel:?} must be relative without ..")));
        }
        let exp = chrono::NaiveDate::parse_from_str(exp, "%Y-%m-%d").map_err(|e| bad(&e.to_string()))?;
        if today <= exp + chrono::Duration::days(7) {
            let p = caches.join(rel);
            out.push(p.canonicalize().unwrap_or_else(|_| p.clone()));
            out.push(p);
        }
    }
    Ok(out)
}

/// Why `p` (canonical) may never be removed, even with `--force`.
fn hard_protected(ws: &Workspace, pins: &Result<Vec<PathBuf>, String>, p: &Path) -> Option<String> {
    let canon = |x: &Path| x.canonicalize().unwrap_or_else(|_| x.to_path_buf());
    let (state, peers, caches, data) = (canon(&ws.state_dir), canon(&ws.peers_dir), canon(&ws.caches_dir), canon(&ws.data_dir));
    if !p.starts_with(&state) || p == state {
        return Some(format!("outside {}", state.display()));
    }
    // Anchors: never removed and never contained in a removed path.
    for a in [&ws.repo_root, &ws.peers_dir, &ws.caches_dir, &ws.work_dir, &ws.data_dir, &ws.db_path, &ws.config_path, &ws.sessions_path] {
        if canon(a).starts_with(p) {
            return Some(format!("contains {}", a.display()));
        }
    }
    // Under peers/ only `<peer>/tasks/<task>` subtrees may go; every `<peer>/main` is kept.
    if let Ok(rel) = p.strip_prefix(&peers) {
        let comps: Vec<_> = rel.components().collect();
        if comps.len() < 3 || comps[1].as_os_str() != "tasks" {
            return Some(format!("only {}/<peer>/tasks/<task> may be removed", peers.display()));
        }
    }
    // Whole subtrees: never removed, inside or around.
    let mut whole = vec![state.join("rollout-backups"), state.join("secrets"), data.join("gc-archive")];
    whole.extend(PROTECTED_BUILD_STORES.iter().map(|s| caches.join("builds").join(s)));
    whole.extend(SHARED_CACHE_STORES.iter().filter(|s| !matches!(**s, "builds" | "wip-run" | "kache")).map(|s| caches.join(s)));
    if let Ok(rel) = p.strip_prefix(caches.join("builds")) {
        if rel.components().next().is_some_and(|c| c.as_os_str().to_string_lossy().starts_with("pmul399-")) {
            return Some("protects frozen PMUL packet (#670)".into());
        }
        if rel.components().next().is_some_and(|c| c.as_os_str().to_string_lossy().starts_with("wip-")) {
            return Some("protects a wip.sh instance root (builds/wip-<instance>)".into());
        }
    }
    match pins {
        Ok(v) => whole.extend(v.iter().cloned()),
        Err(e) if p.starts_with(&caches) => return Some(format!("evidence pins unreadable (fail closed): {e}")),
        Err(_) => {}
    }
    whole.into_iter().map(|w| canon(&w)).find(|w| w.starts_with(p) || p.starts_with(w)).map(|w| format!("protects {}", w.display()))
}

/// (allocated bytes with hard links counted once, newest mtime) without following symlinks or
/// crossing into other filesystems (the mount rule reports those).
fn scan_tree(root: &Path) -> std::io::Result<(u64, SystemTime)> {
    use std::os::unix::fs::MetadataExt;
    let root_dev = std::fs::symlink_metadata(root)?.dev();
    let (mut bytes, mut newest, mut seen) = (0u64, SystemTime::UNIX_EPOCH, HashSet::new());
    let mut stack = vec![root.to_path_buf()];
    while let Some(p) = stack.pop() {
        let m = std::fs::symlink_metadata(&p)?;
        newest = newest.max(m.modified()?);
        if m.nlink() <= 1 || seen.insert((m.dev(), m.ino())) {
            bytes += m.blocks() * 512;
        }
        if m.is_dir() && m.dev() == root_dev {
            for e in std::fs::read_dir(&p)? {
                stack.push(e?.path());
            }
        }
    }
    Ok((bytes, newest))
}

fn git_out(dir: &Path, args: &[&str]) -> Option<String> {
    let o = Command::new("git").env("GIT_OPTIONAL_LOCKS", "0").arg("-C").arg(dir).args(args).output().ok()?;
    let s = String::from_utf8_lossy(&o.stdout).trim().to_string();
    (o.status.success() && !s.is_empty()).then_some(s)
}

fn child_dirs(dir: &Path) -> Vec<PathBuf> {
    let mut v: Vec<PathBuf> = std::fs::read_dir(dir)
        .map(|rd| rd.flatten().filter(|e| e.file_type().map(|t| t.is_dir()).unwrap_or(false)).map(|e| e.path()).collect())
        .unwrap_or_default();
    v.sort();
    v
}

/// Candidate paths of one kind, with owner (`peer/task` for worktrees).
fn kind_paths(ws: &Workspace, kind: &str) -> Vec<(PathBuf, Option<String>)> {
    let name = |p: &Path| p.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
    match kind {
        "worktrees" => child_dirs(&ws.peers_dir)
            .into_iter()
            .flat_map(|peer| child_dirs(&peer.join("tasks")).into_iter().map(move |t| (t, peer.clone())))
            .map(|(t, peer)| { let o = format!("{}/{}", name(&peer), name(&t)); (t, Some(o)) })
            .collect(),
        "task-caches" => child_dirs(&ws.caches_dir)
            .into_iter()
            .filter(|p| !SHARED_CACHE_STORES.contains(&name(p).as_str()))
            .map(|p| (p, None))
            .collect(),
        "builds" => [ws.caches_dir.join("builds"), ws.caches_dir.join("wip-run")].iter().flat_map(|d| child_dirs(d)).map(|p| (p, None)).collect(),
        "tmp" => child_dirs(&ws.work_dir.join("scratch")).into_iter().map(|p| (p, None)).collect(),
        _ => Vec::new(),
    }
}

/// kache's `next` suggestions (`{"argv": [...], "why": "..."}`) as one line each.
fn kache_next_hints(v: &serde_json::Value) -> Vec<String> {
    v["next"].as_array().into_iter().flatten().filter_map(|n| {
        let argv: Vec<&str> = n["argv"].as_array()?.iter().filter_map(|a| a.as_str()).collect();
        if argv.is_empty() {
            return None;
        }
        Some(match n["why"].as_str().filter(|w| !w.is_empty()) {
            Some(why) => format!("kache suggests next: {} ({why})", argv.join(" ")),
            None => format!("kache suggests next: {}", argv.join(" ")),
        })
    }).collect()
}

/// `kache` evicts its own entries (lock-aware). The size is what evicting the entries unused for
/// `older_hours` could free on disk: their total size, but never more than kache's private disk
/// bytes (`kache stats --json`), since entries cloned into build targets free nothing until those
/// targets go. kache reports the private bytes for the whole store, not per entry, so this is an
/// upper bound.
fn kache_candidate(ws: &Workspace, older_hours: u64) -> Option<Candidate> {
    let arch = std::env::consts::ARCH;
    let dir = ws.caches_dir.join("kache").join(arch);
    if !dir.is_dir() {
        return None;
    }
    let bin = ws.caches_dir.join("tools").join(arch).join("kache");
    let mut c = Candidate { kind: "kache".into(), path: dir.display().to_string(), bytes: 0, age: age_secs(older_hours),
        owner: None, branch: None, live: false, live_reasons: Vec::new(), notes: Vec::new() };
    let json = |args: &[&str]| match Command::new(&bin).args(args).env("KACHE_CACHE_DIR", &dir).output() {
        Ok(o) if o.status.success() => serde_json::from_slice::<serde_json::Value>(&o.stdout).ok(),
        _ => None,
    };
    let listed = json(&["list", "--json", "--no-pager"]);
    let Some(entries) = listed.as_ref().and_then(|v| v["entries"].as_array()) else {
        c.live = true;
        c.live_reasons.push(format!("`{} list` failed (fail closed)", bin.display()));
        return Some(c);
    };
    // An age too large for a date frees nothing (never a smaller cutoff); `check_age` refuses those first.
    let cutoff = i64::try_from(older_hours).ok().and_then(chrono::Duration::try_hours)
        .and_then(|d| chrono::Utc::now().naive_utc().checked_sub_signed(d))?;
    let mut unused = 0u64;
    for e in entries {
        let last = e["last_accessed"].as_str().and_then(|s| chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S").ok());
        if last.map(|t| t < cutoff).unwrap_or(false) {
            unused += e["size"].as_u64().unwrap_or(0);
        }
    }
    if unused == 0 {
        return None;
    }
    let stats = json(&["stats", "--json"]);
    match stats.as_ref().and_then(|s| s["disk"]["disk_private_bytes"].as_u64().map(|p| (s, p))) {
        Some((s, private)) => {
            c.bytes = unused.min(private);
            let cloned = s["disk"]["cloned_into_targets_bytes"].as_u64().unwrap_or(0);
            c.notes.push(format!(
                "at most {}: entries unused for {} hold {}, but kache can free only its private disk bytes ({} for the whole store); {} is cloned into build targets and is freed only when those targets are cleaned",
                human_bytes(c.bytes), age_words(older_hours), human_bytes(unused), human_bytes(private), human_bytes(cloned)));
            let next = kache_next_hints(s);
            if private == 0 {
                c.live = true;
                c.live_reasons.push(format!("kache can free nothing on disk now: all of its store is cloned into build targets{}",
                    if next.is_empty() { String::new() } else { format!("; {}", next.join("; ")) }));
            }
            c.notes.extend(next);
        }
        None => {
            c.bytes = unused;
            c.notes.push(format!("`{} stats --json` gave no private disk size, so this is the entries' total size; kache may free much less, since entries cloned into build targets free nothing", bin.display()));
        }
    }
    Some(c)
}

fn candidates(ws: &Workspace, conn: &Connection, ctx: &LiveContext, kind: &str, older_hours: u64) -> Vec<Candidate> {
    if kind == "kache" {
        return kache_candidate(ws, older_hours).into_iter().collect();
    }
    let mut out: Vec<Candidate> = kind_paths(ws, kind)
        .into_iter()
        .map(|(p, owner)| ctx.candidate(ws, conn, kind, &p, owner))
        .filter(|c| c.age >= age_secs(older_hours) || c.live_reasons.iter().any(|r| r.starts_with("cannot scan")))
        .collect();
    add_pid_reasons(&mut out);
    out
}

/// Release the locks explicitly: a child forked by another thread may still own a copy
/// of these file descriptions before exec, even with close-on-exec set (#273).
struct GcGuard {
    cache_gc: std::fs::File,
    work: std::fs::File,
}

impl Drop for GcGuard {
    fn drop(&mut self) {
        let _ = self.work.unlock();
        let _ = self.cache_gc.unlock();
    }
}

/// Another cleanup holds one of the two cleanup locks. `key` is `cache_gc_lock_held`
/// (`caches/cache-gc.lock`) or `gc_lock_held` (`work/gc.lock`); the caller reports `lock_busy`.
#[derive(Debug)]
pub struct GcLockBusy {
    pub key: &'static str,
    pub path: PathBuf,
}

impl std::fmt::Display for GcLockBusy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "lock_busy ({}): another cache-gc, gc --apply or worktree remove holds {}", self.key, self.path.display())
    }
}

impl std::error::Error for GcLockBusy {}

fn open_lock_file(path: &Path) -> Result<std::fs::File> {
    Ok(std::fs::OpenOptions::new().create(true).append(true).open(path)?)
}

/// Both cleanup locks for the whole apply/remove, non-blocking, in the order CuteAFD's
/// `scripts/dev/cache-gc` takes them (#584): `caches/cache-gc.lock` first, then `work/gc.lock`.
/// If the second is held the first is released at once, so the two engines exclude each other
/// without either one waiting while holding a lock.
fn gc_lock(ws: &Workspace) -> Result<GcGuard> {
    let busy = |key, path: PathBuf| -> anyhow::Error { GcLockBusy { key, path }.into() };
    std::fs::create_dir_all(&ws.caches_dir)?;
    let cache_gc_path = ws.caches_dir.join("cache-gc.lock");
    let cache_gc = open_lock_file(&cache_gc_path)?;
    match cache_gc.try_lock() {
        Ok(()) => {}
        Err(std::fs::TryLockError::WouldBlock) => return Err(busy("cache_gc_lock_held", cache_gc_path)),
        Err(std::fs::TryLockError::Error(e)) => return Err(e.into()),
    }
    let work_path = ws.work_dir.join("gc.lock");
    let work = match open_lock_file(&work_path) {
        Ok(f) => f,
        Err(e) => {
            let _ = cache_gc.unlock();
            return Err(e);
        }
    };
    match work.try_lock() {
        Ok(()) => Ok(GcGuard { cache_gc, work }),
        Err(e) => {
            let _ = cache_gc.unlock();
            match e {
                std::fs::TryLockError::WouldBlock => Err(busy("gc_lock_held", work_path)),
                std::fs::TryLockError::Error(e) => Err(e.into()),
            }
        }
    }
}

/// `kache gc` subprocess limit (#585 R2-N3). A run stopped here may already have evicted entries.
pub const KACHE_GC_TIMEOUT_SECS: u64 = 600;
#[cfg(test)]
static KACHE_GC_TIMEOUT_OVERRIDE_MS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn kache_gc_timeout() -> Duration {
    #[cfg(test)]
    {
        let ms = KACHE_GC_TIMEOUT_OVERRIDE_MS.load(std::sync::atomic::Ordering::SeqCst);
        if ms > 0 {
            return Duration::from_millis(ms);
        }
    }
    Duration::from_secs(KACHE_GC_TIMEOUT_SECS)
}

/// A subprocess outlived its limit and was killed: what it removed is unknown, so the caller
/// reports `unknown`, never `partial_error` or a count.
#[derive(Debug)]
pub struct SubprocessTimeout {
    pub what: String,
    pub after: Duration,
}

impl std::fmt::Display for SubprocessTimeout {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "unknown: {} did not finish within {} s and was stopped; what it removed is unknown", self.what, self.after.as_secs())
    }
}

impl std::error::Error for SubprocessTimeout {}

/// Status of one failed removal: `unknown` after a subprocess timeout, else `error`.
fn failure_status(e: &anyhow::Error) -> &'static str {
    if e.downcast_ref::<SubprocessTimeout>().is_some() { "unknown" } else { "error" }
}

/// Run `cmd` to completion with captured output, or kill its whole process group after `limit`.
pub(crate) fn output_within(mut cmd: Command, limit: Duration) -> Result<std::process::Output> {
    use std::io::Read;
    use std::os::unix::process::CommandExt;
    use std::process::Stdio;
    let what = format!("{} {}", Path::new(cmd.get_program()).file_name().unwrap_or_default().to_string_lossy(),
                       cmd.get_args().next().map(|a| a.to_string_lossy().into_owned()).unwrap_or_default());
    cmd.stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::piped()).process_group(0);
    let mut child = cmd.spawn()?;
    let drain = |pipe: Option<Box<dyn Read + Send>>| std::thread::spawn(move || {
        let mut buf = Vec::new();
        if let Some(mut p) = pipe {
            let _ = p.read_to_end(&mut buf);
        }
        buf
    });
    let out = drain(child.stdout.take().map(|p| Box::new(p) as Box<dyn Read + Send>));
    let err = drain(child.stderr.take().map(|p| Box::new(p) as Box<dyn Read + Send>));
    let deadline = std::time::Instant::now() + limit;
    let status = loop {
        if let Some(st) = child.try_wait()? {
            break st;
        }
        if std::time::Instant::now() >= deadline {
            crate::proc_util::signal_process_group(child.id() as i32, libc::SIGKILL);
            let _ = child.wait();
            let _ = (out.join(), err.join());
            return Err(SubprocessTimeout { what: what.trim().to_string(), after: limit }.into());
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    Ok(std::process::Output { status, stdout: out.join().unwrap_or_default(), stderr: err.join().unwrap_or_default() })
}

fn check_age(older_hours: u64) -> Result<()> {
    if older_hours < MIN_AGE_HOURS {
        bail!("the age must be at least {MIN_AGE_HOURS} hours (--older-than-hours {MIN_AGE_HOURS} or --older-than-days 1)");
    }
    if older_hours > MAX_AGE_HOURS {
        bail!("the age must be at most {MAX_AGE_HOURS} hours (10 years)");
    }
    Ok(())
}

/// `3 h`, `12 h`, `1 day`, `7 days`.
pub fn age_words(hours: u64) -> String {
    match hours {
        h if h % 24 == 0 => format!("{} day{}", h / 24, if h == 24 { "" } else { "s" }),
        h => format!("{h} h"),
    }
}

/// Read-only: candidates per kind with liveness reasons.
pub fn plan(ws: &Workspace, conn: &Connection, host: &str, kinds: &[&str], older_hours: u64, probes: &Probes) -> Result<Plan> {
    check_age(older_hours)?;
    let started = std::time::Instant::now();
    let ctx = LiveContext::load(ws, conn, probes, kinds.contains(&"worktrees"))?.for_age(older_hours);
    let categories = kinds.iter().map(|k| (k.to_string(), candidates(ws, conn, &ctx, k, older_hours))).collect();
    Ok(Plan { host: host.into(), generated_at: now_iso(), older_than_hours: older_hours, duration_ms: started.elapsed().as_millis() as u64, categories })
}

/// Removes non-live candidates, rechecking each one right before it goes.
pub fn apply(ws: &Workspace, conn: &Connection, host: &str, kinds: &[&str], older_hours: u64, actor: &Actor, probes: &Probes) -> Result<ApplyReport> {
    apply_only(ws, conn, host, kinds, older_hours, actor, probes, None, None)
}

/// `gc --apply --from-plan <file>`: removes only paths that a saved `gc --plan` listed as removable.
/// The plan must be for this host, these kinds and this age. Every path is still found and checked
/// again now, so a path that is in use, gone or no longer a candidate is skipped, and a path that
/// was not in the plan (or was kept there) is never removed. For `kache` the plan lists the store,
/// and kache itself evicts by age when it runs.
pub fn apply_from_plan(ws: &Workspace, conn: &Connection, host: &str, kinds: &[&str], older_hours: u64, actor: &Actor, probes: &Probes, plan_file: &Path) -> Result<ApplyReport> {
    let raw = std::fs::read(plan_file).map_err(|e| anyhow::anyhow!("--from-plan {}: {e}", plan_file.display()))?;
    let plan: Plan = serde_json::from_slice(&raw).map_err(|e| anyhow::anyhow!("--from-plan {} is not a gc plan: {e}", plan_file.display()))?;
    let (mut want, mut have): (Vec<&str>, Vec<&str>) = (kinds.to_vec(), plan.categories.keys().map(String::as_str).collect());
    want.sort_unstable();
    have.sort_unstable();
    if plan.host != host || plan.older_than_hours != older_hours || want != have {
        bail!("--from-plan {} is a preview for host {}, kinds {} and {}, not for host {host}, kinds {} and {}: preview again",
            plan_file.display(), plan.host, have.join(","), age_words(plan.older_than_hours), want.join(","), age_words(older_hours));
    }
    let listed: HashSet<(String, String)> = plan.categories.iter()
        .flat_map(|(kind, cs)| cs.iter().filter(|c| !c.live).map(move |c| (kind.clone(), c.path.clone())))
        .collect();
    apply_only(ws, conn, host, kinds, older_hours, actor, probes, Some(&listed), None)
}

/// `gc --apply --plan-out <file>` (#466, the host page's one-press Clean up): makes a preview for
/// this host, these kinds and this age, saves it to `plan_file`, then removes from that same preview
/// exactly as `--from-plan` does. Nothing is removed that the preview did not list as removable, and
/// every path is still checked again right before it goes, with an audit row for each removal.
#[allow(clippy::too_many_arguments)]
pub fn plan_then_apply(ws: &Workspace, conn: &Connection, host: &str, kinds: &[&str], older_hours: u64, actor: &Actor, probes: &Probes, plan_file: &Path) -> Result<ApplyReport> {
    plan_then_apply_until(ws, conn, host, kinds, older_hours, actor, probes, plan_file, None)
}

/// `plan_then_apply` that stops cleanly between two removals once `deadline` has passed (#585: a
/// native step's 1,500 s), saying so in `deadline_reached`.
#[allow(clippy::too_many_arguments)]
pub fn plan_then_apply_until(ws: &Workspace, conn: &Connection, host: &str, kinds: &[&str], older_hours: u64, actor: &Actor, probes: &Probes, plan_file: &Path,
                             deadline: Option<std::time::Instant>) -> Result<ApplyReport> {
    if kinds.is_empty() {
        bail!("gc --apply needs --kinds ({})", KINDS.join(","));
    }
    let preview = plan(ws, conn, host, kinds, older_hours, probes)?;
    write_atomic(plan_file, &serde_json::to_vec_pretty(&preview)?)?;
    let listed: HashSet<(String, String)> = preview.categories.iter()
        .flat_map(|(kind, cs)| cs.iter().filter(|c| !c.live).map(move |c| (kind.clone(), c.path.clone())))
        .collect();
    apply_only(ws, conn, host, kinds, older_hours, actor, probes, Some(&listed), deadline)
}

/// Writes `out` whole or not at all (a temporary file beside it, then a rename).
pub fn write_atomic(out: &Path, bytes: &[u8]) -> Result<()> {
    if let Some(dir) = out.parent().filter(|d| !d.as_os_str().is_empty()) {
        std::fs::create_dir_all(dir)?;
    }
    let mut tmp = out.as_os_str().to_owned();
    tmp.push(format!(".{}.tmp", std::process::id()));
    std::fs::write(&tmp, bytes)?;
    std::fs::rename(&tmp, out)?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn apply_only(ws: &Workspace, conn: &Connection, host: &str, kinds: &[&str], older_hours: u64, actor: &Actor, probes: &Probes,
              only: Option<&HashSet<(String, String)>>, deadline: Option<std::time::Instant>) -> Result<ApplyReport> {
    check_age(older_hours)?;
    if kinds.is_empty() {
        bail!("gc --apply needs --kinds ({})", KINDS.join(","));
    }
    let _lock = gc_lock(ws)?;
    let ctx = LiveContext::load(ws, conn, probes, kinds.contains(&"worktrees"))?.for_age(older_hours);
    let mut rep = ApplyReport::default();
    for kind in kinds {
        for mut c in candidates(ws, conn, &ctx, kind, older_hours) {
            if rep.deadline_reached || deadline.is_some_and(|d| std::time::Instant::now() >= d) {
                rep.deadline_reached = true;
                break;
            }
            // In use: kept, with its own reasons (a preview never lists a path in use as removable).
            if c.live {
                rep.skipped.push(c);
                continue;
            }
            if only.is_some_and(|listed| !listed.contains(&(c.kind.clone(), c.path.clone()))) {
                c.live_reasons.push("not listed as removable in the preview".into());
                rep.skipped.push(c);
                continue;
            }
            // Fresh context (DB, units, containers, PRs, pins) and checks right before removal.
            let fresh = match LiveContext::load(ws, conn, probes, c.kind == "worktrees") {
                Ok(f) => f.for_age(older_hours),
                Err(e) => {
                    rep.failed.push(serde_json::json!({"kind": c.kind, "path": c.path, "status": failure_status(&e), "error": format!("{e:#}")}));
                    continue;
                }
            };
            let c = if c.kind == "kache" { c } else {
                let mut one = vec![fresh.candidate(ws, conn, kind, Path::new(&c.path), c.owner.clone())];
                add_pid_reasons(&mut one);
                one.remove(0)
            };
            if c.live || c.age < age_secs(older_hours) {
                rep.skipped.push(c);
                continue;
            }
            match remove_candidate(ws, conn, host, &c, actor, false, &fresh.pins, older_hours) {
                // kache freed nothing: it is listed as skipped, with kache's own result, not as removed.
                Ok(r) if r.kind == "kache" && r.bytes == 0 => rep.skipped.push(Candidate { bytes: 0, notes: r.notes, ..c }),
                Ok(r) => rep.removed.push(r),
                Err(e) => rep.failed.push(serde_json::json!({"kind": c.kind, "path": c.path, "status": failure_status(&e), "error": format!("{e:#}")})),
            }
        }
    }
    Ok(rep)
}

/// `worktree remove`: refuses a live worktree unless `force` (the 24 h rule does not apply to an
/// explicitly named worktree); always archives and audits, then best-effort cleans matching unused
/// `caches/builds/<slug>` / `caches/builds/<peer>-<slug>` directories so `kache` hardlinks drop immediately.
pub fn remove_worktree(ws: &Workspace, conn: &Connection, target: &str, force: bool, actor: &Actor, probes: &Probes) -> Result<String> {
    let raw = crate::state::resolve_worktree_target(ws, conn, target)?;
    let resolved = crate::state::ensure_managed_task_worktree_path(ws, &raw)?;
    let host = check_host(ws, None)?;
    let _lock = gc_lock(ws)?;
    let ctx = LiveContext::load(ws, conn, probes, true)?;
    let owner = resolved.strip_prefix(ws.peers_dir.canonicalize()?).ok().map(|r| r.display().to_string().replace("/tasks/", "/"));
    let mut one = vec![ctx.candidate(ws, conn, "worktrees", &resolved, owner.clone())];
    add_pid_reasons(&mut one);
    let mut c = one.remove(0);
    // Naming a worktree explicitly waives only the 24 h rule; every other reason still refuses.
    c.live_reasons.retain(|r| !is_recent_reason(r));
    c.live = !c.live_reasons.is_empty();
    if c.live && !force {
        bail!("refusing removal: worktree {} is live: {} (pass --force for an audited removal)", c.path, c.live_reasons.join("; "));
    }
    remove_candidate(ws, conn, &host, &c, actor, force, &ctx.pins, 0)?;

    // Best-effort cleanup of matching build directories (`caches/builds/<slug>` and `<peer>-<slug>`)
    // so removing a finished worktree drops its Cargo target dir and unpins kache hardlinks immediately.
    // Never forces past live processes/jobs/containers/pins or hard-protected shared stores.
    if let Some(ref owner_str) = owner {
        let mut names = Vec::new();
        if let Some((peer, slug)) = owner_str.split_once('/') {
            if !slug.is_empty() && !slug.contains('/') && slug != "." && slug != ".." {
                names.push(slug.to_string());
                if !peer.is_empty() && !peer.contains('/') {
                    let prefixed = format!("{peer}-{slug}");
                    if prefixed != slug {
                        names.push(prefixed);
                    }
                }
            }
        }
        let builds_root = ws.caches_dir.join("builds");
        if let Ok(builds_canon) = builds_root.canonicalize() {
            let mut build_cands = Vec::new();
            for name in names {
                let bpath = builds_root.join(&name);
                if let Ok(m) = std::fs::symlink_metadata(&bpath) {
                    if m.is_dir() && !m.file_type().is_symlink() {
                        if let Ok(bc_path) = bpath.canonicalize() {
                            if bc_path.parent() == Some(builds_canon.as_path())
                                && hard_protected(ws, &ctx.pins, &bc_path).is_none()
                            {
                                build_cands.push(ctx.candidate(ws, conn, "builds", &bc_path, None));
                            }
                        }
                    }
                }
            }
            if !build_cands.is_empty() {
                add_pid_reasons(&mut build_cands);
                for mut bc in build_cands {
                    // Explicit worktree removal waives only the 24 h recency check; any real
                    // liveness reason (running process/job/container/pin/item) still protects it.
                    bc.live_reasons.retain(|r| !is_recent_reason(r));
                    bc.live = !bc.live_reasons.is_empty();
                    if !bc.live {
                        let _ = remove_candidate(ws, conn, &host, &bc, actor, false, &ctx.pins, 0);
                    }
                }
            }
        }
    }

    Ok(c.path)
}

/// `Some(gitdir)` when `wt/.git` is a file naming a git directory that no longer exists: an orphan
/// worktree whose metadata was pruned. A `.git` folder, a missing `.git` or a gitdir that exists is not.
pub(crate) fn orphan_worktree_gitdir(wt: &Path) -> Option<PathBuf> {
    let dotgit = wt.join(".git");
    if !std::fs::symlink_metadata(&dotgit).ok()?.is_file() {
        return None;
    }
    let text = std::fs::read_to_string(&dotgit).ok()?;
    let raw = text.lines().next()?.strip_prefix("gitdir:")?.trim();
    if raw.is_empty() {
        return None;
    }
    let gitdir = if Path::new(raw).is_absolute() { PathBuf::from(raw) } else { wt.join(raw) };
    match std::fs::symlink_metadata(&gitdir) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Some(gitdir),
        _ => None,
    }
}

/// The git directory of the repository a linked worktree belongs to (`git rev-parse --git-common-dir`).
fn worktree_common_dir(wt: &Path) -> Option<PathBuf> {
    let out = Command::new("git").env("GIT_OPTIONAL_LOCKS", "0").arg("-C").arg(wt)
        .args(["rev-parse", "--path-format=absolute", "--git-common-dir"]).output().ok()?;
    let raw = String::from_utf8_lossy(&out.stdout).trim().to_string();
    (out.status.success() && !raw.is_empty()).then(|| PathBuf::from(raw))
}

/// Gives the owner read, write and search on every directory inside `root` (and `root` itself), so a
/// tree with a read-only folder in it (a test's `0500` fixture) can be removed. Symlinks are never
/// followed: only real directories under `root` change.
fn make_removable(root: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let meta = std::fs::symlink_metadata(root)?;
    if !meta.is_dir() {
        return Ok(());
    }
    let mode = meta.permissions().mode();
    if mode & 0o700 != 0o700 {
        std::fs::set_permissions(root, std::fs::Permissions::from_mode(mode | 0o700))?;
        if !std::fs::symlink_metadata(root)?.is_dir() {
            return Err(std::io::Error::other(format!("{} changed while it was being made removable", root.display())));
        }
    }
    for entry in std::fs::read_dir(root)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            make_removable(&entry.path())?;
        }
    }
    Ok(())
}

/// Archive the worktree's unpushed commits (bundle) and uncommitted changes incl. untracked
/// files (patch) under `work/data/gc-archive/`. Ignored files (build output) are not kept.
fn archive_unpushed(ws: &Workspace, wt: &Path, owner: &str) -> Result<Vec<String>> {
    let dir = ws.data_dir.join("gc-archive");
    std::fs::create_dir_all(&dir)?;
    let stem = format!("{}-{}-{}-{}", chrono::Utc::now().format("%Y%m%dT%H%M%SZ"), owner.replace('/', "-"),
        std::process::id(), &uuid::Uuid::new_v4().simple().to_string()[..8]);
    let named = |ext: &str| dir.join(format!("{stem}.{ext}"));
    let git = |args: &[&str], index: Option<&Path>| -> Result<Vec<u8>> {
        let mut cmd = Command::new("git");
        cmd.env("GIT_OPTIONAL_LOCKS", "0").arg("-C").arg(wt).args(args);
        if let Some(i) = index {
            cmd.env("GIT_INDEX_FILE", i);
        }
        let o = cmd.output()?;
        if !o.status.success() {
            bail!("archive: git {args:?} failed: {}", String::from_utf8_lossy(&o.stderr).trim());
        }
        Ok(o.stdout)
    };
    let mut written = Vec::new();
    if !git(&["rev-list", "--max-count=1", "HEAD", "--not", "--remotes"], None)?.is_empty() {
        let f = named("bundle");
        git(&["bundle", "create", &f.display().to_string(), "HEAD", "--not", "--remotes"], None)?;
        written.push(f.display().to_string());
    }
    // Stage everything into a copy of the index so the real one is untouched.
    let tmp_index = named("index");
    let real_index = PathBuf::from(String::from_utf8_lossy(&git(&["rev-parse", "--path-format=absolute", "--git-path", "index"], None)?).trim());
    if real_index.is_file() {
        std::fs::copy(&real_index, &tmp_index)?;
    } else {
        git(&["read-tree", "HEAD"], Some(&tmp_index))?;
    }
    let patch = git(&["add", "-A", "--", "."], Some(&tmp_index)).and_then(|_| git(&["diff", "--cached", "--binary", "HEAD"], Some(&tmp_index)));
    let _ = std::fs::remove_file(&tmp_index);
    let patch = patch?;
    if !patch.is_empty() {
        let f = named("patch");
        std::fs::write(&f, patch)?;
        written.push(f.display().to_string());
    }
    Ok(written)
}

fn provenance(host: &str, actor: &Actor) -> serde_json::Value {
    serde_json::json!({
        "actor": actor.name,
        "session": actor.session,
        "pid": std::process::id(),
        "ppid": unsafe { libc::getppid() },
        "argv": std::env::args_os().map(|a| a.to_string_lossy().into_owned()).collect::<Vec<_>>(),
        "cwd": std::env::current_dir().map(|p| p.display().to_string()).unwrap_or_default(),
        "binary_rev": option_env!("PEERSWARM_GIT_SHA").unwrap_or("unknown"),
        "host": host,
        "time": now_iso(),
    })
}

/// Archive (worktrees), write the audit row, remove, then record the result on that row.
#[allow(clippy::too_many_arguments)]
fn remove_candidate(ws: &Workspace, conn: &Connection, host: &str, c: &Candidate, actor: &Actor, forced: bool,
                    pins: &Result<Vec<PathBuf>, String>, older_hours: u64) -> Result<Removal> {
    let path = PathBuf::from(&c.path);
    if c.kind != "kache" {
        if let Some(r) = hard_protected(ws, pins, &path) {
            bail!("refusing removal of hard-protected {}: {r}", c.path);
        }
    }
    if c.kind != "kache" {
        let m = std::fs::symlink_metadata(&path)?;
        if m.file_type().is_symlink() || !m.is_dir() || path.canonicalize()? != path {
            bail!("refusing removal: {} is no longer the same real directory", c.path);
        }
    }
    let orphan = if c.kind == "worktrees" { orphan_worktree_gitdir(&path) } else { None };
    let archive = if c.kind == "worktrees" && orphan.is_none() { archive_unpushed(ws, &path, c.owner.as_deref().unwrap_or("worktree"))? } else { Vec::new() };
    let mut details = provenance(host, actor);
    details["kind"] = c.kind.clone().into();
    details["path"] = c.path.clone().into();
    if c.kind == "kache" {
        // The audit row shows what kache freed (set once it has run), never the preview's estimate.
        details["planned_bytes"] = c.bytes.into();
        details["bytes"] = 0.into();
    } else {
        details["bytes"] = c.bytes.into();
    }
    details["forced"] = forced.into();
    details["overridden_reasons"] = if forced { c.live_reasons.clone().into() } else { serde_json::json!([]) };
    details["archive"] = archive.clone().into();
    if let Some(gitdir) = &orphan {
        details["orphan"] = true.into();
        details["orphan_gitdir"] = gitdir.display().to_string().into();
    }
    details["result"] = "pending".into();
    log_event(conn, "gc.remove", &actor.name, &format!("Removing {} {}", c.kind, c.path), Some(&details))?;
    let id = conn.last_insert_rowid();
    // DB rows may hold the path as given at creation; match them while it still resolves.
    let db_paths: Vec<String> = if c.kind == "worktrees" {
        let mut stmt = conn.prepare("SELECT path FROM worktrees")?;
        let rows: Vec<String> = stmt.query_map([], |r| r.get(0))?.collect::<rusqlite::Result<_>>()?;
        rows.into_iter().filter(|r| Path::new(r).canonicalize().map(|x| x == path).unwrap_or(false) || *r == c.path).collect()
    } else { Vec::new() };
    // For kache: (disk bytes reclaimed, notes), from kache's own result.
    let mut kache_gc: Option<(u64, Vec<String>)> = None;
    let res: Result<String> = match c.kind.as_str() {
        "worktrees" => (|| {
            make_removable(&path)?;
            let result = match &orphan {
                Some(gitdir) => {
                    std::fs::remove_dir_all(&path)?;
                    format!("removed (orphan: its git metadata {} was gone)", gitdir.display())
                }
                None => {
                    // The repository that owns this worktree, from the worktree's own .git file: the main
                    // checkout, a submodule (`.git/modules/<name>`) or another clone alike.
                    let common = worktree_common_dir(&path).ok_or_else(|| anyhow::anyhow!("no owning repository"))?;
                    let o = Command::new("git").arg("--git-dir").arg(&common).args(["worktree", "remove", "--force", "--force"]).arg(&path).output()?;
                    if !o.status.success() {
                        bail!("git worktree remove failed (repository {}): {}", common.display(), String::from_utf8_lossy(&o.stderr).trim());
                    }
                    "removed".to_string()
                }
            };
            conn.execute("DELETE FROM worktrees WHERE path IN (SELECT value FROM json_each(?1))", params![serde_json::json!(db_paths).to_string()])?;
            Ok(result)
        })(),
        "kache" => (|| {
            let bin = ws.caches_dir.join("tools").join(std::env::consts::ARCH).join("kache");
            let mut cmd = Command::new(&bin);
            cmd.args(["gc", "--max-age", &format!("{older_hours}h"), "--json"]).env("KACHE_CACHE_DIR", &path);
            let o = output_within(cmd, kache_gc_timeout())?;
            if !o.status.success() {
                bail!("kache gc failed: {}", String::from_utf8_lossy(&o.stderr).trim());
            }
            let out = String::from_utf8_lossy(&o.stdout).trim().to_string();
            let v: serde_json::Value = serde_json::from_str(&out).map_err(|e| anyhow::anyhow!("kache gc gave no JSON result ({e}): {out}"))?;
            if v["success"].as_bool() == Some(false) {
                bail!("kache gc reported failure: {out}");
            }
            let Some(reclaimed) = v["disk_bytes_reclaimed"].as_u64() else {
                bail!("kache gc did not say how many disk bytes it reclaimed: {out}");
            };
            let skipped = v["skipped"].as_bool().unwrap_or(false);
            let dropped = v["entries_dropped"].as_u64().unwrap_or(0);
            details["kache"] = v.clone();
            let mut notes = vec![format!("kache gc reclaimed {} on disk (skipped={skipped}, entries dropped {dropped}; the preview estimated at most {})",
                human_bytes(reclaimed), human_bytes(c.bytes))];
            notes.extend(kache_next_hints(&v));
            let verb = if reclaimed == 0 { "skipped" } else { "evicted" };
            let summary = format!("{verb}: {}", notes.join("; "));
            kache_gc = Some((reclaimed, notes));
            Ok(summary)
        })(),
        _ => make_removable(&path).and_then(|_| std::fs::remove_dir_all(&path)).map(|_| "removed".to_string()).map_err(Into::into),
    };
    details["result"] = match &res { Ok(r) => r.clone(), Err(e) => format!("failed: {e:#}") }.into();
    if let Some((reclaimed, _)) = &kache_gc {
        details["bytes"] = (*reclaimed).into();
    }
    conn.execute("UPDATE events SET details_json = ?1 WHERE id = ?2", params![details.to_string(), id])?;
    res?;
    let (bytes, notes) = kache_gc.unwrap_or((c.bytes, Vec::new()));
    Ok(Removal { kind: c.kind.clone(), path: c.path.clone(), bytes, archive, audit_event_id: id, notes })
}

/// Audit rows, newest first, optionally for one host.
pub fn audit(conn: &Connection, host: Option<&str>, limit: i64) -> Result<Vec<serde_json::Value>> {
    let mut stmt = conn.prepare(
        "SELECT id, details_json FROM events WHERE kind = 'gc.remove'
          AND (?1 IS NULL OR json_extract(details_json, '$.host') = ?1) ORDER BY id DESC LIMIT ?2",
    )?;
    let rows = stmt.query_map(params![host, limit], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, Option<String>>(1)?)))?;
    let mut out = Vec::new();
    for row in rows {
        let (id, raw) = row?;
        let mut v: serde_json::Value = raw.and_then(|s| serde_json::from_str(&s).ok()).unwrap_or_default();
        v["event_id"] = id.into();
        out.push(v);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_build_remote_disk_cmd_quotes_watch_paths() {
        let _serial = one_at_a_time();
        let cmd = build_remote_disk_cmd(&[
            "~/.cache/cuteafd/builds".to_string(),
            "/tmp/weird dir/$(touch pwned)'quote".to_string(),
        ]);
        assert!(cmd.contains("\"$HOME\"/'.cache/cuteafd/builds'"), "cmd={cmd}");
        assert!(
            cmd.contains("'/tmp/weird dir/$(touch pwned)'\"'\"'quote'"),
            "cmd={cmd}"
        );
        assert!(cmd.contains("du -sh -- "), "cmd={cmd}");
    }
    fn scratch_ws(github: bool) -> (tempfile::TempDir, Workspace, Connection) {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        std::fs::create_dir_all(repo.join("peerswarm.state/work")).unwrap();
        let gh = if github { "\n[github]\nenabled = true\nrepo = \"o/r\"\n" } else { "" };
        std::fs::write(
            repo.join("peerswarm.toml"),
            format!("[project]\nname = \"gc73\"\nmaster = \"agy\"\n\n[peers.agy]\ncli = \"agy\"\nvendor = \"google\"\nmodel = \"neon\"\n{gh}"),
        )
        .unwrap();
        let ws = Workspace::load_from_root(repo).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();
        (tmp, ws, conn)
    }

    fn fake(dir: &Path, name: &str, body: &str) -> String {
        use std::os::unix::fs::PermissionsExt;
        let p = dir.join(name);
        std::fs::write(&p, format!("#!/bin/sh\n{body}\n")).unwrap();
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
        p.display().to_string()
    }

    fn quiet() -> Probes {
        Probes { systemctl: "true".into(), docker: "true".into(), gh: "true".into() }
    }

    /// Tests run as threads of one process. A child that one test has just forked holds a copy of
    /// every descriptor the process had open at that moment until it execs, so another test that is
    /// sizing its folder can find that child "using" the folder in the `/proc` scan and keep it (seen
    /// as `in use by process(es): <pid> gc::tests::test`). The tests here start processes (git, fake
    /// probes) and rely on that scan, so they run one at a time.
    static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());
    fn one_at_a_time() -> std::sync::MutexGuard<'static, ()> {
        SERIAL.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// A fake `docker`: `ps -aq` lists the containers and `inspect` prints them as docker does.
    /// Each container is (id, name, running, mount sources).
    fn fake_docker(dir: &Path, name: &str, containers: &[(&str, &str, bool, Vec<PathBuf>)]) -> String {
        let all: Vec<serde_json::Value> = containers.iter().map(|(id, n, running, mounts)| serde_json::json!({
            "Id": id, "Name": format!("/{n}"), "State": {"Status": if *running { "running" } else { "exited" }, "Running": running},
            "Mounts": mounts.iter().map(|m| serde_json::json!({"Type": "bind", "Source": m.display().to_string(), "RW": false})).collect::<Vec<_>>(),
        })).collect();
        let json = dir.join(format!("{name}.json"));
        std::fs::write(&json, serde_json::to_vec(&all).unwrap()).unwrap();
        let ids: Vec<&str> = containers.iter().map(|c| c.0).collect();
        fake(dir, name, &format!("case \"$1\" in ps) echo '{}';; inspect) cat '{}';; esac", ids.join(" "), json.display()))
    }

    fn reasons(ctx: &LiveContext, ws: &Workspace, conn: &Connection, kind: &str, p: &Path) -> Vec<String> {
        ctx.candidate(ws, conn, kind, p, None).live_reasons
    }

    fn git(dir: &Path, args: &[&str]) {
        let ok = Command::new("git").arg("-C").arg(dir).args(["-c", "user.name=t", "-c", "user.email=t@t"]).args(args).status().unwrap();
        assert!(ok.success(), "git {args:?}");
    }

    #[test]
    fn test_db_references_make_paths_live_until_terminal() {
        let _serial = one_at_a_time();
        let (_t, ws, conn) = scratch_ws(false);
        let dir = ws.caches_dir.join("builds/b1");
        std::fs::create_dir_all(dir.join("sub")).unwrap();
        let canon = dir.canonicalize().unwrap();
        let has = |ctx: &LiveContext, want: &str| reasons(ctx, &ws, &conn, "builds", &dir).iter().any(|r| r.contains(want));
        let ctx = LiveContext::load(&ws, &conn, &quiet(), false).unwrap();
        assert!(!has(&ctx, "referenced by"));

        let ins_job = |status: &str, workdir: &str, command: &str| {
            conn.execute(
                "INSERT INTO jobs (name, unit_name, host, peer_id, workdir, locks_json, command, log_path, exit_file, status, started_at, last_checked_at)
                 VALUES ('j', ?1, 'local', 'agy', ?2, '[]', ?3, 'l', 'e', ?4, 't', 't')",
                params![format!("u-{}", uuid::Uuid::new_v4()), workdir, command, status],
            )
            .unwrap();
            conn.last_insert_rowid()
        };
        // Job with workdir inside -> live; terminal -> not.
        let j = ins_job("running", &canon.join("sub").display().to_string(), "sleep 1");
        assert!(has(&LiveContext::load(&ws, &conn, &quiet(), false).unwrap(), &format!("active job #{j}")));
        conn.execute("UPDATE jobs SET status = 'succeeded' WHERE id = ?1", params![j]).unwrap();
        assert!(!has(&LiveContext::load(&ws, &conn, &quiet(), false).unwrap(), "referenced by"));
        // Job whose workdir is an ancestor (repo root) does not reference the path; its command does.
        let j2 = ins_job("running", "/", &format!("cargo build --target-dir {}/sub", canon.display()));
        assert!(has(&LiveContext::load(&ws, &conn, &quiet(), false).unwrap(), &format!("active job #{j2}")));
        conn.execute("UPDATE jobs SET status = 'failed' WHERE id = ?1", params![j2]).unwrap();
        // A sibling sharing the prefix is not a reference.
        let j3 = ins_job("running", "/", &format!("ls {}-other", canon.display()));
        assert!(!has(&LiveContext::load(&ws, &conn, &quiet(), false).unwrap(), &format!("#{j3}")));
        conn.execute("UPDATE jobs SET status = 'failed' WHERE id = ?1", params![j3]).unwrap();

        // Held lease linked (fenced) to a finished job whose workdir is inside -> live.
        let j4 = ins_job("succeeded", &canon.display().to_string(), "x");
        conn.execute(
            "INSERT INTO resource_tickets (resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, fenced_job_id, created_at)
             VALUES ('[\"build\"]', 0, 0, 'held', 1, 1, 'agy', 'x', ?1, 't')",
            params![j4],
        )
        .unwrap();
        let seq = conn.last_insert_rowid();
        assert!(has(&LiveContext::load(&ws, &conn, &quiet(), false).unwrap(), &format!("active lease #{seq}")));
        conn.execute("UPDATE resource_tickets SET state = 'released' WHERE seq = ?1", params![seq]).unwrap();

        // Active item / running subagent with the path -> live.
        conn.execute(
            "INSERT INTO items (title, status, worktree_path, created_at, updated_at) VALUES ('i', 'open', ?1, 't', 't')",
            params![canon.display().to_string()],
        )
        .unwrap();
        let item = conn.last_insert_rowid();
        assert!(has(&LiveContext::load(&ws, &conn, &quiet(), false).unwrap(), &format!("active item #{item}")));
        conn.execute("UPDATE items SET status = 'done' WHERE id = ?1", params![item]).unwrap();
        conn.execute(
            "INSERT INTO subagents (id, peer_id, worktree_path, status, started_at, last_seen_at) VALUES ('sa1', 'agy', ?1, 'running', 't', 't')",
            params![canon.display().to_string()],
        )
        .unwrap();
        assert!(has(&LiveContext::load(&ws, &conn, &quiet(), false).unwrap(), "active subagent #sa1"));
        conn.execute("UPDATE subagents SET status = 'ended'", []).unwrap();
        assert!(!has(&LiveContext::load(&ws, &conn, &quiet(), false).unwrap(), "referenced by"));
    }

    #[test]
    fn test_branch_task_unit_container_and_pr_rules() {
        let _serial = one_at_a_time();
        let (t, ws, conn) = scratch_ws(true);
        let wt = ws.peers_dir.join("agy/tasks/feat");
        std::fs::create_dir_all(&wt).unwrap();
        git(&wt, &["init", "-q", "-b", "work/agy/feat"]);
        git(&wt, &["commit", "-q", "--allow-empty", "-m", "c"]);
        let canon = wt.canonicalize().unwrap();
        let bin = t.path().join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        let no_prs = fake(&bin, "gh-none", "echo '[{\"headRefName\":\"other\"}]'");
        let probes = Probes { gh: no_prs, ..quiet() };
        let get = |p: &Probes| reasons(&LiveContext::load(&ws, &conn, p, true).unwrap(), &ws, &conn, "worktrees", &wt);
        let base = get(&probes);
        assert!(base.iter().all(|r| r.contains("within 24 h")), "{base:?}");

        // Branch referenced by an active merge and review.
        conn.execute("INSERT INTO merges (branch, submitted_by, status, created_at, updated_at) VALUES ('work/agy/feat', 'agy', 'pending', 't', 't')", []).unwrap();
        conn.execute("INSERT INTO reviews (author_peer, reviewer_peer, branch, status, created_at, updated_at) VALUES ('agy', 'agy', 'work/agy/feat', 'in_progress', 't', 't')", []).unwrap();
        let r = get(&probes);
        assert!(r.iter().any(|x| x.contains("active merge #")) && r.iter().any(|x| x.contains("active review #")), "{r:?}");
        conn.execute("UPDATE merges SET status = 'merged'", []).unwrap();
        conn.execute("UPDATE reviews SET status = 'approved'", []).unwrap();
        // Lease naming the worktree's folder name when there is no DB row, then the DB task slug.
        conn.execute("INSERT INTO resource_tickets (resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, task, created_at) VALUES ('[]', 0, 0, 'held', 1, 1, 'agy', 'x', 'feat', 't')", []).unwrap();
        assert!(get(&probes).iter().any(|x| x.contains("active lease #")));
        conn.execute("UPDATE resource_tickets SET state = 'released'", []).unwrap();
        conn.execute("INSERT INTO worktrees (path, peer_id, task_slug, branch, created_at) VALUES (?1, 'agy', 'feat-task', 'x', 't')", params![canon.display().to_string()]).unwrap();
        conn.execute("INSERT INTO resource_tickets (resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, task, created_at) VALUES ('[]', 0, 0, 'queued', 1, 1, 'agy', 'x', 'feat-task', 't')", []).unwrap();
        assert!(get(&probes).iter().any(|x| x.contains("active lease #")));
        conn.execute("UPDATE resource_tickets SET state = 'released'", []).unwrap();

        // Open-PR head; gh failure fails closed.
        let pr = Probes { gh: fake(&bin, "gh-pr", "echo '[{\"headRefName\":\"work/agy/feat\"}]'"), ..quiet() };
        assert!(get(&pr).iter().any(|x| x == "head of an open PR (work/agy/feat)"));
        let bad = Probes { gh: fake(&bin, "gh-bad", "echo offline >&2; exit 1"), ..quiet() };
        assert!(get(&bad).iter().any(|x| x.starts_with("open-PR check failed (fail closed)")));

        // Active user unit by WorkingDirectory; a prefix sibling does not count; failure fails closed.
        let units = |wd: String| {
            fake(&bin, "systemctl", &format!(
                "case \"$2\" in list-units) case \"$4\" in *activating*reloading*deactivating*) echo 'peerswarm-x.service loaded deactivating stop-sigterm x';; esac;; show) printf 'Id=peerswarm-x.service\\nExecStart={{ path=/bin/sh ; argv[]=/bin/sh -c true }}\\nWorkingDirectory={wd}\\n';; esac"))
        };
        let p = Probes { systemctl: units(format!("{}/src", canon.display())), ..probes.clone() };
        assert!(get(&p).iter().any(|x| x == "active user unit peerswarm-x.service"));
        let p = Probes { systemctl: units(format!("{}-2", canon.display())), ..probes.clone() };
        assert!(!get(&p).iter().any(|x| x.contains("user unit")));
        let p = Probes { systemctl: fake(&bin, "sc-bad", "exit 1"), ..probes.clone() };
        assert!(get(&p).iter().any(|x| x.starts_with("systemd user-unit check failed (fail closed)")));

        // Container mounts of the path, something in it, or a parent; docker failure fails closed.
        let docker = |src: &Path| fake_docker(&bin, "docker", &[("c1aaaaaaaaaaaaaa", "c1", true, vec![src.to_path_buf()])]);
        let p = Probes { docker: docker(&canon.join("src")), ..probes.clone() };
        assert!(get(&p).iter().any(|x| x.starts_with("container mount ")));
        let p = Probes { docker: docker(&ws.peers_dir), ..probes.clone() };
        assert!(get(&p).iter().any(|x| x.starts_with("container mount ")));
        let p = Probes { docker: fake(&bin, "dk-bad", "exit 1"), ..probes.clone() };
        assert!(get(&p).iter().any(|x| x.starts_with("container check failed (fail closed)")));
        let p = Probes { docker: fake(&bin, "dk-junk", "case \"$1\" in ps) echo c1;; inspect) echo /not/json;; esac"), ..probes.clone() };
        assert!(get(&p).iter().any(|x| x.starts_with("container check failed (fail closed)")));
    }

    #[test]
    fn test_hard_protection_and_evidence_pins() {
        let _serial = one_at_a_time();
        let (_t, ws, conn) = scratch_ws(false);
        for d in ["peers/agy/main/x", "rollout-backups/r", "caches/builds/pinned/a", "caches/builds/free", "caches/builds/compiler-cache"] {
            std::fs::create_dir_all(ws.state_dir.join(d)).unwrap();
        }
        let exp = (chrono::Utc::now() + chrono::Duration::days(3)).format("%Y-%m-%d").to_string();
        std::fs::write(ws.caches_dir.join("evidence-pins.json"),
            format!("{{\"schema\":1,\"pins\":[{{\"path\":\"builds/pinned\",\"owner\":\"agy\",\"expires\":\"{exp}\",\"reason\":\"r\"}},
                     {{\"path\":\"builds/free\",\"owner\":\"agy\",\"expires\":\"2020-01-01\",\"reason\":\"old\"}}]}}")).unwrap();
        let pins = load_pins(&ws.caches_dir);
        let hp = |rel: &str| hard_protected(&ws, &pins, &ws.state_dir.join(rel).canonicalize().unwrap());
        assert!(hp("peers/agy/main").is_some() && hp("peers/agy/main/x").is_some() && hp("peers/agy").is_some());
        assert!(hp("rollout-backups/r").is_some() && hp("caches/builds/pinned").is_some() && hp("caches/builds/pinned/a").is_some());
        assert!(hp("caches/builds/compiler-cache").is_some() && hp("caches").is_some() && hp("work").is_some());
        assert!(hp("caches/builds/free").is_none(), "expired pin past its grace must not protect");
        assert!(hard_protected(&ws, &pins, Path::new("/tmp")).is_some());
        // Malformed or escaping manifests protect everything under the cache root.
        std::fs::write(ws.caches_dir.join("evidence-pins.json"), "{\"pins\":[{\"path\":\"../x\",\"expires\":\"2099-01-01\"}]}").unwrap();
        let bad = load_pins(&ws.caches_dir);
        assert!(bad.is_err());
        assert!(hard_protected(&ws, &bad, &ws.caches_dir.join("builds/free").canonicalize().unwrap()).unwrap().contains("fail closed"));
        // Plan marks the pinned path live; it can never be removed, even forced.
        std::fs::write(ws.caches_dir.join("evidence-pins.json"), format!("{{\"schema\":1,\"pins\":[{{\"path\":\"builds/pinned\",\"owner\":\"a\",\"expires\":\"{exp}\",\"reason\":\"r\"}}]}}")).unwrap();
        let ctx = LiveContext::load(&ws, &conn, &quiet(), false).unwrap();
        let c = ctx.candidate(&ws, &conn, "builds", &ws.caches_dir.join("builds/pinned"), None);
        assert!(c.live_reasons.iter().any(|r| r.starts_with("hard-protected: protects")));
        let actor = Actor::new(&ws, "agy", None).unwrap();
        let err = remove_candidate(&ws, &conn, "h", &c, &actor, true, &ctx.pins, 1).unwrap_err();
        assert!(format!("{err:#}").contains("hard-protected"));
        assert!(ws.caches_dir.join("builds/pinned/a").is_dir());
    }

    #[test]
    fn test_actor_kinds_and_host_validation() {
        let _serial = one_at_a_time();
        let (_t, ws, _conn) = scratch_ws(false);
        assert!(Actor::new(&ws, "agy", None).is_ok());
        assert!(Actor::new(&ws, "operator-ui", Some("sha256-ab12".into())).is_ok());
        assert!(Actor::new(&ws, "mallory", None).is_err());
        assert!(Actor::new(&ws, "operator-ui", Some("tok en".into())).is_err());
        assert_eq!(parse_kinds(&["builds,tmp".into(), "tmp".into()]).unwrap(), vec!["builds", "tmp"]);
        assert!(parse_kinds(&["trash".into()]).is_err());
        assert!(check_host(&ws, Some("not-this-host.example")).is_err());
        assert!(check_host(&ws, None).is_ok() && check_host(&ws, Some("local")).is_ok());
        assert!(mentions("a /x/y b", "/x/y") && mentions("/x/y/z", "/x/y") && !mentions("/x/y-2", "/x/y") && !mentions("/x/yz", "/x/y"));
    }
    #[test]
    fn gc_lock_releases_before_forked_child_execs() {
        let _serial = one_at_a_time();
        use std::io::{Read, Write};
        use std::os::fd::AsRawFd;
        use std::os::unix::net::UnixStream;
        use std::os::unix::process::CommandExt;
        use std::sync::atomic::{AtomicBool, Ordering};
        let (_t, ws, _conn) = scratch_ws(false);
        let guard = gc_lock(&ws).unwrap();
        for fd in [guard.cache_gc.as_raw_fd(), guard.work.as_raw_fd()] {
            // SAFETY: fcntl reads descriptor flags, without changing the file or its lock.
            let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
            assert!(flags >= 0 && flags & libc::FD_CLOEXEC != 0);
        }
        let (mut parent, child_socket) = UnixStream::pair().unwrap();
        parent.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        child_socket.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        let child = std::thread::spawn(move || {
            let fd = child_socket.as_raw_fd();
            let mut cmd = Command::new("true");
            // SAFETY: the pre-exec hook uses only async-signal-safe libc calls on an open socket.
            unsafe {
                cmd.pre_exec(move || {
                    let mut ready = 1u8;
                    if libc::write(fd, (&ready as *const u8).cast(), 1) != 1
                        || libc::read(fd, (&mut ready as *mut u8).cast(), 1) != 1
                    {
                        return Err(std::io::Error::last_os_error());
                    }
                    Ok(())
                });
            }
            cmd.status().unwrap()
        });
        parent.read_exact(&mut [0]).unwrap();
        let held = gc_lock(&ws).is_err();
        drop(guard);
        let free = gc_lock(&ws).is_ok();
        parent.write_all(&[1]).unwrap();
        assert!(child.join().unwrap().success());
        assert!(held, "second holder acquired the lock before the guard was dropped");
        assert!(free, "lock survived its guard via the child's inherited descriptor");
        let stop = AtomicBool::new(false);
        let misses = std::thread::scope(|s| {
            for _ in 0..4 {
                s.spawn(|| while !stop.load(Ordering::Relaxed) {
                    assert!(Command::new("true").status().unwrap().success());
                });
            }
            let misses = (0..4000).filter(|_| gc_lock(&ws).is_err()).count();
            stop.store(true, Ordering::Relaxed);
            misses
        });
        assert_eq!(misses, 0, "dropped GC locks still held during concurrent child spawn");
    }

    #[test]
    fn gc_lock_takes_cache_gc_lock_first_then_work_lock() {
        let _serial = one_at_a_time();
        let (_t, ws, _conn) = scratch_ws(false);
        std::fs::create_dir_all(&ws.caches_dir).unwrap();
        let open = |p: PathBuf| std::fs::OpenOptions::new().create(true).append(true).open(p).unwrap();
        let cache_gc = ws.caches_dir.join("cache-gc.lock");
        let work = ws.work_dir.join("gc.lock");
        let key = |e: anyhow::Error| e.downcast_ref::<GcLockBusy>().map(|b| b.key);
        let busy = |f: std::fs::File| matches!(f.try_lock(), Err(std::fs::TryLockError::WouldBlock));

        // cache-gc (#584) holds caches/cache-gc.lock: refused at once, work/gc.lock never taken.
        let engine = open(cache_gc.clone());
        engine.try_lock().unwrap();
        assert_eq!(key(gc_lock(&ws).err().unwrap()), Some("cache_gc_lock_held"));
        assert!(!busy(open(work.clone())), "work/gc.lock must stay free when the first lock is busy");
        engine.unlock().unwrap();

        // Someone holds only work/gc.lock: refused, and caches/cache-gc.lock is released again.
        let other = open(work.clone());
        other.try_lock().unwrap();
        let err = gc_lock(&ws).err().unwrap();
        assert!(format!("{err:#}").starts_with("lock_busy (gc_lock_held)"), "{err:#}");
        assert_eq!(key(err), Some("gc_lock_held"));
        assert!(!busy(open(cache_gc.clone())), "caches/cache-gc.lock must be released when work/gc.lock is busy");
        other.unlock().unwrap();

        // gc holds both: cache-gc's own non-blocking attempt on its first lock is refused.
        let guard = gc_lock(&ws).unwrap();
        assert!(busy(open(cache_gc.clone())) && busy(open(work.clone())));
        drop(guard);
        assert!(!busy(open(cache_gc)) && !busy(open(work)));
    }

    #[test]
    fn kache_gc_timeout_reports_unknown_not_error() {
        let _serial = one_at_a_time();
        struct Restore;
        impl Drop for Restore {
            fn drop(&mut self) {
                KACHE_GC_TIMEOUT_OVERRIDE_MS.store(0, std::sync::atomic::Ordering::SeqCst);
            }
        }
        let (_t, ws, conn) = scratch_ws(false);
        let arch = std::env::consts::ARCH;
        std::fs::create_dir_all(ws.caches_dir.join("kache").join(arch)).unwrap();
        let tools = ws.caches_dir.join("tools").join(arch);
        std::fs::create_dir_all(&tools).unwrap();
        let set_gc = |gc: &str| {
            fake(&tools, "kache", &format!(r#"case "$1" in list) echo '{{"entries":[{{"size":7,"last_accessed":"2026-01-01 00:00:00"}}]}}';; stats) echo '{{"disk":{{"disk_private_bytes":7}}}}';; gc) {gc};; esac"#));
        };
        let actor = Actor::new(&ws, "operator-ui", None).unwrap();
        assert_eq!(KACHE_GC_TIMEOUT_SECS, 600);

        // A hung kache gc (its child keeps the pipes open) is killed with its group at the limit.
        set_gc(r#"sleep 60; echo '{"success":true,"disk_bytes_reclaimed":7}'"#);
        let _restore = Restore;
        KACHE_GC_TIMEOUT_OVERRIDE_MS.store(300, std::sync::atomic::Ordering::SeqCst);
        let started = std::time::Instant::now();
        let rep = apply(&ws, &conn, "h", &["kache"], 72, &actor, &quiet()).unwrap();
        assert!(started.elapsed() < Duration::from_secs(20), "kache gc was not stopped: {:?}", started.elapsed());
        assert!(rep.removed.is_empty() && rep.failed.len() == 1, "{:?} {:?}", rep.removed, rep.failed);
        assert_eq!(rep.failed[0]["status"], "unknown", "{:?}", rep.failed);
        assert!(rep.failed[0]["error"].as_str().unwrap().contains("kache gc did not finish within"), "{:?}", rep.failed);
        let row = &audit(&conn, Some("h"), 1).unwrap()[0];
        assert!(row["result"].as_str().unwrap().starts_with("failed: unknown: kache gc"), "{row:#}");

        // A kache gc that fails on its own is an ordinary error.
        set_gc("echo boom >&2; exit 3");
        let rep = apply(&ws, &conn, "h", &["kache"], 72, &actor, &quiet()).unwrap();
        assert_eq!(rep.failed.len(), 1);
        assert_eq!(rep.failed[0]["status"], "error", "{:?}", rep.failed);
        assert!(rep.failed[0]["error"].as_str().unwrap().contains("kache gc failed: boom"));

        // Within the limit the output is read in full.
        set_gc(r#"echo '{"success":true,"skipped":false,"entries_dropped":1,"disk_bytes_reclaimed":7}'"#);
        let rep = apply(&ws, &conn, "h", &["kache"], 72, &actor, &quiet()).unwrap();
        assert_eq!(rep.removed.iter().map(|r| r.bytes).collect::<Vec<_>>(), vec![7], "{:?}", rep.failed);
    }

    #[test]
    fn test_review680_shared_stores_peers_lock_and_archive_names() {
        let _serial = one_at_a_time();
        let (_t, ws, conn) = scratch_ws(false);
        let c = ws.caches_dir.clone();
        for d in ["builds/placement-inputs/p", "builds/v4-placement-inputs", "builds/wip/home", "builds/wip-7", "builds/dev-cache-fallback",
                  "builds/task-a/target", "fidelity-publications/x", "placement-inputs", "task-b", "peers/agy/main", "peers/agy/tasks/t1"] {
            let base = if d.starts_with("peers/") { ws.state_dir.clone() } else { c.clone() };
            std::fs::create_dir_all(base.join(d)).unwrap();
        }
        // B1: shared stores are hard-protected and never candidates; task folders are.
        let pins = load_pins(&ws.caches_dir);
        let hp = |p: PathBuf| hard_protected(&ws, &pins, &p.canonicalize().unwrap());
        for d in ["builds/placement-inputs", "builds/placement-inputs/p", "builds/v4-placement-inputs", "builds/wip", "builds/wip-7",
                  "builds/dev-cache-fallback", "fidelity-publications", "placement-inputs"] {
            assert!(hp(c.join(d)).is_some(), "{d} must be protected");
        }
        assert!(hp(c.join("builds/task-a")).is_none() && hp(c.join("task-b")).is_none());
        let names = |k: &str| kind_paths(&ws, k).into_iter().map(|(p, _)| p.file_name().unwrap().to_string_lossy().into_owned()).collect::<Vec<_>>();
        assert_eq!(names("task-caches"), vec!["task-b"]);
        let ctx = LiveContext::load(&ws, &conn, &quiet(), false).unwrap();
        assert!(ctx.candidate(&ws, &conn, "builds", &c.join("builds/placement-inputs"), None).live_reasons.iter().any(|r| r.starts_with("hard-protected")));
        // I4: under peers/ only <peer>/tasks/<task> may go, whether or not the peers dir lists.
        assert!(hp(ws.state_dir.join("peers/agy/main")).is_some() && hp(ws.state_dir.join("peers/agy")).is_some());
        assert!(hp(ws.state_dir.join("peers/agy/tasks")).is_some() && hp(ws.state_dir.join("peers/agy/tasks/t1")).is_none());
        // I2: a second GC/removal is refused while the lock is held.
        let held = gc_lock(&ws).unwrap();
        let actor = Actor::new(&ws, "agy", None).unwrap();
        let err = apply(&ws, &conn, "h", &["tmp"], 24, &actor, &quiet()).unwrap_err();
        assert!(format!("{err:#}").contains("gc.lock"));
        drop(held);
        assert!(apply(&ws, &conn, "h", &["tmp"], 24, &actor, &quiet()).is_ok());
        // I3: dotted task names keep their full name and same-second archives never collide.
        let repo = ws.state_dir.join("peers/agy/tasks/t1");
        git(&repo, &["init", "-q"]);
        std::fs::write(repo.join("a.txt"), "a").unwrap();
        git(&repo, &["add", "a.txt"]);
        git(&repo, &["commit", "-q", "-m", "c"]);
        std::fs::write(repo.join("b.txt"), "b").unwrap();
        let (a1, a2) = (archive_unpushed(&ws, &repo, "agy/v4.1-fix").unwrap(), archive_unpushed(&ws, &repo, "agy/v4.1-fix").unwrap());
        assert_eq!((a1.len(), a2.len()), (2, 2));
        for f in a1.iter().chain(&a2) {
            assert!(f.contains("agy-v4.1-fix-") && (f.ends_with(".bundle") || f.ends_with(".patch")) && Path::new(f).is_file(), "{f}");
        }
        assert!(a1.iter().all(|f| !a2.contains(f)));
    }
    /// Sets a symlink's own times, not its target's.
    fn age_link(path: &Path, days: u64) {
        use std::os::unix::ffi::OsStrExt;
        let t = (SystemTime::now() - Duration::from_secs(days * 86400)).duration_since(std::time::UNIX_EPOCH).unwrap().as_secs() as libc::time_t;
        let ts = [libc::timespec { tv_sec: t, tv_nsec: 0 }, libc::timespec { tv_sec: t, tv_nsec: 0 }];
        let c = std::ffi::CString::new(path.as_os_str().as_bytes()).unwrap();
        assert_eq!(unsafe { libc::utimensat(libc::AT_FDCWD, c.as_ptr(), ts.as_ptr(), libc::AT_SYMLINK_NOFOLLOW) }, 0);
    }
    fn age(path: &Path, days: u64) {
        age_h(path, days * 24)
    }
    fn age_h(path: &Path, hours: u64) {
        use std::os::unix::ffi::OsStrExt;
        let t = (SystemTime::now() - Duration::from_secs(hours * 3600)).duration_since(std::time::UNIX_EPOCH).unwrap().as_secs() as libc::time_t;
        let ts = [libc::timespec { tv_sec: t, tv_nsec: 0 }, libc::timespec { tv_sec: t, tv_nsec: 0 }];
        let c = std::ffi::CString::new(path.as_os_str().as_bytes()).unwrap();
        assert_eq!(unsafe { libc::utimensat(libc::AT_FDCWD, c.as_ptr(), ts.as_ptr(), 0) }, 0);
    }

    #[test]
    fn test_review709_apply_from_plan_removes_only_what_the_preview_listed() {
        let _serial = one_at_a_time();
        let (t, ws, conn) = scratch_ws(false);
        let scratch = ws.work_dir.join("scratch");
        let old = |name: &str| {
            let d = scratch.join(name);
            std::fs::create_dir_all(&d).unwrap();
            std::fs::write(d.join("f"), "x").unwrap();
            age(&d.join("f"), 10);
            age(&d, 10);
            d
        };
        let (a, b) = (old("old-a"), old("old-b"));
        let a_canon = a.canonicalize().unwrap().display().to_string();
        let actor = Actor::new(&ws, "operator-ui", Some("ui-1".into())).unwrap();
        let plan_file = t.path().join("plan.json");
        let preview = plan(&ws, &conn, "h", &["tmp"], 72, &quiet()).unwrap();
        assert_eq!(preview.categories["tmp"].iter().filter(|c| !c.live).count(), 2, "{:?}", preview.categories);
        std::fs::write(&plan_file, serde_json::to_vec(&preview).unwrap()).unwrap();

        // A preview for another host, other kinds or another age is refused, and so is a file that is not a plan.
        for (host, kinds, hours) in [("other", vec!["tmp"], 72), ("h", vec!["tmp", "builds"], 72), ("h", vec!["builds"], 72), ("h", vec!["tmp"], 168), ("h", vec!["tmp"], 71)] {
            let err = apply_from_plan(&ws, &conn, host, &kinds, hours, &actor, &quiet(), &plan_file).unwrap_err();
            assert!(format!("{err:#}").contains("preview again"), "{err:#}");
        }
        let junk = t.path().join("junk.json");
        std::fs::write(&junk, "{}").unwrap();
        assert!(apply_from_plan(&ws, &conn, "h", &["tmp"], 72, &actor, &quiet(), &junk).is_err());
        assert!(apply_from_plan(&ws, &conn, "h", &["tmp"], 72, &actor, &quiet(), &t.path().join("missing.json")).is_err());
        assert!(a.is_dir() && b.is_dir(), "a refused preview removes nothing");

        // After the preview: a new old folder appears, and one listed folder is used again.
        let c = old("old-c");
        std::fs::write(b.join("fresh"), "now").unwrap();
        let rep = apply_from_plan(&ws, &conn, "h", &["tmp"], 72, &actor, &quiet(), &plan_file).unwrap();
        assert_eq!(rep.removed.iter().map(|r| r.path.clone()).collect::<Vec<_>>(), vec![a_canon], "failed: {:?}", rep.failed);
        assert!(!a.exists(), "the listed, unused folder is removed");
        assert!(b.is_dir(), "a listed folder that changed since is kept");
        assert!(c.is_dir(), "a folder that appeared after the preview is never removed");
        let why = rep.skipped.iter().find(|s| s.path.ends_with("old-c")).map(|s| s.live_reasons.join("; ")).unwrap_or_default();
        assert!(why.contains("not listed as removable in the preview"), "{:?}", rep.skipped);
        // Without a plan the same call would have taken it.
        let rep = apply(&ws, &conn, "h", &["tmp"], 72, &actor, &quiet()).unwrap();
        assert!(rep.removed.iter().any(|r| r.path.ends_with("old-c")) && !c.exists(), "{:?}", rep.failed);
    }


    /// #466: the host page's one-press Clean up is `gc --apply --plan-out`: a fresh preview, saved, then
    /// removal from that same preview. An unused old folder goes, with an audit row naming the page's
    /// actor and session; an old folder in use is kept with its own reason; no kinds is refused first.
    #[test]
    fn test_item466_plan_then_apply_saves_the_preview_and_removes_only_from_it() {
        let _serial = one_at_a_time();
        let (t, ws, conn) = scratch_ws(false);
        let scratch = ws.work_dir.join("scratch");
        let old = |name: &str| {
            let d = scratch.join(name);
            std::fs::create_dir_all(&d).unwrap();
            std::fs::write(d.join("f"), "x").unwrap();
            age(&d.join("f"), 10);
            age(&d, 10);
            d
        };
        let (unused, used) = (old("old-unused"), old("old-used"));
        let (unused_canon, used_canon) = (unused.canonicalize().unwrap().display().to_string(), used.canonicalize().unwrap().display().to_string());
        conn.execute(
            "INSERT INTO jobs (name, unit_name, host, peer_id, workdir, locks_json, command, log_path, exit_file, status, started_at, last_checked_at)
             VALUES ('j', 'u-466', 'local', 'agy', ?1, '[]', 'sleep 1', 'l', 'e', 'running', 't', 't')",
            params![used_canon],
        )
        .unwrap();
        let job = conn.last_insert_rowid();
        let actor = Actor::new(&ws, "operator-ui", Some("ui-466".into())).unwrap();
        let plan_file = t.path().join("host-gc").join("h-apply-r466.plan");

        assert!(plan_then_apply(&ws, &conn, "h", &[], 72, &actor, &quiet(), &plan_file).is_err());
        assert!(!plan_file.exists() && unused.is_dir(), "no kinds: nothing previewed or removed");

        let rep = plan_then_apply(&ws, &conn, "h", &["tmp"], 72, &actor, &quiet(), &plan_file).unwrap();
        assert_eq!(rep.removed.iter().map(|r| r.path.clone()).collect::<Vec<_>>(), vec![unused_canon.clone()], "failed: {:?}", rep.failed);
        assert!(!unused.exists() && used.is_dir());
        let kept = rep.skipped.iter().find(|c| c.path == used_canon).expect("the folder in use is reported as kept");
        assert!(kept.live && kept.live_reasons.iter().any(|r| r.contains(&format!("active job #{job}"))), "{kept:?}");
        assert!(!kept.live_reasons.iter().any(|r| r.contains("not listed")), "kept for being in use, not for the preview: {kept:?}");

        // The saved preview is the one it removed from: these choices, the unused folder removable, the other in use.
        let saved: Plan = serde_json::from_slice(&std::fs::read(&plan_file).unwrap()).unwrap();
        assert_eq!((saved.host.as_str(), saved.older_than_hours, saved.categories.keys().cloned().collect::<Vec<_>>()), ("h", 72, vec!["tmp".to_string()]));
        let listed: Vec<(String, bool)> = saved.categories["tmp"].iter().map(|c| (c.path.clone(), c.live)).collect();
        assert!(listed.contains(&(unused_canon.clone(), false)) && listed.contains(&(used_canon.clone(), true)), "{listed:?}");

        // One audit row, for the removal, naming who pressed.
        let rows = audit(&conn, Some("h"), 10).unwrap();
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!((rows[0]["path"].as_str(), rows[0]["actor"].as_str(), rows[0]["session"].as_str()), (Some(unused_canon.as_str()), Some("operator-ui"), Some("ui-466")));

        // Pressed again with nothing old and unused left: a new preview, and nothing more is removed.
        let rep = plan_then_apply(&ws, &conn, "h", &["tmp"], 72, &actor, &quiet(), &plan_file).unwrap();
        assert!(rep.removed.is_empty() && used.is_dir(), "{:?}", rep.removed);
        assert_eq!(audit(&conn, Some("h"), 10).unwrap().len(), 1);
    }

    /// #466: ages in hours. Nothing under 3 hours is accepted; the recent-change rule follows the
    /// chosen age up to 24 h, so at 3 h a folder changed 2 h ago is kept and one changed 4 h ago goes
    /// unless something else marks it in use; at 12 h the 4-hour-old one stays; 1 day is as before.
    #[test]
    fn test_item466_hour_ages_floor_and_recent_window() {
        let _serial = one_at_a_time();
        let (t, ws, conn) = scratch_ws(false);
        let actor = Actor::new(&ws, "operator-ui", None).unwrap();
        let plan_file = t.path().join("plan.json");
        for hours in [0, 1, 2] {
            let msg = format!("{:#}", plan(&ws, &conn, "h", &["tmp"], hours, &quiet()).unwrap_err());
            assert!(msg.contains("at least 3 hours"), "{msg}");
            assert!(apply(&ws, &conn, "h", &["tmp"], hours, &actor, &quiet()).is_err());
            assert!(plan_then_apply(&ws, &conn, "h", &["tmp"], hours, &actor, &quiet(), &plan_file).is_err());
        }
        // No ceiling wrap: the longest age is accepted, one hour more and u64::MAX are refused before any arithmetic.
        assert!(plan(&ws, &conn, "h", &["tmp", "kache"], MAX_AGE_HOURS, &quiet()).is_ok());
        for hours in [MAX_AGE_HOURS + 1, u64::MAX / 3600 + 1, u64::MAX] {
            let msg = format!("{:#}", plan(&ws, &conn, "h", &["tmp"], hours, &quiet()).unwrap_err());
            assert!(msg.contains("at most 87600 hours"), "{hours}: {msg}");
            assert!(apply(&ws, &conn, "h", &["tmp"], hours, &actor, &quiet()).is_err());
            assert!(plan_then_apply(&ws, &conn, "h", &["tmp"], hours, &actor, &quiet(), &plan_file).is_err());
        }
        assert!(!plan_file.exists());
        assert_eq!((age_secs(u64::MAX), recent_window(u64::MAX)), (u64::MAX, RECENT_MAX), "saturates, never wraps");
        let h = |n: u64| Duration::from_secs(n * 3600);
        assert_eq!([3, 12, 24, 168, 1].map(recent_window), [h(3), h(12), h(24), h(24), h(3)]);
        assert_eq!([3, 12, 24, 168].map(age_words), ["3 h", "12 h", "1 day", "7 days"]);

        let scratch = ws.work_dir.join("scratch");
        let made = |name: &str, hours: u64| {
            let d = scratch.join(name);
            std::fs::create_dir_all(&d).unwrap();
            std::fs::write(d.join("f"), "x").unwrap();
            age_h(&d.join("f"), hours);
            age_h(&d, hours);
            d.canonicalize().unwrap()
        };
        let (two, four, four_used) = (made("two-h", 2), made("four-h", 4), made("four-h-used", 4));
        conn.execute(
            "INSERT INTO jobs (name, unit_name, host, peer_id, workdir, locks_json, command, log_path, exit_file, status, started_at, last_checked_at)
             VALUES ('j', 'u-466h', 'local', 'agy', ?1, '[]', 'sleep 1', 'l', 'e', 'running', 't', 't')",
            params![four_used.display().to_string()],
        )
        .unwrap();
        let job = conn.last_insert_rowid();

        // The recent-change reason at each window: 2 h is recent at 3 h; 4 h is not, but is at 12 h and 24 h.
        let why = |hours: u64, p: &Path| LiveContext::load(&ws, &conn, &quiet(), false).unwrap().for_age(hours).candidate(&ws, &conn, "tmp", p, None).live_reasons;
        assert!(why(3, &two).iter().any(|r| r.ends_with("min ago (within 3 h)") && is_recent_reason(r)), "{:?}", why(3, &two));
        assert!(why(3, &four).is_empty(), "{:?}", why(3, &four));
        assert!(why(12, &four).iter().any(|r| r.ends_with("(within 12 h)")));
        assert!(why(24, &four).iter().any(|r| r.ends_with("(within 24 h)")), "1 day keeps the 24 h rule");
        assert!(why(3, &four_used).iter().any(|r| r.contains(&format!("active job #{job}"))), "{:?}", why(3, &four_used));

        // 12 h: nothing here is old enough.
        let rep = plan_then_apply(&ws, &conn, "h", &["tmp"], 12, &actor, &quiet(), &plan_file).unwrap();
        assert!(rep.removed.is_empty() && two.is_dir() && four.is_dir() && four_used.is_dir(), "{:?}", rep.removed);
        // 3 h: only the unused 4-hour-old folder goes; the 2-hour-old one is not even a candidate.
        let rep = plan_then_apply(&ws, &conn, "h", &["tmp"], 3, &actor, &quiet(), &plan_file).unwrap();
        assert_eq!(rep.removed.iter().map(|r| r.path.clone()).collect::<Vec<_>>(), vec![four.display().to_string()], "failed: {:?}", rep.failed);
        assert!(!four.exists() && two.is_dir() && four_used.is_dir());
        assert!(!rep.skipped.iter().any(|c| Path::new(&c.path) == two), "{:?}", rep.skipped);
        let kept = rep.skipped.iter().find(|c| Path::new(&c.path) == four_used).expect("the folder in use is reported as kept");
        assert!(kept.live && kept.live_reasons.iter().any(|r| r.contains(&format!("active job #{job}"))), "{kept:?}");
        let saved: Plan = serde_json::from_slice(&std::fs::read(&plan_file).unwrap()).unwrap();
        assert_eq!(saved.older_than_hours, 3);
        // A preview for 3 h is never applied as 12 h, or the other way round.
        let err = apply_from_plan(&ws, &conn, "h", &["tmp"], 12, &actor, &quiet(), &plan_file).unwrap_err();
        assert!(format!("{err:#}").contains("3 h, not for host h, kinds tmp and 12 h"), "{err:#}");
    }

    /// #466 (TJ, audit rows 49420-49445): worktrees of a submodule's repository (`.git/modules/<name>`)
    /// failed with "is not a working tree" because git ran in the parent repository. Removal now runs
    /// git in the worktree's own repository; a worktree whose git metadata is gone is removed as a
    /// plain folder and audited as an orphan; a worktree of the main repository still works.
    #[test]
    fn test_item466_submodule_and_orphan_worktrees_are_removed_from_their_own_repository() {
        let _serial = one_at_a_time();
        let (t, ws, conn) = scratch_ws(false);
        let git_ok = |dir: &Path, args: &[&str]| {
            let o = Command::new("git").arg("-C").arg(dir).args(["-c", "user.name=t", "-c", "user.email=t@t", "-c", "protocol.file.allow=always"]).args(args).output().unwrap();
            assert!(o.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&o.stderr));
            String::from_utf8_lossy(&o.stdout).into_owned()
        };
        // The parent repository with a submodule, as cuteafd has peerswarm.
        let sub_src = t.path().join("sub-src");
        std::fs::create_dir_all(&sub_src).unwrap();
        git_ok(&sub_src, &["init", "-q", "-b", "main"]);
        git_ok(&sub_src, &["commit", "-q", "--allow-empty", "-m", "s"]);
        git(&ws.repo_root, &["init", "-q", "-b", "dev"]);
        git_ok(&ws.repo_root, &["submodule", "add", "-q", &sub_src.display().to_string(), "sub"]);
        git_ok(&ws.repo_root, &["commit", "-q", "-m", "add sub"]);
        let actor = Actor::new(&ws, "agy", Some("ui-466w".into())).unwrap();
        let tasks = ws.peers_dir.join("agy/tasks");
        std::fs::create_dir_all(&tasks).unwrap();
        let add = |repo: &Path, name: &str| {
            let wt = tasks.join(name);
            git_ok(repo, &["worktree", "add", "-q", "-b", &format!("work/agy/{name}"), &wt.display().to_string()]);
            std::fs::write(wt.join("note.txt"), "x").unwrap();
            git_ok(&wt, &["add", "note.txt"]);
            git_ok(&wt, &["commit", "-q", "-m", name]);
            wt
        };
        let sub_wt = add(&ws.repo_root.join("sub"), "sub-task");
        assert!(std::fs::read_to_string(sub_wt.join(".git")).unwrap().contains("/.git/modules/sub/worktrees/"));
        let main_wt = add(&ws.repo_root, "main-task");
        let orphan_wt = add(&ws.repo_root, "orphan-task");
        let meta = PathBuf::from(std::fs::read_to_string(orphan_wt.join(".git")).unwrap().trim().strip_prefix("gitdir: ").unwrap());
        std::fs::remove_dir_all(&meta).unwrap();
        // A folder with a .git folder of its own is not an orphan: git still decides, and does not remove it.
        let clone = tasks.join("a-clone");
        std::fs::create_dir_all(clone.join(".git")).unwrap();
        assert!(orphan_worktree_gitdir(&clone).is_none() && orphan_worktree_gitdir(&sub_wt).is_none());

        let ctx = LiveContext::load(&ws, &conn, &quiet(), true).unwrap();
        let orphan_c = ctx.candidate(&ws, &conn, "worktrees", &orphan_wt, None);
        assert!(!orphan_c.live_reasons.iter().any(|r| r.contains("not a git worktree")) && orphan_c.notes.iter().any(|n| n.starts_with("orphan worktree")), "{orphan_c:?}");

        for wt in [&sub_wt, &main_wt, &orphan_wt] {
            remove_worktree(&ws, &conn, &wt.display().to_string(), false, &actor, &quiet()).unwrap();
            assert!(!wt.exists(), "{}", wt.display());
        }
        assert!(clone.is_dir());
        assert!(remove_worktree(&ws, &conn, &clone.display().to_string(), false, &actor, &quiet()).is_err());
        // git no longer lists them, in the submodule's repository or the main one.
        assert!(!git_ok(&ws.repo_root.join("sub"), &["worktree", "list", "--porcelain"]).contains("sub-task"));
        assert!(!git_ok(&ws.repo_root, &["worktree", "list", "--porcelain"]).contains("main-task"));
        // Audit: each removal, the orphan marked as one; work in the others was archived first.
        let rows = audit(&conn, None, 10).unwrap();
        let row = |name: &str| rows.iter().find(|r| r["path"].as_str().is_some_and(|p| p.ends_with(name))).cloned().unwrap();
        for name in ["sub-task", "main-task"] {
            assert_eq!((row(name)["result"].as_str(), row(name)["orphan"].as_bool()), (Some("removed"), None), "{name}");
            assert!(!row(name)["archive"].as_array().unwrap().is_empty(), "{name}: unpushed commit archived");
        }
        let o = row("orphan-task");
        assert_eq!(o["orphan"], true);
        assert_eq!(o["orphan_gitdir"].as_str(), Some(meta.display().to_string().as_str()));
        assert!(o["result"].as_str().unwrap().starts_with("removed (orphan: its git metadata"), "{o}");
    }

    /// #466 (TJ, audit rows 49443-49445): a cache tree with a read-only folder in it (a `0500` test
    /// fixture) failed with "Permission denied". Directories inside the candidate get u+rwx first;
    /// a symlink out of it is not followed, so what it points to keeps its mode and stays.
    #[test]
    fn test_item466_read_only_folders_inside_a_candidate_are_removed_and_symlinks_not_followed() {
        use std::os::unix::fs::PermissionsExt;
        let _serial = one_at_a_time();
        let (t, ws, conn) = scratch_ws(false);
        let outside = t.path().join("outside");
        std::fs::create_dir_all(outside.join("inner")).unwrap();
        std::fs::write(outside.join("inner/keep"), "k").unwrap();
        std::fs::set_permissions(&outside, std::fs::Permissions::from_mode(0o500)).unwrap();
        let cand = ws.caches_dir.join(".pytest-private-v9.abc");
        let deep = cand.join("retained/a/b/c/d/package");
        std::fs::create_dir_all(deep.join("sub")).unwrap();
        std::fs::write(deep.join("sub/f"), "x").unwrap();
        std::os::unix::fs::symlink(&outside, deep.join("link-out")).unwrap();
        for d in [deep.join("sub"), deep.clone()] {
            std::fs::set_permissions(&d, std::fs::Permissions::from_mode(0o500)).unwrap();
        }
        let ages = [deep.join("sub/f"), deep.join("sub"), deep.clone(), cand.join("retained/a/b/c/d"), cand.join("retained/a/b/c"),
                    cand.join("retained/a/b"), cand.join("retained/a"), cand.join("retained"), cand.clone()];
        let age_all = || {
            age_link(&deep.join("link-out"), 10);
            for p in &ages {
                age(p, 10);
            }
        };
        age_all();
        if unsafe { libc::geteuid() } != 0 {
            assert!(std::fs::remove_dir_all(&cand).is_err(), "the fixture reproduces the failure");
        }
        age_all();
        let actor = Actor::new(&ws, "operator-ui", None).unwrap();
        let rep = apply(&ws, &conn, "h", &["task-caches"], 72, &actor, &quiet()).unwrap();
        assert!(rep.failed.is_empty(), "{:?}", rep.failed);
        assert_eq!(rep.removed.len(), 1, "{:?}", rep.skipped);
        assert!(rep.removed[0].path.ends_with("/.pytest-private-v9.abc"), "{}", rep.removed[0].path);
        assert!(!cand.exists());
        assert_eq!(std::fs::metadata(&outside).unwrap().permissions().mode() & 0o777, 0o500, "a symlink target is never changed");
        assert!(outside.join("inner/keep").is_file());
        std::fs::set_permissions(&outside, std::fs::Permissions::from_mode(0o700)).unwrap();
        let row = &audit(&conn, None, 1).unwrap()[0];
        assert_eq!((row["kind"].as_str(), row["result"].as_str()), (Some("task-caches"), Some("removed")));
    }

    /// #471: TJ's 3-hour cleanup removed caches/builds/pmul399-45b88890, the PMUL packet the current
    /// placement-inputs publication records by sha256. Cache folders a publication (either store,
    /// current or not) names by path or records by content are in use; unreadable publications keep
    /// every cache folder.
    #[test]
    fn test_item471_cache_folders_used_by_placement_inputs_publications_are_kept() {
        use sha2::{Digest, Sha256};
        let _serial = one_at_a_time();
        let (_t, ws, conn) = scratch_ws(false);
        std::fs::create_dir_all(ws.caches_dir.join("builds")).unwrap();
        let caches = ws.caches_dir.canonicalize().unwrap();
        let builds = caches.join("builds");
        let write = |p: &Path, body: &str| {
            std::fs::create_dir_all(p.parent().unwrap()).unwrap();
            std::fs::write(p, body).unwrap();
        };
        let sha = |p: &Path| format!("{:x}", Sha256::digest(std::fs::read(p).unwrap()));
        // Packets: one referenced through placement-inputs (manifest), one through v4 (worker PROGRAMS.json),
        // one only by path (an export home), one unrelated, and one whose matching file is too deep to count.
        let pmul = builds.join("pmul399-45b88890");
        write(&pmul.join("roles/sm120/manifest.json"), r#"{"sm":120}"#);
        write(&pmul.join("roles/sm121/manifest.json"), r#"{"sm":121}"#);
        let worker = builds.join("pmul-worker");
        write(&worker.join("kit121/output/PROGRAMS.json"), r#"{"programs":[]}"#);
        let home = builds.join("agy-export-home");
        write(&home.join("roce/x"), "x");
        let stale = builds.join("stale-build");
        write(&stale.join("roles/sm120/manifest.json"), r#"{"sm":"other"}"#);
        let deep = builds.join("deep-copy");
        write(&deep.join("a/b/c/d/manifest.json"), r#"{"sm":120}"#);
        // Named through a symlink: caches/builds/alias -> aliased-packet.
        let aliased = builds.join("aliased-packet");
        write(&aliased.join("kit/f"), "x");
        std::os::unix::fs::symlink("aliased-packet", builds.join("alias")).unwrap();
        let current = builds.join("placement-inputs/cand-agy-step5319-5afeb1d57a4a");
        write(&current.join("INPUTS.json"), &serde_json::json!({
            "pmul_aot_inputs": { "sm120": sha(&pmul.join("roles/sm120/manifest.json")), "sm121": sha(&pmul.join("roles/sm121/manifest.json")) },
            "exports": [{ "stage0_inputs": { "identity": { "environment": [["HOME", home.join("roce").display().to_string()], ["KIT", builds.join("alias/kit/f").display().to_string()]] } } }],
        }).to_string());
        std::os::unix::fs::symlink("cand-agy-step5319-5afeb1d57a4a", builds.join("placement-inputs/current")).unwrap();
        write(&builds.join("v4-placement-inputs/cand-old/INPUTS.json"), &serde_json::json!({ "pmul_aot_inputs": { "worker_union": sha(&worker.join("kit121/output/PROGRAMS.json")).to_uppercase() } }).to_string());
        // A file that no longer exists, named through a symlink to another packet, still keeps that packet.
        let aliased2 = builds.join("aliased-packet-2");
        write(&aliased2.join("kit/f"), "x");
        std::os::unix::fs::symlink("aliased-packet-2", builds.join("alias2")).unwrap();
        write(&builds.join("v4-placement-inputs/cand-gone/INPUTS.json"), &serde_json::json!({ "env": [builds.join("alias2/kit/gone/missing.o").display().to_string()] }).to_string());
        write(&builds.join("placement-inputs/staging-x/notes.txt"), "not a publication");
        for dir in [&pmul, &worker, &home, &stale, &deep, &aliased, &aliased2] {
            let mut all: Vec<PathBuf> = vec![dir.to_path_buf()];
            let mut i = 0;
            while i < all.len() {
                if all[i].is_dir() {
                    all.extend(std::fs::read_dir(&all[i]).unwrap().map(|e| e.unwrap().path()));
                }
                i += 1;
            }
            for p in all.iter().rev() {
                age(p, 10);
            }
        }

        let why = |p: &Path| LiveContext::load(&ws, &conn, &quiet(), false).unwrap().candidate(&ws, &conn, "builds", p, None).live_reasons;
        let pmul_why = why(&pmul);
        assert!(pmul_why.iter().any(|r| r.contains("roles/sm120/manifest.json") && r.contains("placement-inputs/cand-agy-step5319-5afeb1d57a4a (current) (pmul_aot_inputs.sm120)")), "{pmul_why:?}");
        assert!(pmul_why.iter().any(|r| r.contains("pmul_aot_inputs.sm121")), "{pmul_why:?}");
        assert!(why(&worker).iter().any(|r| r.contains("kit121/output/PROGRAMS.json") && r.contains("v4-placement-inputs/cand-old (pmul_aot_inputs.worker_union)")), "{:?}", why(&worker));
        assert!(why(&home).iter().any(|r| r.contains("used by placement-inputs publication placement-inputs/cand-agy-step5319-5afeb1d57a4a (current)")), "{:?}", why(&home));
        assert!(why(&aliased).iter().any(|r| r.contains("used by placement-inputs publication") && r.contains("aliased-packet/kit/f")), "{:?}", why(&aliased));
        assert!(why(&aliased2).iter().any(|r| r.contains("v4-placement-inputs/cand-gone") && r.contains("aliased-packet-2/kit/gone/missing.o")), "{:?}", why(&aliased2));
        assert_eq!(resolve_existing_prefix(&builds.join("alias2/kit/gone/missing.o")), Some(aliased2.join("kit/gone/missing.o")));
        assert_eq!(resolve_existing_prefix(Path::new("relative")), None);
        assert!(why(&stale).is_empty() && why(&deep).is_empty(), "{:?} {:?}", why(&stale), why(&deep));

        let actor = Actor::new(&ws, "operator-ui", None).unwrap();
        let rep = apply(&ws, &conn, "h", &["builds"], 3, &actor, &quiet()).unwrap();
        let mut removed: Vec<String> = rep.removed.iter().map(|r| r.path.clone()).collect();
        removed.sort();
        assert_eq!(removed, vec![deep.display().to_string(), stale.display().to_string()], "failed: {:?}", rep.failed);
        assert!(pmul.is_dir() && worker.is_dir() && home.is_dir() && aliased.is_dir() && aliased2.is_dir());

        // A publication that cannot be read: every cache folder is kept, and nothing is removed.
        write(&stale.join("f"), "x");
        age(&stale.join("f"), 10);
        age(&stale, 10);
        for (bad, why_bad) in [("{ not json", "not JSON"), (r#"{"pmul_aot_inputs":{"sm120":"abc"}}"#, "not a sha256"),
                               (r#"{"pmul_aot_inputs":["abc"]}"#, "an array"), (r#"{"pmul_aot_inputs":null}"#, "null"), (r#"{"pmul_aot_inputs":"abc"}"#, "a string")] {
            write(&builds.join("v4-placement-inputs/cand-broken/INPUTS.json"), bad);
            let r = why(&stale);
            assert!(r.iter().any(|x| x.starts_with("placement-inputs publications could not be read (fail closed)") && x.contains("cand-broken")), "{why_bad}: {r:?}");
            let rep = apply(&ws, &conn, "h", &["builds"], 3, &actor, &quiet()).unwrap();
            assert!(rep.removed.is_empty() && stale.is_dir(), "{why_bad}");
        }
        // Paths outside the cache root are not affected by it.
        assert!(why(&ws.work_dir).iter().all(|r| !r.contains("placement-inputs")));
    }

    #[test]
    fn test_item670_freeze_and_external_evidence() {
        use sha2::{Digest, Sha256};
        use std::fs;
        let _serial = one_at_a_time();
        let (_t, ws, conn) = scratch_ws(false);
        let builds = ws.caches_dir.join("builds");
        let sets = builds.join("placement-sets/sets");
        let pending = sets.join(".pending-x");
        let key = "a".repeat(32);
        let worker = builds.join("custom-worker");
        let fork = builds.join("fork-ABCDEF01-objects");
        let stale = builds.join("unrelated");
        for dir in [&pending, &worker, &fork, &stale] {
            fs::create_dir_all(dir).unwrap();
            age(dir, 10);
        }
        for name in ["placement-inputs", "v4-placement-inputs", "placement-groups", "placement-sets", "pmul399-packet"] {
            let path = builds.join(name);
            fs::create_dir_all(&path).unwrap();
            assert!(hard_protected(&ws, &Ok(vec![]), &path.join("staging/child")).is_some(), "{name}");
        }
        let marker = pending.join("SET.json");
        let digest = format!("{:x}", Sha256::digest(b"{}"));
        let manifest = worker.join("PROGRAMS.json");
        fs::write(&manifest, "{}").unwrap();
        age(&manifest, 10);
        age(&worker, 10);
        let data = serde_json::json!({
            "schema": 1, "required_features": [], "revision": "abcdef01".repeat(5),
            "set_xxh128": key, "pmul_aot_inputs": {
                "sm120": "b".repeat(64), "sm121": "c".repeat(64), "worker_union": digest
            }
        });
        let load = || load_publication_refs(&ws.caches_dir);
        fs::write(sets.join(format!(".{key}.lock")), "").unwrap();
        assert!(load().unwrap().shas.is_empty());
        fs::write(&marker, "{").unwrap();
        assert!(load().unwrap().shas.is_empty());
        fs::write(&marker, "{broken").unwrap();
        assert!(load().unwrap().shas.is_empty());
        for bad in [data.to_string().replace(r#""schema":1"#, r#""schema":2"#),
                    data.to_string().replace("worker_union", "unknown"),
                    data.to_string().replace(&digest, "abc"),
                    data.to_string().replace(r#""schema":1"#, r#""schema":1,"schema":1"#)] {
            fs::write(&marker, &bad).unwrap();
            assert!(load().is_err(), "{bad}");
        }
        fs::remove_file(&marker).unwrap();
        std::os::unix::fs::symlink(&manifest, &marker).unwrap();
        assert!(load().is_err());
        fs::remove_file(&marker).unwrap();
        fs::write(&marker, data.to_string()).unwrap();
        let refs = load().unwrap();
        assert!(refs.reasons(&worker).iter().any(|r| r.contains("placement publication or set placement-sets/sets/.pending-x") && r.contains("worker_union")));
        assert!(!refs.reasons(&fork).is_empty());
        fs::rename(&pending, sets.join(&key)).unwrap();
        let actor = Actor::new(&ws, "operator-ui", None).unwrap();
        apply(&ws, &conn, "h", &["builds"], 3, &actor, &quiet()).unwrap();
        assert!(worker.exists() && fork.exists() && !stale.exists());

        let sealed = sets.join(key).join("SET.json");
        let valid = data.to_string();
        for bad in [valid.replace("{", r#"{"schema":1,"schema":1,"#),
                    valid.replace(r#""schema":1"#, r#""schema":2"#),
                    valid.replace("worker_union", "other"), valid.replace(&digest, "abc"),
                    valid.replace(&"a".repeat(32), &"b".repeat(32)),
                    valid.replace("[]", r#"["unknown"]"#)] {
            fs::write(&sealed, &bad).unwrap();
            assert!(load().is_err(), "{bad}");
        }
        fs::remove_file(&sealed).unwrap();
        assert!(load().is_err());
        std::os::unix::fs::symlink(&manifest, &sealed).unwrap();
        assert!(load().is_err());
        fs::create_dir(&stale).unwrap();
        age(&stale, 10);
        apply(&ws, &conn, "h", &["builds"], 3, &actor, &quiet()).unwrap();
        assert!(stale.exists());
    }

    /// Container mounts: a mount of the repo, state or cache root (or above them) is broad context and
    /// keeps nothing under it, running or not. A running container's narrower mount keeps its source,
    /// what is under it and every folder above it; a stopped container's keeps only its source and
    /// what is under it. Each reason names the container.
    #[test]
    fn test_item265_container_mounts_broad_running_and_stopped() {
        let _serial = one_at_a_time();
        let (t, ws, conn) = scratch_ws(false);
        let x = ws.caches_dir.join("builds/x");
        std::fs::create_dir_all(x.join("sub")).unwrap();
        let (x, sub) = (x.canonicalize().unwrap(), x.join("sub").canonicalize().unwrap());
        let bin = t.path().join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        let container = |name: &str, running: bool, mounts: Vec<PathBuf>| -> Vec<String> {
            let docker = fake_docker(&bin, name, &[("0123456789abcdef0123", name, running, mounts)]);
            let ctx = LiveContext::load(&ws, &conn, &Probes { docker, ..quiet() }, false).unwrap();
            reasons(&ctx, &ws, &conn, "builds", &x).into_iter().filter(|r| r.contains("container")).collect()
        };
        let root = ws.repo_root.canonicalize().unwrap();
        // Broad mounts keep nothing: a stopped or running container mounting the repo root (read-only,
        // as duel containers do), the state root, the cache root or a folder above them.
        assert_eq!(container("stopped-repo", false, vec![root.clone()]), Vec::<String>::new());
        for (i, broad) in [root.clone(), ws.state_dir.clone(), ws.caches_dir.clone(), root.parent().unwrap().to_path_buf(), PathBuf::from("/")].into_iter().enumerate() {
            assert_eq!(container(&format!("running-broad-{i}"), true, vec![broad.clone()]), Vec::<String>::new(), "{}", broad.display());
        }
        // A running container mounting builds/x keeps it, and names itself; the same container with the
        // read-only repo-root mount as well still keeps it through the narrow mount only.
        let r = container("running-x", true, vec![x.clone()]);
        assert_eq!(r, vec![format!("container mount {} (running-x 0123456789ab, running)", x.display())]);
        let r = container("running-both", true, vec![root.clone(), x.clone()]);
        assert_eq!(r, vec![format!("container mount {} (running-both 0123456789ab, running)", x.display())]);
        // A running container mounting builds/x/sub keeps builds/x (removing it would remove the mount).
        let r = container("running-sub", true, vec![sub.clone()]);
        assert_eq!(r, vec![format!("container mount {} (running-sub 0123456789ab, running)", sub.display())]);
        // A stopped container keeps its own mount and what is under it, never a folder above it.
        assert_eq!(container("stopped-sub", false, vec![sub.clone()]), Vec::<String>::new());
        let r = container("stopped-x", false, vec![x.clone()]);
        assert_eq!(r, vec![format!("container mount {} (stopped-x 0123456789ab, stopped)", x.display())]);
        let builds = ws.caches_dir.join("builds").canonicalize().unwrap();
        let r = container("stopped-builds", false, vec![builds.clone()]);
        assert_eq!(r, vec![format!("container mount {} (stopped-builds 0123456789ab, stopped)", builds.display())]);
        // Unrelated mounts keep nothing.
        assert!(container("running-other", true, vec![t.path().join("elsewhere"), ws.caches_dir.join("builds/x-2")]).is_empty());
        // The whole plan: with only broad and stopped-above mounts, builds/x is a candidate again.
        age(&sub, 10);
        age(&x, 10);
        let docker = fake_docker(&bin, "docker-plan", &[
            ("aaaaaaaaaaaaaaaa", "duel", true, vec![root.clone()]),
            ("bbbbbbbbbbbbbbbb", "old-wip", false, vec![root.clone(), sub.clone()]),
        ]);
        let preview = plan(&ws, &conn, "h", &["builds"], 72, &Probes { docker, ..quiet() }).unwrap();
        let c = preview.categories["builds"].iter().find(|c| c.path == x.display().to_string()).expect("builds/x listed");
        assert!(!c.live, "{:?}", c.live_reasons);
    }

    /// kache: the preview is sized by what kache can free on disk (at most its private bytes), and
    /// an apply reports the disk bytes kache says it reclaimed. A gc that reclaims nothing is listed
    /// as skipped with kache's own result and its next suggestion, never as removed.
    #[test]
    fn test_item265_kache_reports_what_it_reclaimed() {
        let _serial = one_at_a_time();
        let (_t, ws, conn) = scratch_ws(false);
        let arch = std::env::consts::ARCH;
        let store = ws.caches_dir.join("kache").join(arch);
        std::fs::create_dir_all(&store).unwrap();
        let tools = ws.caches_dir.join("tools").join(arch);
        std::fs::create_dir_all(&tools).unwrap();
        let next = r#"[{"argv":["kache","clean","--tracked","--stale","14d","--dry-run"],"why":"tracked build outputs still hold blocks"}]"#;
        let set_kache = |private: u64, reclaimed: u64| {
            let gc = format!(r#"{{"schema_version":1,"command":"gc","success":true,"skipped":{},"entries":2,"entries_dropped":{},"store_bytes_removed":0,"disk_bytes_reclaimed":{reclaimed},"next":{next}}}"#,
                reclaimed == 0, u64::from(reclaimed > 0));
            let stats = format!(r#"{{"disk":{{"store_bytes":5000,"disk_private_bytes":{private},"cloned_into_targets_bytes":{}}},"next":{next}}}"#, 5000 - private);
            let list = r#"{"entries":[{"size":1234,"last_accessed":"2026-01-01 00:00:00"},{"size":99,"last_accessed":"2999-01-01 00:00:00"}]}"#;
            fake(&tools, "kache", &format!("case \"$1\" in list) echo '{list}';; stats) echo '{stats}';; gc) echo '{gc}';; esac"));
        };
        let actor = Actor::new(&ws, "operator-ui", None).unwrap();
        let notes = |c: &Candidate| c.notes.join("; ");

        // Sized by private bytes (500), not by the 1234 bytes of unused entries; kache's hint is shown.
        set_kache(500, 0);
        let preview = plan(&ws, &conn, "h", &["kache"], 72, &quiet()).unwrap();
        let c = &preview.categories["kache"][0];
        assert_eq!((c.bytes, c.live), (500, false), "{c:?}");
        assert!(notes(c).contains("1.2 KiB") && notes(c).contains("kache suggests next: kache clean --tracked --stale 14d --dry-run"), "{c:?}");

        // kache reclaims 0: reported as 0 and skipped, with its result and hint; the audit row says 0.
        let rep = apply(&ws, &conn, "h", &["kache"], 72, &actor, &quiet()).unwrap();
        assert!(rep.removed.is_empty() && rep.failed.is_empty(), "{:?} {:?}", rep.removed, rep.failed);
        assert_eq!(rep.skipped.len(), 1);
        let s = &rep.skipped[0];
        assert_eq!((s.kind.as_str(), s.bytes), ("kache", 0));
        assert!(notes(s).contains("kache gc reclaimed 0 B on disk (skipped=true, entries dropped 0; the preview estimated at most 500 B)"), "{s:?}");
        assert!(notes(s).contains("kache suggests next: kache clean --tracked --stale 14d --dry-run"), "{s:?}");
        let row = &audit(&conn, Some("h"), 1).unwrap()[0];
        assert_eq!((row["bytes"].as_u64(), row["planned_bytes"].as_u64()), (Some(0), Some(500)), "{row:#}");
        assert!(row["result"].as_str().unwrap().starts_with("skipped: kache gc reclaimed 0 B"), "{row:#}");
        assert_eq!(row["kache"]["skipped"], true);

        // kache reclaims 321: removed shows 321, the bytes freed, not the preview's 500.
        set_kache(500, 321);
        let rep = apply(&ws, &conn, "h", &["kache"], 72, &actor, &quiet()).unwrap();
        assert_eq!(rep.removed.iter().map(|r| (r.kind.as_str(), r.bytes)).collect::<Vec<_>>(), vec![("kache", 321)], "{:?}", rep.skipped);
        assert_eq!(audit(&conn, Some("h"), 1).unwrap()[0]["bytes"].as_u64(), Some(321));

        // No private bytes at all: kept with the reason and hint, and kache gc is not run.
        set_kache(0, 0);
        let preview = plan(&ws, &conn, "h", &["kache"], 72, &quiet()).unwrap();
        let c = &preview.categories["kache"][0];
        assert!(c.live && c.bytes == 0, "{c:?}");
        assert!(c.live_reasons[0].starts_with("kache can free nothing on disk now") && c.live_reasons[0].contains("kache clean --tracked"), "{c:?}");
        let rows = audit(&conn, Some("h"), 10).unwrap().len();
        let rep = apply(&ws, &conn, "h", &["kache"], 72, &actor, &quiet()).unwrap();
        assert!(rep.removed.is_empty() && rep.skipped.len() == 1 && audit(&conn, Some("h"), 10).unwrap().len() == rows);

        // A gc result without the reclaimed bytes is a failure, not a removal.
        fake(&tools, "kache", &format!(r#"case "$1" in list) echo '{{"entries":[{{"size":7,"last_accessed":"2026-01-01 00:00:00"}}]}}';; stats) echo '{{"disk":{{"disk_private_bytes":7}}}}';; gc) echo '{{"entries_evicted":1}}';; esac"#));
        let rep = apply(&ws, &conn, "h", &["kache"], 72, &actor, &quiet()).unwrap();
        assert!(rep.removed.is_empty() && rep.failed.len() == 1, "{:?}", rep.failed);
        assert!(rep.failed[0]["error"].as_str().unwrap().contains("did not say how many disk bytes"));
    }

    #[test]
    fn worktree_remove_cleans_matching_unused_build_dirs_and_respects_live_and_protected() {
        let _serial = one_at_a_time();
        let (_t, ws, conn) = scratch_ws(false);
        git(&ws.repo_root, &["init", "-b", "dev"]);
        std::fs::write(ws.repo_root.join("README.md"), "hi\n").unwrap();
        git(&ws.repo_root, &["add", "README.md"]);
        git(&ws.repo_root, &["commit", "-m", "init"]);
        let actor = Actor::new(&ws, "agy", None).unwrap();
        let make_wt = |slug: &str| {
            let wt = ws.peers_dir.join("agy/tasks").join(slug);
            std::fs::create_dir_all(wt.parent().unwrap()).unwrap();
            git(&ws.repo_root, &["worktree", "add", "-b", &format!("work/agy/{slug}"), &wt.display().to_string()]);
            wt
        };

        // 1. Removing worktree `feat-123` cleans fresh matching `caches/builds/feat-123` and
        // `caches/builds/agy-feat-123` while leaving unrelated & hard-protected dirs untouched.
        let wt1 = make_wt("feat-123");
        let b_slug = ws.caches_dir.join("builds/feat-123");
        let b_pref = ws.caches_dir.join("builds/agy-feat-123");
        let b_other = ws.caches_dir.join("builds/other-task");
        let b_prot = ws.caches_dir.join("builds/placement-inputs");
        for d in [&b_slug, &b_pref, &b_other, &b_prot] {
            std::fs::create_dir_all(d).unwrap();
            std::fs::write(d.join("artifact.bin"), "x").unwrap();
        }
        remove_worktree(&ws, &conn, &wt1.display().to_string(), false, &actor, &quiet()).unwrap();
        assert!(!wt1.exists());
        assert!(!b_slug.exists(), "matching caches/builds/<slug> should be cleaned");
        assert!(!b_pref.exists(), "matching caches/builds/<peer>-<slug> should be cleaned");
        assert!(b_other.exists(), "unrelated build dir must stay");
        assert!(b_prot.exists(), "hard-protected placement-inputs must stay");

        // 2. If a matching build dir is referenced by an active running job, it is skipped safely
        // without failing worktree removal.
        let wt2 = make_wt("feat-busy");
        let b_busy = ws.caches_dir.join("builds/agy-feat-busy");
        std::fs::create_dir_all(&b_busy).unwrap();
        std::fs::write(b_busy.join("a"), "y").unwrap();
        let now = now_iso();
        conn.execute(
            "INSERT INTO jobs (name, unit_name, host, peer_id, workdir, locks_json, command, log_path, exit_file, status, started_at)
             VALUES ('agy-feat-busy', 'u1.service', 'local', 'agy', ?1, '[]', 'cargo test', '/tmp/l', '/tmp/e', 'running', ?2)",
            params![b_busy.display().to_string(), now],
        )
        .unwrap();
        remove_worktree(&ws, &conn, &wt2.display().to_string(), false, &actor, &quiet()).unwrap();
        assert!(!wt2.exists());
        assert!(b_busy.exists(), "build dir held by running job must NOT be deleted");
    }
}
