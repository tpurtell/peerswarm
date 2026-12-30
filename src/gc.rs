use crate::config::{local_hostname_short, Workspace};
use crate::db::log_event;
use crate::models::now_iso;
use crate::proc_util::{pids_using_paths_strict_with_container_mounts, ContainerMountMap, MountTable};
use crate::state::{list_worktrees, WorktreeStatus};
use anyhow::{bail, Result};
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant, SystemTime};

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

/// One bind mount of a container, as `docker inspect` reports it.
struct DockerMountEntry {
    source: PathBuf,
    destination: Option<PathBuf>,
}

/// Verified PeerSwarm placement-export container provenance from `scripts/build/cuteafd-dev.sh`
/// + `scripts/lib/peerswarm-ephemeral.sh`.
///
/// Verified env/label contract on real placement export containers:
/// - `Config.Env` contains `PEERSWARM_PLACEMENT_ADMISSION=<non-empty receipt>` (note:
///   `cuteafd-dev.sh` does NOT inject `PEERSWARM_JOB_ID` into `Config.Env`).
/// - `Config.Labels` (from `peerswarm_ephemeral_prepare`) contains:
///   `io.peerswarm.managed=ephemeral-job`, `io.peerswarm.workspace=<64-hex>`,
///   `io.peerswarm.job_id=<positive int>`, `io.peerswarm.generation=<32-hex>`, and
///   `io.peerswarm.unit=<unit ending in -r1-<gen>.service>`.
/// - `Name` equals `cuteafd-placement-<job_id>-<generation>`.
///
/// At evaluation time, `is_verified_placement_export` also requires `workspace` to match this
/// workspace's `ephemeral::workspace_id` and `(job_id, unit, generation)` to match an active
/// `jobs` row in SQLite (`status IN ('running', 'staging', 'dispatching')`).
struct PlacementIdentity {
    job_id: i64,
    generation: String,
    unit: String,
    workspace: String,
}

/// One container inspected from `docker ps -a` + `docker inspect`, with its mounts,
/// active/running state, working directory, placement-export provenance, labels, and
/// command-line/env reference text.
struct DockerContainer {
    id: String,
    short_id: String,
    name: String,
    /// True for `running`, `paused`, `restarting`, `created`, or `removing` (all non-exited/dead
    /// states, aligned with CuteAFD's cache-gc fail-closed policy).
    active: bool,
    /// True strictly when running/paused/restarting (excludes `created` and `removing`).
    running: bool,
    state_label: &'static str,
    working_dir: Option<PathBuf>,
    placement_identity: Option<PlacementIdentity>,
    mounts: Vec<DockerMountEntry>,
    labels: Vec<(String, String)>,
    ref_text: String,
}

enum DockerMountState {
    Containers(Vec<DockerContainer>),
    Unavailable(String),
}

/// Cheap per-item Docker liveness fingerprint: sorted `(lowercase_id, lowercase_state)` rows from
/// `docker ps -a --no-trunc --format '{{.ID}} {{.State}}'`. Returns `Ok(None)` only when the
/// `docker` binary is not installed (`NotFound`).
fn docker_ps_snapshot(docker: &str) -> Result<Option<Vec<(String, String)>>, String> {
    let Some(out) = run_probe(docker, &["ps", "-a", "--no-trunc", "--format", "{{.ID}} {{.State}}"])? else {
        return Ok(None);
    };
    let mut rows = Vec::new();
    for line in out.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let mut parts = trimmed.split_whitespace();
        let id = parts.next().unwrap().to_ascii_lowercase();
        let state = parts.next().map(|s| s.to_ascii_lowercase()).unwrap_or_default();
        if parts.next().is_some() {
            return Err(format!("unexpected docker ps output line: {trimmed:?}"));
        }
        rows.push((id, state));
    }
    rows.sort();
    Ok(Some(rows))
}

fn is_ghost_tolerable_docker_state(state: &str) -> bool {
    state.eq_ignore_ascii_case("exited") || state.eq_ignore_ascii_case("dead")
}

/// True only when `run_probe(docker, ...)` exited normally with a non-zero exit code whose stderr
/// reports a missing Docker object/container (`no such object` or `no such container`). Spawn
/// failures, signal kills (`exited None:`), and unrelated daemon/permission errors return `false`.
fn is_docker_missing_object_error(docker: &str, err: &str) -> bool {
    let Some(rest) = err.strip_prefix(docker) else {
        return false;
    };
    let Some(after_exited) = rest.strip_prefix(" exited Some(") else {
        return false;
    };
    let Some((code_str, stderr)) = after_exited.split_once("): ") else {
        return false;
    };
    if code_str.parse::<i32>().is_err() {
        return false;
    }
    let lower = stderr.to_ascii_lowercase();
    lower.contains("no such object") || lower.contains("no such container")
}

/// Inspect a slice of unique `(id, ghost_tolerable)` containers.
///
/// Keeps the single-batch `docker inspect <all ids>` happy path unchanged. When a batch fails with
/// a missing-object error and contains at least one `exited`/`dead` container, bisects the slice
/// until every healthy subset parses cleanly from exit-0 JSON and every missing container is
/// checked individually: only `exited`/`dead` containers with a missing-object error are skipped;
/// any non-exited/non-dead state, non-missing error, vanished binary, or malformed JSON fails
/// closed.
fn inspect_docker_batch(
    docker: &str,
    items: &[(&str, bool)],
    out: &mut Vec<DockerContainer>,
) -> Result<(), String> {
    if items.is_empty() {
        return Ok(());
    }
    let mut args = Vec::with_capacity(items.len() + 1);
    args.push("inspect");
    args.extend(items.iter().map(|(id, _)| *id));
    match run_probe(docker, &args) {
        Ok(Some(raw)) => {
            let parsed = parse_docker_inspect(&raw)
                .map_err(|e| format!("docker inspect output unreadable: {e}"))?;
            out.extend(parsed);
            Ok(())
        }
        Ok(None) => Err(format!("{docker}: binary not found during inspect")),
        Err(e) => {
            if !is_docker_missing_object_error(docker, &e) {
                return Err(e);
            }
            if items.len() == 1 {
                if items[0].1 {
                    return Ok(());
                }
                return Err(e);
            }
            if !items.iter().any(|(_, tolerated)| *tolerated) {
                return Err(e);
            }
            let mid = items.len() / 2;
            inspect_docker_batch(docker, &items[..mid], out)?;
            inspect_docker_batch(docker, &items[mid..], out)?;
            Ok(())
        }
    }
}

fn inspect_docker_containers(docker: &str, snapshot: &[(String, String)]) -> DockerMountState {
    if snapshot.is_empty() {
        return DockerMountState::Containers(Vec::new());
    }
    let mut unique: Vec<(&str, bool)> = Vec::with_capacity(snapshot.len());
    let mut idx_by_id: HashMap<&str, usize> = HashMap::with_capacity(snapshot.len());
    for (id, state) in snapshot {
        let tolerated = is_ghost_tolerable_docker_state(state);
        if let Some(&idx) = idx_by_id.get(id.as_str()) {
            // If an ID appears with multiple states, fail closed unless every row is exited/dead.
            unique[idx].1 &= tolerated;
        } else {
            idx_by_id.insert(id.as_str(), unique.len());
            unique.push((id.as_str(), tolerated));
        }
    }
    let mut containers = Vec::with_capacity(unique.len());
    match inspect_docker_batch(docker, &unique, &mut containers) {
        Ok(()) => DockerMountState::Containers(containers),
        Err(e) => DockerMountState::Unavailable(e),
    }
}

/// Every container (`docker ps -a`), with its mounts, active state, command/env text, and the
/// `(id, state)` snapshot used for cheap per-item drift checks during `apply_planned`.
fn live_docker_containers(docker: &str) -> (DockerMountState, Option<Vec<(String, String)>>) {
    match docker_ps_snapshot(docker) {
        Ok(None) => (DockerMountState::Containers(Vec::new()), Some(Vec::new())),
        Ok(Some(rows)) => {
            let state = inspect_docker_containers(docker, &rows);
            let snap = if matches!(state, DockerMountState::Unavailable(_)) {
                None
            } else {
                Some(rows)
            };
            (state, snap)
        }
        Err(e) => (DockerMountState::Unavailable(e), None),
    }
}

fn is_lower_hex(s: &str, len: usize) -> bool {
    s.len() == len && s.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn parse_docker_inspect(out: &str) -> Result<Vec<DockerContainer>, String> {
    #[derive(Deserialize)]
    struct Container {
        #[serde(rename = "Id", default)]
        id: String,
        #[serde(rename = "Name", default)]
        name: String,
        #[serde(rename = "Path", default)]
        path: String,
        #[serde(rename = "Args", default)]
        args: Option<Vec<String>>,
        #[serde(rename = "State", default)]
        state: Option<State>,
        #[serde(rename = "Config", default)]
        config: Option<Config>,
        #[serde(rename = "Mounts", default)]
        mounts: Option<Vec<Mount>>,
    }
    #[derive(Deserialize)]
    struct State {
        #[serde(rename = "Status", default)]
        status: String,
        #[serde(rename = "Running", default)]
        running: bool,
        #[serde(rename = "Paused", default)]
        paused: bool,
        #[serde(rename = "Restarting", default)]
        restarting: bool,
    }
    #[derive(Deserialize)]
    struct Config {
        #[serde(rename = "Cmd", default)]
        cmd: Option<Vec<String>>,
        #[serde(rename = "Entrypoint", default)]
        entrypoint: Option<Vec<String>>,
        #[serde(rename = "Env", default)]
        env: Option<Vec<String>>,
        #[serde(rename = "WorkingDir", default)]
        working_dir: String,
        #[serde(rename = "Labels", default)]
        labels: Option<HashMap<String, String>>,
    }
    #[derive(Deserialize)]
    struct Mount {
        #[serde(rename = "Source", default)]
        source: String,
        #[serde(rename = "Destination", default)]
        destination: String,
    }
    let all: Vec<Container> = serde_json::from_str(out).map_err(|e| e.to_string())?;
    let mut v = Vec::with_capacity(all.len());
    for c in all {
        let status_lower = c
            .state
            .as_ref()
            .map(|s| s.status.trim().to_ascii_lowercase())
            .unwrap_or_default();
        let running = c.state.as_ref().is_some_and(|s| {
            s.running
                || s.paused
                || s.restarting
                || matches!(status_lower.as_str(), "running" | "paused" | "restarting")
        });
        let active = running || matches!(status_lower.as_str(), "created" | "removing");
        let state_label = if !active {
            "stopped"
        } else if status_lower == "created" {
            "created"
        } else if status_lower == "removing" {
            "removing"
        } else {
            "running"
        };
        let name = c.name.trim_start_matches('/').to_string();
        let id = c.id.trim().to_ascii_lowercase();
        let short_id: String = id.chars().take(12).collect();
        let mut mounts = Vec::new();
        for m in c.mounts.unwrap_or_default().into_iter().filter(|m| !m.source.is_empty()) {
            let p = PathBuf::from(&m.source);
            let source = resolve_existing_prefix(&p).unwrap_or(p);
            let destination = if !m.destination.is_empty() && Path::new(&m.destination).is_absolute() {
                Some(PathBuf::from(&m.destination))
            } else {
                None
            };
            mounts.push(DockerMountEntry { source, destination });
        }
        let mut parts: Vec<String> = Vec::new();
        if !c.path.is_empty() {
            parts.push(c.path);
        }
        if let Some(args) = c.args {
            parts.extend(args.into_iter().filter(|s| !s.is_empty()));
        }
        let mut working_dir = None;
        let mut has_nonempty_placement_admission = false;
        let mut labels_map: Option<HashMap<String, String>> = None;
        if let Some(cfg) = c.config {
            if let Some(ep) = cfg.entrypoint {
                parts.extend(ep.into_iter().filter(|s| !s.is_empty()));
            }
            if let Some(cmd) = cfg.cmd {
                parts.extend(cmd.into_iter().filter(|s| !s.is_empty()));
            }
            if let Some(env) = cfg.env {
                for entry in env.into_iter().filter(|s| !s.is_empty()) {
                    if let Some(val) = entry.strip_prefix("PEERSWARM_PLACEMENT_ADMISSION=") {
                        if !val.trim().is_empty() {
                            has_nonempty_placement_admission = true;
                        }
                    }
                    parts.push(entry);
                }
            }
            if !cfg.working_dir.is_empty() {
                if Path::new(&cfg.working_dir).is_absolute() {
                    working_dir = Some(PathBuf::from(&cfg.working_dir));
                }
                parts.push(cfg.working_dir);
            }
            labels_map = cfg.labels;
        }
        let placement_identity = if has_nonempty_placement_admission {
            labels_map.as_ref().and_then(|ls| {
                if ls.get("io.peerswarm.managed").map(String::as_str) != Some("ephemeral-job") {
                    return None;
                }
                let workspace = ls.get("io.peerswarm.workspace")?.trim();
                let generation = ls.get("io.peerswarm.generation")?.trim();
                let unit = ls.get("io.peerswarm.unit")?.trim();
                let job_id: i64 = ls.get("io.peerswarm.job_id")?.trim().parse().ok()?;
                if job_id <= 0
                    || !is_lower_hex(workspace, 64)
                    || !is_lower_hex(generation, 32)
                    || crate::ephemeral::generation(unit) != Some(generation)
                    || name != format!("cuteafd-placement-{job_id}-{generation}")
                {
                    return None;
                }
                Some(PlacementIdentity {
                    job_id,
                    generation: generation.to_string(),
                    unit: unit.to_string(),
                    workspace: workspace.to_string(),
                })
            })
        } else {
            None
        };
        let mut labels: Vec<(String, String)> = labels_map
            .unwrap_or_default()
            .into_iter()
            .filter(|(_, val)| !val.is_empty())
            .collect();
        labels.sort();
        for (k, val) in &labels {
            parts.push(format!("{k}={val}"));
        }
        let ref_text = parts.join("\n");
        v.push(DockerContainer {
            id,
            short_id,
            name,
            active,
            running,
            state_label,
            working_dir,
            placement_identity,
            mounts,
            labels,
            ref_text,
        });
    }
    Ok(v)
}

fn is_verified_placement_export(
    c: &DockerContainer,
    workspace_id: &str,
    active_jobs: &HashMap<i64, String>,
) -> bool {
    if !c.running {
        return false;
    }
    let Some(pid) = &c.placement_identity else {
        return false;
    };
    if pid.workspace != workspace_id {
        return false;
    }
    active_jobs
        .get(&pid.job_id)
        .is_some_and(|u| u == &pid.unit && crate::ephemeral::generation(u) == Some(pid.generation.as_str()))
}

/// True iff mount `m` of container `c` is relaxed as a broad context mount rather than
/// blanket-protecting all candidates underneath it.
///
/// Unified fail-closed broad-mount policy (Review #2918 I3 + N1 + N3 + Review #2922 `created`
/// parity):
/// - Broad/ancestor roots cover `repo_root`, `peerswarm.state`, `caches`, `caches/builds`, `work`,
///   and any ancestor directory above them.
/// - **Active** containers (`running`, `paused`, `restarting`, `created`, `removing`) fail closed
///   and blanket-protect EVERY candidate underneath any broad/ancestor mount — including
///   `work/scratch/*` (`tmp`) whenever a dev container mounts `work` (safe > risky, N3) — EXCEPT
///   positively verified running `cuteafd-placement-<job_id>-<gen>` export containers whose
///   `PEERSWARM_PLACEMENT_ADMISSION` is non-empty, whose `io.peerswarm.*` labels match this
///   workspace and an active SQLite `jobs` row, and whose `WorkingDir` lies outside the mount
///   destination.
/// - **Stopped** containers (`exited`, `dead`) relax broad mounts so they do not blanket-protect
///   unrelated siblings, while still protecting narrow mounts and their specific translated
///   `WorkingDir`/relative/`Entrypoint`/`Cmd`/`Env`/`Path`/`Args` references.
fn is_broad_mount_for_container(
    c: &DockerContainer,
    m: &DockerMountEntry,
    broad_roots: &[PathBuf],
    workspace_id: &str,
    active_jobs: &HashMap<i64, String>,
) -> bool {
    if !broad_roots.iter().any(|b| b.starts_with(&m.source)) {
        return false;
    }
    if !c.active {
        return true;
    }
    if is_verified_placement_export(c, workspace_id, active_jobs) {
        let wd_inside_mount = match (&c.working_dir, &m.destination) {
            (Some(wd), Some(dst)) if dst != Path::new("/") => wd.starts_with(dst),
            (_, None) => true,
            _ => false,
        };
        return !wd_inside_mount;
    }
    false
}

/// Why container `c` keeps `canon`, if it does. Narrow mounts (and broad/ancestor mounts on
/// unverified active containers) keep their source, anything under it, AND any candidate ancestor
/// above it — for BOTH running and stopped containers (#1355; aligned with `cache-gc`'s
/// `related(target, source)` on `stopped_mounts`, so deleting a worktree/build/task-cache never
/// destroys a stopped container's mounted subdirectory). When a broad mount is relaxed (stopped
/// containers or verified running placement export containers), explicit references to `canon`
/// in `Path`, `Args`, `Entrypoint`, `Cmd`, `Env`, `WorkingDir`, or `Labels` (direct host path,
/// workspace-relative path, distinctive basename in labels, translated through the broad mount's
/// destination, or relative to a `WorkingDir` inside the broad mount) still protect `canon`.
#[allow(clippy::too_many_arguments)]
fn container_reasons(
    c: &DockerContainer,
    canon: &Path,
    canon_str: &str,
    rel_paths: &[&str],
    matchable_basename: Option<&str>,
    broad_roots: &[PathBuf],
    workspace_id: &str,
    active_jobs: &HashMap<i64, String>,
) -> Vec<String> {
    let mut out = Vec::new();
    let mut add = |r: String| {
        if !out.contains(&r) {
            out.push(r);
        }
    };
    let label = if c.name.is_empty() { "unnamed" } else { &c.name };
    let state = c.state_label;
    for m in &c.mounts {
        if is_broad_mount_for_container(c, m, broad_roots, workspace_id, active_jobs) {
            continue;
        }
        let hit = canon.starts_with(&m.source) || m.source.starts_with(canon);
        if hit {
            add(format!("container mount {} ({} {}, {})", m.source.display(), label, c.short_id, state));
        }
    }
    if let Some(name) = matchable_basename {
        for (k, val) in &c.labels {
            if mentions(val, name) {
                add(format!("container label {k}={val} ({label} {}, {state})", c.short_id));
            }
        }
    }
    if !c.ref_text.is_empty() {
        if mentions(&c.ref_text, canon_str) {
            add(format!("container ref {} ({} {}, {})", canon_str, label, c.short_id, state));
        }
        for rel in rel_paths {
            if mentions_relative(&c.ref_text, rel) {
                add(format!("container ref {} ({} {}, {})", rel, label, c.short_id, state));
            }
        }
        for m in &c.mounts {
            if !is_broad_mount_for_container(c, m, broad_roots, workspace_id, active_jobs) {
                continue;
            }
            let Some(dst) = &m.destination else { continue };
            if dst == Path::new("/") {
                continue;
            }
            if let Ok(rel) = canon.strip_prefix(&m.source) {
                if rel.as_os_str().is_empty() {
                    continue;
                }
                let mapped = dst.join(rel);
                if let Some(mapped_str) = mapped.to_str() {
                    if mentions(&c.ref_text, mapped_str) {
                        add(format!(
                            "container ref {} via mount {} -> {} ({} {}, {})",
                            mapped_str,
                            m.source.display(),
                            dst.display(),
                            label,
                            c.short_id,
                            state
                        ));
                    }
                }
                if let Some(wd) = &c.working_dir {
                    if wd.starts_with(dst) {
                        if let Ok(rel_wd) = mapped.strip_prefix(wd) {
                            if !rel_wd.as_os_str().is_empty() {
                                if let Some(rel_wd_str) = rel_wd.to_str() {
                                    if mentions_relative(&c.ref_text, rel_wd_str) {
                                        add(format!(
                                            "container ref {} via WorkingDir {} ({} {}, {})",
                                            rel_wd_str,
                                            wd.display(),
                                            label,
                                            c.short_id,
                                            state
                                        ));
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    out
}

/// Build the container-ID -> `(container_dst, host_src)` map for active containers with relaxed
/// broad mounts so `/proc` scans can translate container-internal `cwd`/`fd` paths back to host
/// candidates. When any relaxed broad mount exists, also record known active snapshot containers
/// with empty broad-mount lists so `proc_util` distinguishes known narrow-mount containers from
/// unmapped/unknown runtimes (podman/containerd/DinD/post-snapshot) that must fail closed.
fn running_container_broad_mounts(
    docker: &DockerMountState,
    broad_roots: &[PathBuf],
    workspace_id: &str,
    active_jobs: &HashMap<i64, String>,
) -> ContainerMountMap {
    let mut map = ContainerMountMap::new();
    let DockerMountState::Containers(cs) = docker else {
        return map;
    };
    let mut has_any_broad = false;
    let mut active_ids = Vec::new();
    for c in cs {
        if !c.active || c.id.len() != 64 || !c.id.bytes().all(|b| b.is_ascii_hexdigit()) {
            continue;
        }
        active_ids.push(c.id.clone());
        let mut pairs = Vec::new();
        for m in &c.mounts {
            if !is_broad_mount_for_container(c, m, broad_roots, workspace_id, active_jobs) {
                continue;
            }
            let Some(dst) = &m.destination else { continue };
            if dst == Path::new("/") {
                continue;
            }
            pairs.push((dst.clone(), m.source.clone()));
        }
        if !pairs.is_empty() {
            has_any_broad = true;
            map.insert(c.id.clone(), pairs);
        }
    }
    if has_any_broad {
        for id in active_ids {
            map.entry(id).or_default();
        }
    }
    map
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
    "dev-targets", "cache", "rollout-backups",
];
pub(crate) const REMNANT: &str = "missing .git entry (use worktree remove to archive the entire directory)";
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
    /// Match distinctive basenames and feature branch names inside `text`.
    match_basename: bool,
    /// Soft reference (item prose/comments, subagent briefs, finished jobs of active/blocked items):
    /// protects during automated `gc`, but ignored by explicit `worktree remove` so operators are
    /// not pushed to pass `--force` (which also bypasses live process and container checks).
    soft: bool,
}

/// Precomputed canonical roots and protected trees for `hard_protected` so checking thousands
/// of candidates does not repeat ~45 `canonicalize()` syscalls per path.
struct HardProtectedCache {
    state: PathBuf,
    peers: PathBuf,
    caches: PathBuf,
    builds: PathBuf,
    anchors: Vec<(PathBuf, String)>,
    whole_base: Vec<PathBuf>,
    pins_canon: Result<Vec<PathBuf>, String>,
}

impl HardProtectedCache {
    fn new(ws: &Workspace, pins: &Result<Vec<PathBuf>, String>) -> Self {
        let canon = |x: &Path| x.canonicalize().unwrap_or_else(|_| x.to_path_buf());
        let (state, peers, caches, data) = (
            canon(&ws.state_dir),
            canon(&ws.peers_dir),
            canon(&ws.caches_dir),
            canon(&ws.data_dir),
        );
        let anchors = [
            &ws.repo_root, &ws.peers_dir, &ws.caches_dir, &ws.work_dir,
            &ws.data_dir, &ws.db_path, &ws.config_path, &ws.sessions_path,
        ]
        .into_iter()
        .map(|a| (canon(a), a.display().to_string()))
        .collect();
        let mut whole_base = vec![
            state.join("rollout-backups"),
            state.join("secrets"),
            data.join("gc-archive"),
        ];
        whole_base.extend(PROTECTED_BUILD_STORES.iter().map(|s| caches.join("builds").join(s)));
        whole_base.extend(
            SHARED_CACHE_STORES
                .iter()
                .filter(|s| !matches!(**s, "builds" | "wip-run" | "kache"))
                .map(|s| caches.join(s)),
        );
        let whole_base = whole_base.into_iter().map(|w| canon(&w)).collect();
        let builds = caches.join("builds");
        let mut cache = Self {
            state,
            peers,
            caches,
            builds,
            anchors,
            whole_base,
            pins_canon: Ok(Vec::new()),
        };
        cache.update_pins(pins);
        cache
    }

    fn update_pins(&mut self, pins: &Result<Vec<PathBuf>, String>) {
        let canon = |x: &Path| x.canonicalize().unwrap_or_else(|_| x.to_path_buf());
        self.pins_canon = match pins {
            Ok(v) => Ok(v.iter().map(|w| canon(w)).collect()),
            Err(e) => Err(e.clone()),
        };
    }

    fn check(&self, p: &Path) -> Option<String> {
        if !p.starts_with(&self.state) || p == self.state {
            return Some(format!("outside {}", self.state.display()));
        }
        for (a_canon, a_display) in &self.anchors {
            if a_canon.starts_with(p) {
                return Some(format!("contains {a_display}"));
            }
        }
        if let Ok(rel) = p.strip_prefix(&self.peers) {
            let comps: Vec<_> = rel.components().collect();
            if comps.len() < 3 || comps[1].as_os_str() != "tasks" {
                return Some(format!("only {}/<peer>/tasks/<task> may be removed", self.peers.display()));
            }
        }
        if let Ok(rel) = p.strip_prefix(&self.builds) {
            if rel.components().next().is_some_and(|c| c.as_os_str().to_string_lossy().starts_with("pmul399-")) {
                return Some("protects frozen PMUL packet (#670)".into());
            }
            if rel.components().next().is_some_and(|c| c.as_os_str().to_string_lossy().starts_with("wip-")) {
                return Some("protects a wip.sh instance root (builds/wip-<instance>)".into());
            }
        }
        if let Some(w) = self.whole_base.iter().find(|w| w.starts_with(p) || p.starts_with(w)) {
            return Some(format!("protects {}", w.display()));
        }
        match &self.pins_canon {
            Ok(v) => v
                .iter()
                .find(|w| w.starts_with(p) || p.starts_with(w))
                .map(|w| format!("protects {}", w.display())),
            Err(e) if p.starts_with(&self.caches) => {
                Some(format!("evidence pins unreadable (fail closed): {e}"))
            }
            Err(_) => None,
        }
    }
}

struct LiveContext {
    db_refs: Vec<DbRef>,
    /// Active SQLite jobs (`id -> unit_name`) for placement-export verification (N1).
    active_jobs: HashMap<i64, String>,
    workspace_id: String,
    worktree_tasks: HashMap<String, (String, String)>,
    units: Result<Vec<String>, String>,
    docker: DockerMountState,
    /// Last sorted `(id, state)` snapshot from `docker ps -a --no-trunc --format '{{.ID}} {{.State}}'`.
    /// `None` when Docker inspect failed so the next per-item probe forces a reload.
    docker_snapshot: Option<Vec<(String, String)>>,
    /// Broad/ancestor roots (`repo_root`, `peerswarm.state`, `caches`, `caches/builds`, `work`;
    /// canonical): relaxed for stopped containers and verified running placement export containers,
    /// fail-closed for all other active containers.
    broad_roots: Vec<PathBuf>,
    repo_root: PathBuf,
    caches_root: PathBuf,
    container_broad_mounts: ContainerMountMap,
    mounts: Result<MountTable, String>,
    pr_heads: Option<Result<HashSet<String>, String>>,
    pins: Result<Vec<PathBuf>, String>,
    hard_protected: HardProtectedCache,
    /// Changed within this long: in use (see `recent_window`).
    recent: Duration,
    /// What the placement-inputs publications use (#471), or why they could not be read.
    /// `None` only when the caller's requested kinds cannot touch `caches_root`.
    publications: Option<Result<PublicationRefs, String>>,
}

impl LiveContext {
    fn load(ws: &Workspace, conn: &Connection, probes: &Probes, want_prs: bool) -> Result<Self> {
        Self::load_with_options(ws, conn, probes, want_prs, true)
    }

    fn load_for_kinds(ws: &Workspace, conn: &Connection, probes: &Probes, kinds: &[&str]) -> Result<Self> {
        let want_prs = kinds.contains(&"worktrees");
        let want_publications = kinds.iter().any(|k| matches!(*k, "builds" | "task-caches"));
        Self::load_with_options(ws, conn, probes, want_prs, want_publications)
    }

    fn load_with_options(
        ws: &Workspace,
        conn: &Connection,
        probes: &Probes,
        want_prs: bool,
        want_publications: bool,
    ) -> Result<Self> {
        let canon = |p: &Path| p.canonicalize().unwrap_or_else(|_| p.to_path_buf());
        let repo_canon = canon(&ws.repo_root);
        let state_canon = canon(&ws.state_dir);
        let caches_canon = canon(&ws.caches_dir);
        let builds_dir = caches_canon.join("builds");
        let builds_canon = canon(&builds_dir);
        let work_canon = canon(&ws.work_dir);
        let broad_roots = vec![
            repo_canon.clone(),
            state_canon,
            caches_canon.clone(),
            builds_canon,
            work_canon,
        ];
        let workspace_id = crate::ephemeral::workspace_id(ws);
        let active_jobs = load_active_jobs(conn)?;
        let (docker, docker_snapshot) = live_docker_containers(&probes.docker);
        let container_broad_mounts =
            running_container_broad_mounts(&docker, &broad_roots, &workspace_id, &active_jobs);
        let pins = load_pins(&ws.caches_dir);
        let hard_protected = HardProtectedCache::new(ws, &pins);
        let mounts = MountTable::load().map_err(|e| format!("{e:#}"));
        Ok(Self {
            db_refs: load_db_refs(ws, conn)?,
            active_jobs,
            workspace_id,
            worktree_tasks: load_worktree_tasks(conn)?,
            units: active_user_units(&probes.systemctl),
            docker,
            docker_snapshot,
            broad_roots,
            repo_root: repo_canon,
            caches_root: caches_canon,
            container_broad_mounts,
            mounts,
            pr_heads: (want_prs && ws.config.github.enabled).then(|| open_pr_heads(ws, &probes.gh)),
            pins,
            hard_protected,
            recent: RECENT_MAX,
            publications: want_publications.then(|| load_publication_refs(&ws.caches_dir)),
        })
    }

    /// Cheap local-only refresh right before removing a single candidate: reloads SQLite refs,
    /// active jobs, `worktrees` task slugs, `evidence-pins.json`, and `/proc/self/mountinfo`
    /// without repeating `systemctl`, `gh`, or multi-gigabyte `INPUTS.json` scans.
    fn refresh_local_fast(&mut self, ws: &Workspace, conn: &Connection) -> Result<()> {
        self.db_refs = load_db_refs(ws, conn)?;
        self.active_jobs = load_active_jobs(conn)?;
        self.worktree_tasks = load_worktree_tasks(conn)?;
        self.pins = load_pins(&ws.caches_dir);
        self.hard_protected.update_pins(&self.pins);
        self.mounts = MountTable::load().map_err(|e| format!("{e:#}"));
        self.container_broad_mounts = running_container_broad_mounts(
            &self.docker,
            &self.broad_roots,
            &self.workspace_id,
            &self.active_jobs,
        );
        Ok(())
    }

    /// Cheap per-item Docker liveness check (Review #2918 B1): probes `docker ps -a --no-trunc
    /// --format '{{.ID}} {{.State}}'` before every removal and runs a full `docker inspect` reload
    /// whenever the container ID/state set changed (new, started, restarted, created, or removed
    /// container) or fails closed if the probe errors.
    fn refresh_docker_if_changed(&mut self, docker: &str) {
        match docker_ps_snapshot(docker) {
            Err(e) => {
                self.docker = DockerMountState::Unavailable(e);
                self.docker_snapshot = None;
                self.container_broad_mounts.clear();
            }
            Ok(opt_rows) => {
                let rows = opt_rows.unwrap_or_default();
                if self.docker_snapshot.as_ref() == Some(&rows)
                    && !matches!(self.docker, DockerMountState::Unavailable(_))
                {
                    return;
                }
                let state = inspect_docker_containers(docker, &rows);
                self.docker_snapshot = if matches!(state, DockerMountState::Unavailable(_)) {
                    None
                } else {
                    Some(rows)
                };
                self.docker = state;
                self.container_broad_mounts = running_container_broad_mounts(
                    &self.docker,
                    &self.broad_roots,
                    &self.workspace_id,
                    &self.active_jobs,
                );
            }
        }
    }

    /// The same checks, with the recent-change window of a cleanup of paths untouched for `older_hours`.
    fn for_age(self, older_hours: u64) -> Self {
        Self { recent: recent_window(older_hours), ..self }
    }

    /// Every rule except the `/proc` scan, which `add_pid_reasons` runs once for many paths.
    fn candidate(&self, _ws: &Workspace, _conn: &Connection, kind: &str, path: &Path, owner: Option<String>) -> Candidate {
        self.eval_candidate(kind, path, owner, None, true)
            .expect("eval_candidate without min_age_secs always returns Some")
    }

    /// Thread-safe candidate evaluation (no `&Connection` needed). When `min_age_secs` is `Some(cut)`,
    /// paths whose `scan_tree` succeeded with `age < cut` return `None` before running expensive
    /// submodule-git or publication-hash checks (since `candidates()` filters them out anyway).
    /// `include_soft_refs` is `true` for automated `gc` and `false` for explicit `worktree remove`.
    fn eval_candidate(
        &self,
        kind: &str,
        path: &Path,
        owner: Option<String>,
        min_age_secs: Option<u64>,
        include_soft_refs: bool,
    ) -> Option<Candidate> {
        let canon = path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
        let ps = canon.display().to_string();
        let mut reasons = Vec::new();
        if let Some(r) = self.hard_protected.check(&canon) {
            reasons.push(format!("hard-protected: {r}"));
        }
        let (bytes, age) = match scan_tree(&canon) {
            Ok((bytes, newest)) => {
                let age_dur = SystemTime::now().duration_since(newest).unwrap_or_default();
                let age = age_dur.as_secs();
                if let Some(cut) = min_age_secs {
                    if age < cut {
                        return None;
                    }
                }
                if age_dur < self.recent {
                    reasons.push(format!("modified {} min ago (within {} h)", age / 60, self.recent.as_secs() / 3600));
                }
                (bytes, age)
            }
            Err(e) => {
                reasons.push(format!("cannot scan tree (fail closed): {e}"));
                (0, 0)
            }
        };
        if canon.starts_with(&self.caches_root) {
            match &self.publications {
                Some(Ok(refs)) => reasons.extend(refs.reasons(&canon)),
                Some(Err(e)) => reasons.push(format!("placement-inputs publications could not be read (fail closed): {e}")),
                None => reasons.push("placement-inputs publications were not loaded (fail closed)".into()),
            }
        }
        let (mut branch, mut task, mut notes) = (None, None, Vec::new());
        if kind == "worktrees" {
            let registered = self.worktree_tasks.get(&ps);
            match missing_git_entry(&canon) {
                Err(e) => reasons.push(format!("cannot inspect .git: {e}")),
                Ok(true) => {
                    reasons.push(REMNANT.into());
                    branch = registered.filter(|(_, b)| !b.is_empty()).map(|(_, b)| b.clone())
                        .or_else(|| owner.as_ref().map(|name| format!("work/{name}")));
                }
                Ok(false) => if let Some(gitdir) = orphan_worktree_gitdir(&canon) {
                    // External worktree metadata is missing: automated gc MUST fail closed so a
                    // moved/unmounted/deleted main repository never causes silent deletion of
                    // uncommitted work. Explicit `worktree remove` still handles pruned worktrees
                    // whose owning `.git/worktrees` directory still exists (#466).
                    reasons.push(format!(
                        "orphan worktree: git metadata {} is missing outside candidate (fail closed: main repo moved, unmounted, or pruned; inspect or use `worktree remove`)",
                        gitdir.display()
                    ));
                    notes.push(format!(
                        "orphan worktree: its git metadata {} is gone, so it cannot be archived through git",
                        gitdir.display()
                    ));
                    inspect_tree_git_repos(kind, &canon, true, &mut reasons, &mut notes);
                } else {
                    match crate::state::owning_repo_for_worktree(&canon) {
                        None => reasons.push("not a git worktree (no owning repository)".into()),
                        Some(owner_repo) => {
                            branch = git_out(&canon, &["symbolic-ref", "--quiet", "--short", "HEAD"]);
                            if let Err(e) = crate::state::verify_submodules(&canon, &owner_repo) {
                                reasons.push(format!("{e:#}"));
                            }
                            inspect_tree_git_repos(kind, &canon, false, &mut reasons, &mut notes);
                        }
                    }
                }
            }
            task = registered.map(|(slug, _)| slug.clone())
                .or_else(|| canon.file_name().map(|n| n.to_string_lossy().into_owned()));
        } else if kind != "kache" {
            task = canon.file_name().map(|n| n.to_string_lossy().into_owned());
            if matches!(kind, "builds" | "task-caches" | "tmp") {
                inspect_tree_git_repos(kind, &canon, false, &mut reasons, &mut notes);
            }
        }
        let mut rel_paths: Vec<&str> = Vec::with_capacity(3);
        for rel in [
            canon.strip_prefix(&self.repo_root).ok().filter(|r| !r.as_os_str().is_empty()),
            canon.strip_prefix(&self.hard_protected.state).ok().filter(|r| !r.as_os_str().is_empty()),
            canon.strip_prefix(&self.caches_root).ok().filter(|r| r.components().count() >= 2),
        ]
        .into_iter()
        .flatten()
        .filter_map(|r| r.to_str())
        {
            if !rel_paths.contains(&rel) {
                rel_paths.push(rel);
            }
        }
        let matchable_basename = (kind != "kache")
            .then(|| canon.file_name().and_then(|n| n.to_str()).filter(|n| is_matchable_basename(n)))
            .flatten();
        let matchable_task = task
            .as_deref()
            .filter(|t| Some(*t) != matchable_basename && is_matchable_basename(t));
        let matchable_branch = branch.as_deref().filter(|b| is_matchable_branch(b));
        for r in &self.db_refs {
            let subagent_brief_note = r.soft && !include_soft_refs && r.label.starts_with("active subagent #");
            if r.soft && !include_soft_refs && !subagent_brief_note {
                continue;
            }
            if r.label.starts_with("active item #") {
                if let Some((item_prefix, _)) = r.label.split_once(" job #") {
                    let prefix = format!("referenced by {item_prefix} job #");
                    if reasons.iter().any(|x| x.starts_with(&prefix)) {
                        continue;
                    }
                }
            }
            if r.label.starts_with("recent job #")
                && reasons.iter().any(|x| x.starts_with("referenced by recent job #"))
            {
                continue;
            }
            let path_hit = r.paths.iter().any(|p| p.starts_with(&canon));
            let text_path_hit = !r.text.is_empty()
                && (mentions(&r.text, &ps)
                    || rel_paths.iter().any(|rel| mentions_relative(&r.text, rel)));
            let basename_hit = r.match_basename
                && !r.text.is_empty()
                && (matchable_basename.is_some_and(|name| mentions(&r.text, name))
                    || matchable_task.is_some_and(|t| mentions(&r.text, t))
                    || matchable_branch.is_some_and(|b| mentions(&r.text, b)));
            let branch_hit = branch.is_some() && r.branch == branch;
            let task_hit = task.is_some() && r.task == task;
            if path_hit || text_path_hit || basename_hit || branch_hit || task_hit {
                if subagent_brief_note {
                    let id = r.label.strip_prefix("active subagent #").unwrap_or(&r.label);
                    let note = format!("still mentioned in the brief of running subagent #{id} (not refusing)");
                    if !notes.contains(&note) {
                        notes.push(note);
                    }
                } else {
                    let reason = format!("referenced by {}", r.label);
                    if !reasons.contains(&reason) {
                        reasons.push(reason);
                    }
                }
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
            DockerMountState::Containers(cs) => {
                for c in cs {
                    reasons.extend(container_reasons(
                        c,
                        &canon,
                        &ps,
                        &rel_paths,
                        matchable_basename,
                        &self.broad_roots,
                        &self.workspace_id,
                        &self.active_jobs,
                    ));
                }
            }
            DockerMountState::Unavailable(e) => reasons.push(format!("container check failed (fail closed): {e}")),
        }
        match &self.mounts {
            Ok(table) => {
                let v = table.overlapping_canon_path(&canon);
                if !v.is_empty() {
                    reasons.push(format!("overlapping mount(s): {}", v.join(", ")));
                }
            }
            Err(e) => reasons.push(format!("mount check failed (fail closed): {e}")),
        }
        match (&branch, &self.pr_heads) {
            (Some(b), Some(Ok(heads))) if heads.contains(b) => reasons.push(format!("head of an open PR ({b})")),
            (Some(_), Some(Err(e))) => reasons.push(format!("open-PR check failed (fail closed): {e}")),
            _ => {}
        }
        Some(Candidate { kind: kind.into(), path: ps, bytes, age, owner, branch, live: !reasons.is_empty(), live_reasons: reasons, notes })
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

fn gc_worker_threads(items: usize) -> usize {
    if items <= 1 {
        return 1;
    }
    let cpus = std::thread::available_parallelism().map(|n| n.get()).unwrap_or(4);
    cpus.clamp(1, 8).min(items)
}

/// Stream-parse one `INPUTS.json` without materializing a full `serde_json::Value` DOM
/// (each publication `INPUTS.json` can exceed 250 MiB due to `program_records`).
/// Preserves exact validation semantics: rejects invalid JSON / trailing tokens, validates
/// `pmul_aot_inputs` as an object of 64-hex sha256 strings, and collects every unique absolute
/// string value anywhere in the document.
fn parse_inputs_json_file(path: &Path) -> Result<Option<(Vec<(String, String)>, HashSet<String>)>, String> {
    use serde::de::{self, DeserializeSeed, Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};
    use std::io::BufReader;

    let file = match std::fs::File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(format!("{}: {e}", path.display())),
    };
    let reader = BufReader::with_capacity(256 * 1024, file);

    struct AbsPathCollector<'a>(&'a mut HashSet<String>);
    impl<'de> DeserializeSeed<'de> for &mut AbsPathCollector<'_> {
        type Value = ();
        fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
            d.deserialize_any(self)
        }
    }
    impl<'de> Visitor<'de> for &mut AbsPathCollector<'_> {
        type Value = ();
        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("any JSON value")
        }
        fn visit_bool<E>(self, _: bool) -> Result<(), E> { Ok(()) }
        fn visit_i64<E>(self, _: i64) -> Result<(), E> { Ok(()) }
        fn visit_u64<E>(self, _: u64) -> Result<(), E> { Ok(()) }
        fn visit_f64<E>(self, _: f64) -> Result<(), E> { Ok(()) }
        fn visit_unit<E>(self) -> Result<(), E> { Ok(()) }
        fn visit_str<E>(self, v: &str) -> Result<(), E> {
            if v.starts_with('/') && !self.0.contains(v) {
                self.0.insert(v.to_owned());
            }
            Ok(())
        }
        fn visit_string<E>(self, v: String) -> Result<(), E> {
            if v.starts_with('/') {
                self.0.insert(v);
            }
            Ok(())
        }
        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
            while seq.next_element_seed(&mut *self)?.is_some() {}
            Ok(())
        }
        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
            while map.next_key::<IgnoredAny>()?.is_some() {
                map.next_value_seed(&mut *self)?;
            }
            Ok(())
        }
    }

    struct PmulSeed<'a>(&'a mut Vec<(String, String)>);
    impl<'de> DeserializeSeed<'de> for PmulSeed<'_> {
        type Value = ();
        fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
            d.deserialize_any(self)
        }
    }
    impl<'de> Visitor<'de> for PmulSeed<'_> {
        type Value = ();
        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("pmul_aot_inputs object")
        }
        fn visit_bool<E: de::Error>(self, _: bool) -> Result<(), E> { Err(E::custom("pmul_aot_inputs is not an object")) }
        fn visit_i64<E: de::Error>(self, _: i64) -> Result<(), E> { Err(E::custom("pmul_aot_inputs is not an object")) }
        fn visit_u64<E: de::Error>(self, _: u64) -> Result<(), E> { Err(E::custom("pmul_aot_inputs is not an object")) }
        fn visit_f64<E: de::Error>(self, _: f64) -> Result<(), E> { Err(E::custom("pmul_aot_inputs is not an object")) }
        fn visit_unit<E: de::Error>(self) -> Result<(), E> { Err(E::custom("pmul_aot_inputs is not an object")) }
        fn visit_str<E: de::Error>(self, _: &str) -> Result<(), E> { Err(E::custom("pmul_aot_inputs is not an object")) }
        fn visit_seq<A: SeqAccess<'de>>(self, _: A) -> Result<(), A::Error> { Err(de::Error::custom("pmul_aot_inputs is not an object")) }
        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
            while let Some((key, val)) = map.next_entry::<String, serde_json::Value>()? {
                let Some(sha) = val.as_str().filter(|h| h.len() == 64 && h.chars().all(|c| c.is_ascii_hexdigit())) else {
                    return Err(de::Error::custom(format!("pmul_aot_inputs.{key} is not a sha256")));
                };
                self.0.push((key, sha.to_ascii_lowercase()));
            }
            Ok(())
        }
    }

    struct RootSeed<'a> {
        pmul: &'a mut Vec<(String, String)>,
        abs: &'a mut HashSet<String>,
    }
    impl<'de> DeserializeSeed<'de> for RootSeed<'_> {
        type Value = ();
        fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
            d.deserialize_any(self)
        }
    }
    impl<'de> Visitor<'de> for RootSeed<'_> {
        type Value = ();
        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("INPUTS.json root")
        }
        fn visit_bool<E>(self, _: bool) -> Result<(), E> { Ok(()) }
        fn visit_i64<E>(self, _: i64) -> Result<(), E> { Ok(()) }
        fn visit_u64<E>(self, _: u64) -> Result<(), E> { Ok(()) }
        fn visit_f64<E>(self, _: f64) -> Result<(), E> { Ok(()) }
        fn visit_unit<E>(self) -> Result<(), E> { Ok(()) }
        fn visit_str<E>(self, v: &str) -> Result<(), E> {
            if v.starts_with('/') && !self.abs.contains(v) {
                self.abs.insert(v.to_owned());
            }
            Ok(())
        }
        fn visit_string<E>(self, v: String) -> Result<(), E> {
            if v.starts_with('/') {
                self.abs.insert(v);
            }
            Ok(())
        }
        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
            let mut col = AbsPathCollector(self.abs);
            while seq.next_element_seed(&mut col)?.is_some() {}
            Ok(())
        }
        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
            let mut col = AbsPathCollector(self.abs);
            while let Some(key) = map.next_key::<String>()? {
                if key == "pmul_aot_inputs" {
                    self.pmul.clear();
                    map.next_value_seed(PmulSeed(self.pmul))?;
                } else {
                    map.next_value_seed(&mut col)?;
                }
            }
            Ok(())
        }
    }

    let mut pmul = Vec::new();
    let mut abs = HashSet::new();
    let mut de = serde_json::Deserializer::from_reader(reader);
    RootSeed { pmul: &mut pmul, abs: &mut abs }
        .deserialize(&mut de)
        .map_err(|e| format!("{}: {e}", path.display()))?;
    de.end().map_err(|e| format!("{}: {e}", path.display()))?;
    Ok(Some((pmul, abs)))
}

/// Reads every publication in the stores under `caches/builds`. A store that is missing has none; a
/// store, publication or `INPUTS.json` that cannot be read is an error, so cleanup keeps cache folders.
fn load_publication_refs(caches: &Path) -> Result<PublicationRefs, String> {
    let caches = caches.canonicalize().unwrap_or_else(|_| caches.to_path_buf());
    let mut jobs: Vec<(PathBuf, String)> = Vec::new();
    for store in PUBLICATION_STORES {
        let dir = caches.join("builds").join(store);
        let current = std::fs::read_link(dir.join("current")).ok().and_then(|t| t.file_name().map(|n| n.to_string_lossy().into_owned()));
        let entries = match std::fs::read_dir(&dir) {
            Ok(e) => e,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(format!("{}: {e}", dir.display())),
        };
        let mut store_jobs = Vec::new();
        for entry in entries {
            let entry = entry.map_err(|e| format!("{}: {e}", dir.display()))?;
            if !entry.file_type().map_err(|e| format!("{}: {e}", entry.path().display()))?.is_dir() {
                continue;
            }
            let name = entry.file_name().to_string_lossy().into_owned();
            let by = format!("{store}/{name}{}", if current.as_deref() == Some(name.as_str()) { " (current)" } else { "" });
            store_jobs.push((entry.path().join("INPUTS.json"), by));
        }
        store_jobs.sort_by(|a, b| a.0.cmp(&b.0));
        jobs.extend(store_jobs);
    }

    type ParsedJob = Result<Option<(Vec<(String, String)>, HashSet<String>)>, String>;
    let workers = gc_worker_threads(jobs.len());
    let parsed: Vec<ParsedJob> = if workers <= 1 {
        jobs.iter().map(|(p, _)| parse_inputs_json_file(p)).collect()
    } else {
        let next = AtomicUsize::new(0);
        let slots: Vec<std::sync::Mutex<Option<ParsedJob>>> = (0..jobs.len()).map(|_| std::sync::Mutex::new(None)).collect();
        std::thread::scope(|s| {
            for _ in 0..workers {
                s.spawn(|| loop {
                    let idx = next.fetch_add(1, Ordering::Relaxed);
                    if idx >= jobs.len() {
                        break;
                    }
                    let res = parse_inputs_json_file(&jobs[idx].0);
                    *slots[idx].lock().unwrap_or_else(|e| e.into_inner()) = Some(res);
                });
            }
        });
        slots.into_iter().map(|m| m.into_inner().unwrap_or_else(|e| e.into_inner()).expect("slot populated")).collect()
    };

    let mut refs = PublicationRefs::default();
    let mut seen_paths: HashSet<PathBuf> = HashSet::new();
    let mut resolved_cache: HashMap<String, Option<PathBuf>> = HashMap::new();
    for ((_, by), res) in jobs.into_iter().zip(parsed.into_iter()) {
        let Some((pmul, abs_strings)) = res? else {
            continue;
        };
        for (key, sha) in pmul {
            refs.shas.entry(sha).or_insert_with(|| format!("{by} (pmul_aot_inputs.{key})"));
        }
        let mut sorted_abs: Vec<String> = abs_strings.into_iter().collect();
        sorted_abs.sort();
        for t in sorted_abs {
            let p = PathBuf::from(&t);
            let resolved = resolved_cache
                .entry(t)
                .or_insert_with(|| resolve_existing_prefix(&p))
                .clone();
            for q in [Some(p), resolved].into_iter().flatten() {
                if q.starts_with(&caches) && seen_paths.insert(q.clone()) {
                    refs.paths.push((q, by.clone()));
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
                let mut file = std::fs::File::open(&path)?;
                let mut hasher = Sha256::new();
                std::io::copy(&mut file, &mut hasher)?;
                let sha = format!("{:x}", hasher.finalize());
                if let Some(by) = shas.get(&sha) {
                    hits.push((path, by.clone()));
                }
            }
        }
    }
    hits.sort();
    Ok(hits)
}

/// Live processes with their cwd, root, exe or an open file under each candidate (one `/proc` pass),
/// also translating container-internal paths opened through broad bind mounts.
fn add_pid_reasons(cands: &mut [Candidate], container_mounts: &ContainerMountMap) {
    let paths: Vec<PathBuf> = cands.iter().filter(|c| c.kind != "kache").map(|c| PathBuf::from(&c.path)).collect();
    let scan = pids_using_paths_strict_with_container_mounts(&paths, container_mounts);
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

fn load_active_jobs(conn: &Connection) -> Result<HashMap<i64, String>> {
    let mut stmt = conn.prepare(
        "SELECT id, unit_name FROM jobs WHERE status IN ('running', 'staging', 'dispatching')",
    )?;
    let rows = stmt.query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)))?;
    let mut map = HashMap::new();
    for row in rows {
        let (id, unit_name) = row?;
        map.insert(id, unit_name);
    }
    Ok(map)
}

fn load_worktree_tasks(conn: &Connection) -> Result<HashMap<String, (String, String)>> {
    let mut stmt = conn.prepare("SELECT path, task_slug, branch FROM worktrees WHERE task_slug IS NOT NULL AND task_slug != ''")?;
    let rows = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, (r.get::<_, String>(1)?, r.get::<_, String>(2)?))))?;
    let mut map = HashMap::new();
    for row in rows {
        let (path, task) = row?;
        let canon = Path::new(&path).canonicalize().map(|p| p.display().to_string()).unwrap_or_else(|_| path.clone());
        map.insert(canon, task.clone());
        map.entry(path).or_insert(task);
    }
    Ok(map)
}

fn load_db_refs(ws: &Workspace, conn: &Connection) -> Result<Vec<DbRef>> {
    let abs_from = |base: &Path, raw: String| {
        let p = PathBuf::from(raw);
        let p = if p.is_absolute() { p } else { base.join(p) };
        resolve_existing_prefix(&p).unwrap_or(p)
    };
    let queries: [(&str, bool, bool, &str); 11] = [
        ("item", false, false,
            "SELECT CAST(id AS TEXT), worktree_path, NULL, branch, NULL, NULL FROM items WHERE status NOT IN ('done', 'cancelled')"),
        ("item", true, true,
            "SELECT CAST(i.id AS TEXT), NULL, NULL, NULL, NULL,
                    coalesce(i.title,'') || char(10) || coalesce(i.body,'') || char(10) ||
                    coalesce(i.worktree_path,'') || char(10) || coalesce(i.branch,'') || char(10) ||
                    coalesce((SELECT group_concat(c.body, char(10)) FROM item_comments c WHERE c.item_id = i.id), '')
             FROM items i WHERE i.status IN ('in_progress', 'review', 'blocked')"),
        ("item_wt", false, false,
            "SELECT CAST(w.item_id AS TEXT), w.path, NULL,
                    CASE WHEN w.branch IN ('dev', 'main', 'master') THEN NULL ELSE w.branch END,
                    w.task_slug, NULL
             FROM worktrees w JOIN items i ON i.id = w.item_id WHERE i.status NOT IN ('done', 'cancelled')"),
        ("merge", false, false,
            "SELECT CAST(id AS TEXT), NULL, NULL, branch, NULL, NULL FROM merges WHERE status IN ('pending', 'testing', 'approved')"),
        ("review", false, false,
            "SELECT CAST(id AS TEXT), artifact_path, NULL, branch, NULL, NULL FROM reviews r
             WHERE status IN ('pending', 'in_progress', 'changes_requested')
             AND NOT EXISTS (SELECT 1 FROM items i WHERE i.id = r.item_id AND i.status IN ('done', 'cancelled'))"),
        ("job", true, false,
            "SELECT CAST(id AS TEXT), workdir, log_path, NULL, NULL,
                    coalesce(name,'') || char(10) || coalesce(command,'') || char(10) ||
                    coalesce(brief_path,'') || char(10) || coalesce(exit_file,'')
             FROM jobs WHERE status IN ('running', 'staging', 'dispatching', 'queued')"),
        ("item_job", true, true,
            "SELECT CAST(item_id AS TEXT) || ' job #' || CAST(id AS TEXT), workdir, log_path, NULL, NULL,
                    coalesce(name,'') || char(10) || coalesce(command,'')
             FROM jobs
             WHERE status NOT IN ('running', 'staging', 'dispatching', 'queued')
               AND item_id IN (SELECT id FROM items WHERE status IN ('in_progress', 'review', 'blocked'))
             ORDER BY id DESC"),
        ("recent_job", true, true,
            "SELECT CAST(id AS TEXT), workdir, log_path, NULL, NULL,
                    coalesce(name,'') || char(10) || coalesce(command,'')
             FROM jobs
             WHERE item_id IS NULL
               AND status NOT IN ('running', 'staging', 'dispatching', 'queued')
               AND datetime(coalesce(finished_at, last_checked_at, started_at)) >= datetime('now', '-24 hours')
             ORDER BY id DESC"),
        ("lease", true, false,
            "SELECT CAST(t.seq AS TEXT), j1.workdir, j2.workdir, t.branch, t.task,
                    coalesce(t.command,'') || char(10) || coalesce(j1.command,'') || char(10) || coalesce(j2.command,'') ||
                    char(10) || coalesce(j1.log_path,'') || char(10) || coalesce(j2.log_path,'')
             FROM resource_tickets t
             LEFT JOIN jobs j1 ON j1.id = t.job_id LEFT JOIN jobs j2 ON j2.id = t.fenced_job_id
             WHERE t.state IN ('queued', 'held')"),
        ("subagent", false, false,
            "SELECT id, worktree_path, NULL, NULL, NULL, NULL FROM subagents
             WHERE status = 'running' AND worktree_path IS NOT NULL AND worktree_path != ''"),
        ("subagent", true, true,
            "SELECT id, NULL, NULL, NULL, NULL, brief FROM subagents WHERE status = 'running' AND brief != ''"),
    ];
    let mut out = Vec::new();
    for (kind, match_basename, soft, sql) in queries {
        let mut stmt = conn.prepare(sql)?;
        let rows = stmt.query_map([], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?, r.get::<_, Option<String>>(2)?,
                r.get::<_, Option<String>>(3)?, r.get::<_, Option<String>>(4)?, r.get::<_, Option<String>>(5)?))
        })?;
        for row in rows {
            let (id, p1, p2, branch, task, text) = row?;
            let mut paths = Vec::new();
            if let Some(p) = p1.filter(|s| !s.is_empty()) {
                paths.push(abs_from(&ws.repo_root, p));
            }
            if let Some(p) = p2.filter(|s| !s.is_empty()) {
                let base = if matches!(kind, "job" | "item_job" | "recent_job") { &ws.work_dir } else { &ws.repo_root };
                let resolved = abs_from(base, p);
                if !paths.contains(&resolved) {
                    paths.push(resolved);
                }
            }
            let label = match kind {
                "item_wt" | "item_job" => format!("active item #{id}"),
                "recent_job" => format!("recent job #{id}"),
                _ => format!("active {kind} #{id}"),
            };
            let task = task
                .filter(|t| !t.is_empty())
                .filter(|t| kind != "item_wt" || is_matchable_basename(t));
            out.push(DbRef {
                label,
                paths,
                branch: branch.filter(|b| !b.is_empty()),
                task,
                text: text.unwrap_or_default(),
                match_basename,
                soft,
            });
        }
    }
    Ok(out)
}

const BASENAME_NOISE: &[&str] = &[
    "main", "head", "base", "true", "false", "none", "null", "auto", "local", "default",
    "test", "tests", "build", "builds", "cache", "caches", "work", "data", "logs",
    "target", "targets", "item", "items", "task", "tasks", "peer", "peers", "host", "hosts",
    "branch", "review", "merge", "status", "clean", "check", "debug", "release", "scratch",
    "source", "server", "client", "worker", "docker", "script", "scripts", "config",
    "output", "report", "result", "model", "models", "draft", "serve", "open", "done",
    "live", "plan", "apply", "path", "root", "file", "files", "code", "docs", "note",
    "notes", "temp", "home", "user", "name", "type", "kind", "info", "warn", "error",
];

/// True when `name` is distinctive enough to match as a bare directory basename inside free text
/// (active/blocked item titles/bodies/comments, job/lease commands, container labels) without
/// colliding with generic prose words, short 1-3 char tags (`r1`, `k3`, `b1`, `tmp`), or bare numbers.
/// Path-qualified references always match regardless of this filter.
fn is_matchable_basename(name: &str) -> bool {
    if name.len() < 4 || !name.bytes().any(|b| b.is_ascii_alphabetic()) {
        return false;
    }
    let lower = name.to_ascii_lowercase();
    !BASENAME_NOISE.contains(&lower.as_str())
}

/// True when a git branch name is distinctive enough to match in active item/job/lease free text.
fn is_matchable_branch(branch: &str) -> bool {
    !matches!(branch, "dev" | "main" | "master")
        && (branch.contains('/') || is_matchable_basename(branch))
}

fn is_path_word_char(c: char) -> bool {
    c.is_alphanumeric() || "-_.".contains(c)
}

/// Left-hand token boundary: rejects preceding word characters, while allowing leading Markdown
/// emphasis underscores (`_name_` / `__name__`) not glued to a preceding word character.
fn left_boundary_ok(before: &str) -> bool {
    let trimmed = before.trim_end_matches('_');
    !matches!(trimmed.chars().next_back(), Some(c) if is_path_word_char(c))
}

/// Right-hand token boundary: rejects trailing word characters, while allowing trailing Markdown
/// emphasis underscores (`_name_` / `__name__`) and sentence-ending `.` / `...` not followed by
/// another path word character (so `foo.`, `foo...`, `_foo_.` match, while `foo.bak`, `foo..z`,
/// `foo...bar`, and `foo_2` do not).
fn right_boundary_ok(after: &str) -> bool {
    let after = after.trim_start_matches('_');
    let mut chars = after.chars();
    match chars.next() {
        None => true,
        Some('.') => {
            if let Some(rest) = after.strip_prefix("...") {
                !matches!(rest.chars().next(), Some(c) if is_path_word_char(c))
            } else {
                !matches!(chars.next(), Some(c) if is_path_word_char(c))
            }
        }
        Some(c) => !is_path_word_char(c),
    }
}

/// True if `text` names `path` itself or something inside it (not a sibling sharing a prefix or
/// a longer path ending with `path`).
fn mentions(text: &str, path: &str) -> bool {
    if path.is_empty() {
        return false;
    }
    text.match_indices(path).any(|(i, _)| {
        left_boundary_ok(&text[..i]) && right_boundary_ok(&text[i + path.len()..])
    })
}

/// True if `text` names relative path `rel` (optionally prefixed with `./`), without falsely
/// matching an identical path component inside an unrelated absolute path such as `/tmp/foo`.
fn mentions_relative(text: &str, rel: &str) -> bool {
    if rel.is_empty() {
        return false;
    }
    text.match_indices(rel).any(|(i, _)| {
        if !right_boundary_ok(&text[i + rel.len()..]) {
            return false;
        }
        let before = &text[..i];
        let left = before.strip_suffix("./").unwrap_or(before).trim_end_matches('_');
        !matches!(left.chars().next_back(), Some(c) if is_path_word_char(c) || c == '/')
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
    HardProtectedCache::new(ws, pins).check(p)
}

fn is_cargo_target_dir_name(name: &std::ffi::OsStr) -> bool {
    let s = name.to_string_lossy();
    s == "target" || s.starts_with("target-")
}

fn is_regular_file_nofollow(path: &Path) -> bool {
    std::fs::symlink_metadata(path).is_ok_and(|m| m.is_file())
}

/// Cargo writes `CACHEDIR.TAG` and `.rustc_info.json` directly inside every Cargo target root.
fn has_cargo_target_marker(dir: &Path) -> bool {
    is_regular_file_nofollow(&dir.join("CACHEDIR.TAG"))
        || is_regular_file_nofollow(&dir.join(".rustc_info.json"))
}

/// True iff `path` is a real anchored Cargo target root: named `target` or `target-*` AND
/// containing `CACHEDIR.TAG` or `.rustc_info.json` at that directory (Review #2918 I2).
fn is_anchored_cargo_target_root(name: &std::ffi::OsStr, path: &Path) -> bool {
    is_cargo_target_dir_name(name) && has_cargo_target_marker(path)
}

/// (allocated bytes with hard links counted once, newest activity mtime) without following
/// symlinks or crossing into other filesystems (the mount rule reports those).
///
/// Outside anchored Cargo target roots, both non-directory entries and directory `st_mtime` count
/// toward activity age, so newly created directories populated with preserved-mtime copies
/// (`cp -p`, `shutil.copy2`, hardlinks) — including non-Cargo `target-model/` trees or brand-new
/// empty `target-kache/` directories without Cargo markers — stay protected during the grace
/// window. Inside an anchored Cargo target root (`target`/`target-*` containing `CACHEDIR.TAG` or
/// `.rustc_info.json`, or a candidate root holding `.rustc_info.json`), directory `st_mtime` is
/// ignored so `kache target-cleanup` unlinks do not falsely keep old Cargo targets alive.
fn scan_tree(root: &Path) -> std::io::Result<(u64, SystemTime)> {
    use std::os::unix::fs::MetadataExt;
    let root_meta = std::fs::symlink_metadata(root)?;
    let root_dev = root_meta.dev();
    let mut bytes = root_meta.blocks() * 512;
    let mut newest = root_meta.modified()?;
    if !root_meta.is_dir() {
        return Ok((bytes, newest));
    }
    let root_in_target = is_regular_file_nofollow(&root.join(".rustc_info.json"))
        || root
            .file_name()
            .is_some_and(|n| is_anchored_cargo_target_root(n, root));
    let mut seen: HashSet<(u64, u64)> = HashSet::new();
    let mut stack = vec![(root.to_path_buf(), root_in_target)];
    while let Some((dir, in_target_subtree)) = stack.pop() {
        for entry in std::fs::read_dir(&dir)? {
            let entry = entry?;
            // On Unix, `DirEntry::metadata` uses `lstat` / `fstatat(AT_SYMLINK_NOFOLLOW)`
            // and never follows symlinks.
            let m = entry.metadata()?;
            let mtime = m.modified()?;
            if m.is_dir() {
                let entry_path = entry.path();
                let child_in_target =
                    in_target_subtree || is_anchored_cargo_target_root(&entry.file_name(), &entry_path);
                if !child_in_target && mtime > newest {
                    newest = mtime;
                }
                bytes += m.blocks() * 512;
                if m.dev() == root_dev {
                    stack.push((entry_path, child_in_target));
                }
            } else {
                if mtime > newest {
                    newest = mtime;
                }
                if m.nlink() <= 1 || seen.insert((m.dev(), m.ino())) {
                    bytes += m.blocks() * 512;
                }
            }
        }
    }
    Ok((bytes, newest))
}

fn git_out(dir: &Path, args: &[&str]) -> Option<String> {
    let o = Command::new("git").env("GIT_OPTIONAL_LOCKS", "0").arg("-C").arg(dir).arg("--git-dir=.git").args(args).output().ok()?;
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

fn candidates(ws: &Workspace, ctx: &LiveContext, kind: &str, older_hours: u64) -> Vec<Candidate> {
    if kind == "kache" {
        return kache_candidate(ws, older_hours).into_iter().collect();
    }
    let paths = kind_paths(ws, kind);
    let min_age = age_secs(older_hours);
    let workers = gc_worker_threads(paths.len());
    let mut out: Vec<Candidate> = if workers <= 1 {
        paths
            .into_iter()
            .filter_map(|(p, owner)| ctx.eval_candidate(kind, &p, owner, Some(min_age), true))
            .collect()
    } else {
        let next = AtomicUsize::new(0);
        let slots: Vec<std::sync::Mutex<Option<Candidate>>> =
            (0..paths.len()).map(|_| std::sync::Mutex::new(None)).collect();
        std::thread::scope(|s| {
            for _ in 0..workers {
                s.spawn(|| loop {
                    let idx = next.fetch_add(1, Ordering::Relaxed);
                    if idx >= paths.len() {
                        break;
                    }
                    let (ref p, ref owner) = paths[idx];
                    if let Some(cand) = ctx.eval_candidate(kind, p, owner.clone(), Some(min_age), true) {
                        *slots[idx].lock().unwrap_or_else(|e| e.into_inner()) = Some(cand);
                    }
                });
            }
        });
        slots
            .into_iter()
            .filter_map(|m| m.into_inner().unwrap_or_else(|e| e.into_inner()))
            .collect()
    };
    // All worker threads have joined before the single-pass `/proc` scan runs.
    add_pid_reasons(&mut out, &ctx.container_broad_mounts);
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

/// Periodic full `LiveContext` refresh cadence during `apply` (external probes: `systemctl`, `gh`,
/// placement publications). Cheap per-item checks (`db_refs`, `active_jobs`, `evidence-pins.json`,
/// `/proc/self/mountinfo`, `docker ps` liveness probe with on-change `docker inspect`, targeted
/// `scan_tree`, `/proc`) run before every single deletion.
const LIVE_CONTEXT_REFRESH_INTERVAL: Duration = Duration::from_secs(20);
const LIVE_CONTEXT_REFRESH_BATCH: usize = 64;

fn plan_with_context(
    ws: &Workspace,
    conn: &Connection,
    host: &str,
    kinds: &[&str],
    older_hours: u64,
    probes: &Probes,
) -> Result<(Plan, LiveContext, Instant)> {
    check_age(older_hours)?;
    let started = Instant::now();
    let ctx = LiveContext::load_for_kinds(ws, conn, probes, kinds)?.for_age(older_hours);
    let ctx_loaded_at = Instant::now();
    let categories = kinds
        .iter()
        .map(|k| (k.to_string(), candidates(ws, &ctx, k, older_hours)))
        .collect();
    let plan = Plan {
        host: host.into(),
        generated_at: now_iso(),
        older_than_hours: older_hours,
        duration_ms: started.elapsed().as_millis() as u64,
        categories,
    };
    Ok((plan, ctx, ctx_loaded_at))
}

/// Read-only: candidates per kind with liveness reasons.
pub fn plan(ws: &Workspace, conn: &Connection, host: &str, kinds: &[&str], older_hours: u64, probes: &Probes) -> Result<Plan> {
    let (preview, _, _) = plan_with_context(ws, conn, host, kinds, older_hours, probes)?;
    Ok(preview)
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
    check_age(older_hours)?;
    if kinds.is_empty() {
        bail!("gc --apply needs --kinds ({})", KINDS.join(","));
    }
    let _lock = gc_lock(ws)?;
    let (preview, ctx, ctx_loaded_at) = plan_with_context(ws, conn, host, kinds, older_hours, probes)?;
    write_atomic(plan_file, &serde_json::to_vec_pretty(&preview)?)?;
    let listed: HashSet<(String, String)> = preview.categories.iter()
        .flat_map(|(kind, cs)| cs.iter().filter(|c| !c.live).map(move |c| (kind.clone(), c.path.clone())))
        .collect();
    let planned: Vec<(String, Vec<Candidate>)> = kinds
        .iter()
        .map(|k| ((*k).to_string(), preview.categories.get(*k).cloned().unwrap_or_default()))
        .collect();
    apply_planned(
        ws,
        conn,
        host,
        kinds,
        older_hours,
        actor,
        probes,
        planned,
        ctx,
        ctx_loaded_at,
        Some(&listed),
        deadline,
        &mut |_, _| {},
    )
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
    let ctx = LiveContext::load_for_kinds(ws, conn, probes, kinds)?.for_age(older_hours);
    let ctx_loaded_at = Instant::now();
    let planned: Vec<(String, Vec<Candidate>)> = kinds
        .iter()
        .map(|k| ((*k).to_string(), candidates(ws, &ctx, k, older_hours)))
        .collect();
    apply_planned(ws, conn, host, kinds, older_hours, actor, probes, planned, ctx, ctx_loaded_at, only, deadline, &mut |_, _| {})
}

/// Executes removals from an already-evaluated candidate list while reusing `ctx` across deletions
/// (refreshing external probes periodically rather than O(N) times) and running a targeted TOCTOU
/// re-verification (fresh SQLite refs, pins, mountinfo, single-path `scan_tree`, `/proc`) right
/// before each removal.
#[allow(clippy::too_many_arguments)]
fn apply_planned<F>(
    ws: &Workspace,
    conn: &Connection,
    host: &str,
    kinds: &[&str],
    older_hours: u64,
    actor: &Actor,
    probes: &Probes,
    planned: Vec<(String, Vec<Candidate>)>,
    mut ctx: LiveContext,
    mut ctx_loaded_at: Instant,
    only: Option<&HashSet<(String, String)>>,
    deadline: Option<Instant>,
    before_recheck: &mut F,
) -> Result<ApplyReport>
where
    F: FnMut(&Connection, &Candidate),
{
    let mut rep = ApplyReport::default();
    let mut ops_since_refresh: usize = 0;
    for (kind, cands) in planned {
        for mut c in cands {
            if rep.deadline_reached || deadline.is_some_and(|d| Instant::now() >= d) {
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
            before_recheck(conn, &c);
            // Periodically refresh full external probes (`systemctl`, `gh`, publications, `docker`);
            // between refreshes, run a cheap local refresh (SQLite refs, active jobs, pins,
            // mountinfo) PLUS a per-item `docker ps` liveness probe that reloads `docker inspect`
            // immediately whenever the container ID/state set changes (or fails closed on error).
            if ctx_loaded_at.elapsed() >= LIVE_CONTEXT_REFRESH_INTERVAL
                || ops_since_refresh >= LIVE_CONTEXT_REFRESH_BATCH
            {
                match LiveContext::load_for_kinds(ws, conn, probes, kinds) {
                    Ok(fresh) => {
                        ctx = fresh.for_age(older_hours);
                        ctx_loaded_at = Instant::now();
                        ops_since_refresh = 0;
                    }
                    Err(e) => {
                        rep.failed.push(serde_json::json!({"kind": c.kind, "path": c.path, "status": failure_status(&e), "error": format!("{e:#}")}));
                        ops_since_refresh += 1;
                        continue;
                    }
                }
            } else if c.kind != "kache" {
                if let Err(e) = ctx.refresh_local_fast(ws, conn) {
                    rep.failed.push(serde_json::json!({"kind": c.kind, "path": c.path, "status": failure_status(&e), "error": format!("{e:#}")}));
                    ops_since_refresh += 1;
                    continue;
                }
                ctx.refresh_docker_if_changed(&probes.docker);
            }
            // Count every rechecked candidate (including skipped ones) so skipped items cannot
            // postpone periodic `LiveContext` refreshes (Review #2918 N2).
            ops_since_refresh += 1;
            // Targeted TOCTOU re-verification on ONLY this single candidate path right before delete.
            let c = if c.kind == "kache" {
                c
            } else {
                let mut one = vec![ctx.candidate(ws, conn, &kind, Path::new(&c.path), c.owner.clone())];
                add_pid_reasons(&mut one, &ctx.container_broad_mounts);
                one.remove(0)
            };
            if c.live || c.age < age_secs(older_hours) {
                rep.skipped.push(c);
                continue;
            }
            match remove_candidate(ws, conn, host, &c, actor, false, &ctx.pins, older_hours) {
                // kache freed nothing: it is listed as skipped, with kache's own result, not as removed.
                Ok(r) if r.kind == "kache" && r.bytes == 0 => rep.skipped.push(Candidate { bytes: 0, notes: r.notes, ..c }),
                Ok(r) => rep.removed.push(r),
                Err(e) => {
                    rep.failed.push(serde_json::json!({"kind": c.kind, "path": c.path, "status": failure_status(&e), "error": format!("{e:#}")}));
                }
            }
        }
    }
    Ok(rep)
}

/// `worktree remove`: refuses a live worktree unless `force` (the 24 h rule does not apply to an
/// explicitly named worktree); always archives and audits, then best-effort cleans matching unused
/// `caches/builds/<slug>` / `caches/builds/<peer>-<slug>` directories so `kache` hardlinks drop immediately.
pub fn remove_worktree(ws: &Workspace, conn: &Connection, target: &str, force: bool, actor: &Actor, probes: &Probes) -> Result<String> {
    let (removed, _) = remove_worktree_with_notes(ws, conn, target, force, actor, probes)?;
    Ok(removed)
}

/// Like `remove_worktree`, also returning non-blocking informational notes (for example when a
/// running subagent's brief still mentions the worktree without refusing removal).
pub fn remove_worktree_with_notes(ws: &Workspace, conn: &Connection, target: &str, force: bool, actor: &Actor, probes: &Probes) -> Result<(String, Vec<String>)> {
    let raw = crate::state::resolve_worktree_target(ws, conn, target)?;
    let resolved = crate::state::ensure_managed_task_worktree_path(ws, &raw)?;
    let host = check_host(ws, None)?;
    let _lock = gc_lock(ws)?;
    let mut ctx = LiveContext::load(ws, conn, probes, true)?;
    let owner = resolved.strip_prefix(ws.peers_dir.canonicalize()?).ok().map(|r| r.display().to_string().replace("/tasks/", "/"));
    // Explicit `worktree remove` ignores soft free-text/item-history mentions (item comments/body,
    // subagent briefs, finished jobs of active items, recent itemless jobs) so operators are not
    // forced to pass `--force` (which would also bypass live process and container checks). Strong
    // checks (registered path, branch, live/queued job, active lease, live process, container mount)
    // still apply, and running-subagent brief hits are surfaced as non-blocking notes.
    let mut one = vec![ctx
        .eval_candidate("worktrees", &resolved, owner.clone(), None, false)
        .expect("eval_candidate without min_age_secs always returns Some")];
    add_pid_reasons(&mut one, &ctx.container_broad_mounts);
    let mut c = one.remove(0);
    // Only explicit removal can move a non-Git remnant into the archive, or remove an orphan
    // worktree whose owning git repository still exists (#466: pruned worktree metadata under a
    // present/mounted `.git` dir — Git removes an empty `worktrees/` subdir automatically; a moved
    // or unmounted main repo still refuses without `--force`).
    let pruned_in_existing_repo = orphan_worktree_gitdir(&resolved)
        .and_then(|gd| {
            let parent = gd.parent()?;
            let owner_git = parent.parent()?;
            (parent.file_name().is_some_and(|n| n == "worktrees")
                && is_dir_nofollow(owner_git)
                && std::fs::symlink_metadata(owner_git.join("HEAD")).is_ok())
            .then_some(())
        })
        .is_some();
    c.live_reasons.retain(|r| {
        !is_recent_reason(r)
            && r != REMNANT
            && !(pruned_in_existing_repo && r.starts_with("orphan worktree: "))
    });
    c.live = !c.live_reasons.is_empty();
    if c.live && !force {
        bail!("refusing removal: worktree {} is live: {} (pass --force for an audited removal)", c.path, c.live_reasons.join("; "));
    }
    let notes = c.notes.clone();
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
            if ctx.refresh_local_fast(ws, conn).is_ok() {
                ctx.refresh_docker_if_changed(&probes.docker);
                let mut build_cands = Vec::new();
                for name in names {
                    let bpath = builds_root.join(&name);
                    if let Ok(m) = std::fs::symlink_metadata(&bpath) {
                        if m.is_dir() && !m.file_type().is_symlink() {
                            if let Ok(bc_path) = bpath.canonicalize() {
                                if bc_path.parent() == Some(builds_canon.as_path())
                                    && hard_protected(ws, &ctx.pins, &bc_path).is_none()
                                {
                                    // Intentionally uses `candidate` (`include_soft_refs = true`):
                                    // `worktree remove` leaves `caches/builds/<name>` in place
                                    // while any finished job (or other soft ref) still names it —
                                    // the safe direction for best-effort companion-build cleanup.
                                    build_cands.push(ctx.candidate(ws, conn, "builds", &bc_path, None));
                                }
                            }
                        }
                    }
                }
                if !build_cands.is_empty() {
                    add_pid_reasons(&mut build_cands, &ctx.container_broad_mounts);
                    for mut bc in build_cands {
                        // Explicit worktree removal waives only the 24 h recency check; any real
                        // liveness reason (including soft refs such as finished jobs) still keeps it.
                        bc.live_reasons.retain(|r| !is_recent_reason(r));
                        bc.live = !bc.live_reasons.is_empty();
                        if !bc.live {
                            let _ = remove_candidate(ws, conn, &host, &bc, actor, false, &ctx.pins, 0);
                        }
                    }
                }
            }
        }
    }

    Ok((c.path, notes))
}

// Only ENOENT means a remnant. Never let Git discover a containing repository.
fn missing_git_entry(wt: &Path) -> Result<bool> {
    match std::fs::symlink_metadata(wt.join(".git")) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(true),
        Err(e) => Err(e.into()),
        Ok(m) if m.is_file() || m.is_dir() => Ok(false),
        Ok(_) => bail!("expected a regular .git file or directory in {}", wt.display()),
    }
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
    let out = Command::new("git").env("GIT_OPTIONAL_LOCKS", "0").arg("-C").arg(wt).arg("--git-dir=.git")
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

/// Maximum combined size of untracked + modified worktree files archived into a `.patch`
/// before failing closed (prevents OOM or multi-hundred-GB archive bloat on accidental huge files).
const MAX_GIT_ARCHIVE_DIRTY_BYTES: u64 = 2 * 1024 * 1024 * 1024;
#[cfg(test)]
static GIT_ARCHIVE_MAX_DIRTY_BYTES_OVERRIDE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn max_git_archive_dirty_bytes() -> u64 {
    #[cfg(test)]
    {
        let v = GIT_ARCHIVE_MAX_DIRTY_BYTES_OVERRIDE.load(Ordering::SeqCst);
        if v > 0 {
            return v;
        }
    }
    MAX_GIT_ARCHIVE_DIRTY_BYTES
}

#[derive(Debug, Clone)]
struct DiscoveredRepo {
    path: PathBuf,
    /// Relative path from candidate root (`""` when the candidate root itself has `.git`).
    rel: String,
}

impl DiscoveredRepo {
    fn display_rel(&self) -> &str {
        if self.rel.is_empty() { "." } else { &self.rel }
    }
}

#[derive(Debug, Clone)]
struct GitRepoState {
    /// Non-`None` when `.git` is a regular file pointing strictly INSIDE the candidate folder being
    /// deleted (with no symlink component along the path) to a `NotFound` target or a stub directory
    /// with all git markers `NotFound`: treated as a disposable internal orphan (noted, nothing to
    /// archive through git, does not block).
    orphan_gitdir: Option<PathBuf>,
    is_linked_worktree: bool,
    /// True when `.git` is a regular file pointing into a parent `.git/.../modules/...` store.
    is_submodule: bool,
    common_dir: PathBuf,
    /// Owning repo's common `.git` dir when `repo` is a genuinely registered linked worktree
    /// (`git_dir != common_dir` and `<git_dir>/gitdir` points back to `repo/.git`).
    registered_worktree_common_dir: Option<PathBuf>,
    /// Exact `(sha, refname)` pairs under `refs/remotes/*` belonging to non-local network remotes
    /// (excluded via `^<refname>` so exact remote boundaries like `"a"` vs `"a/b"` never collide).
    excluded_remote_refs: Vec<(String, String)>,
    /// All tracking refs in standalone repos, local/unconfigured ones in submodules.
    preserved_remote_refs: Vec<String>,
    has_head: bool,
    /// All stash commits (`git rev-list -g refs/stash`) for standalone/private-gitdir repos.
    stash_shas: Vec<String>,
    has_unpushed: bool,
    has_dirty: bool,
    dirty_bytes: u64,
    has_ignored: bool,
}

fn is_dir_nofollow(path: &Path) -> bool {
    std::fs::symlink_metadata(path).is_ok_and(|m| m.is_dir())
}

/// True when `dir` is a Cargo profile output directory (`debug/`, `release/`, or
/// `<target-triple>/release/`), which always contains both `.fingerprint/` and `deps/`.
fn is_cargo_profile_dir(dir: &Path) -> bool {
    is_dir_nofollow(&dir.join(".fingerprint")) && is_dir_nofollow(&dir.join("deps"))
}

/// True when `url` points to a real non-local network remote (not a local filesystem path or
/// `file://` URL). Local-path remotes must never count commits as pushed because the local folder
/// can be deleted independently, leaving thin bundles unrestorable.
fn is_nonlocal_remote_url(url: &str) -> bool {
    let u = url.trim();
    if u.is_empty() {
        return false;
    }
    if let Some((scheme, rest)) = u.split_once("://") {
        return !rest.is_empty()
            && matches!(
                scheme.to_ascii_lowercase().as_str(),
                "http" | "https" | "ssh" | "git" | "git+ssh" | "ssh+git"
            );
    }
    if let Some((host, path)) = u.split_once(':') {
        return host.len() > 1
            && !path.is_empty()
            && !host.contains('/')
            && !host.eq_ignore_ascii_case("file");
    }
    false
}

/// Lexically normalize `.` and `..` components relative to `base` (returns `None` if `..` climbs
/// past `/` or the result is not absolute).
fn normalize_lexical(base: &Path, raw: &str) -> Option<PathBuf> {
    let joined = if Path::new(raw).is_absolute() { PathBuf::from(raw) } else { base.join(raw) };
    let mut out = PathBuf::new();
    for comp in joined.components() {
        match comp {
            std::path::Component::Prefix(p) => out.push(p.as_os_str()),
            std::path::Component::RootDir => out.push(comp.as_os_str()),
            std::path::Component::CurDir => {}
            std::path::Component::ParentDir => {
                if !out.pop() {
                    return None;
                }
            }
            std::path::Component::Normal(c) => out.push(c),
        }
    }
    out.is_absolute().then_some(out)
}

/// True when `repo` is a git submodule (its `.git` is a regular file pointing inside a parent
/// repository's `.git/.../modules/<name>` store).
fn is_submodule_gitdir(repo: &Path, canon_gd: &Path) -> bool {
    if !is_regular_file_nofollow(&repo.join(".git")) {
        return false;
    }
    let mut saw_git_dir = false;
    let mut saw_modules = false;
    for comp in canon_gd.components() {
        if let std::path::Component::Normal(s) = comp {
            let name = s.to_string_lossy();
            if name == ".git" || name.ends_with(".git") {
                saw_git_dir = true;
            } else if saw_git_dir && name == "modules" {
                saw_modules = true;
            } else if saw_modules {
                return true;
            }
        }
    }
    false
}

/// Fail closed if a non-worktree repository owns any registered linked worktree that still exists
/// outside `candidate_root` (deleting the owning clone would destroy detached-HEAD commits living
/// in those external worktrees).
fn check_live_external_worktrees(git_dir: &Path, candidate_root: &Path) -> Result<()> {
    let wt_root = git_dir.join("worktrees");
    let entries = match std::fs::read_dir(&wt_root) {
        Ok(rd) => rd,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => bail!("cannot inspect linked worktrees under {}: {e}", wt_root.display()),
    };
    for entry in entries {
        let entry = entry?;
        let ft = entry.file_type()?;
        let entry_path = entry.path();
        if ft.is_symlink() {
            bail!("unexpected symlink worktree entry {} (fail closed)", entry_path.display());
        }
        if !ft.is_dir() {
            continue;
        }
        let gitdir_file = entry_path.join("gitdir");
        let raw = match std::fs::read_to_string(&gitdir_file) {
            Ok(s) => s,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => bail!("cannot read {}: {e}", gitdir_file.display()),
        };
        let raw = raw.trim();
        if raw.is_empty() {
            continue;
        }
        let Some(dotgit_path) = normalize_lexical(&entry_path, raw) else {
            bail!("invalid worktree gitdir path '{raw}' in {}", gitdir_file.display());
        };
        let checkout = if dotgit_path.file_name().is_some_and(|n| n == ".git") {
            dotgit_path.parent().unwrap_or(&dotgit_path).to_path_buf()
        } else {
            dotgit_path
        };
        let resolved = resolve_existing_prefix(&checkout).unwrap_or_else(|| checkout.clone());
        let inside_candidate = checkout.starts_with(candidate_root)
            && resolved.starts_with(candidate_root);
        if inside_candidate {
            continue;
        }
        match std::fs::symlink_metadata(&resolved) {
            Ok(_) => bail!(
                "repo owns live external git worktree at {} (--force does not bypass archive safety — remove or prune external worktrees before deleting this repo)",
                resolved.display()
            ),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => bail!("cannot inspect external git worktree at {}: {e}", resolved.display()),
        }
    }
    Ok(())
}

/// Inspect a regular `.git` file's `gitdir:` target relative to `candidate_root`:
/// - `Ok(Some(target))` ONLY when the normalized target lies strictly INSIDE `candidate_root`,
///   no component along the path from `candidate_root` to `target` is a symlink (even a broken
///   one), AND either `target` itself or every git marker (`HEAD`, `objects`, `refs`, `commondir`)
///   specifically returns `ErrorKind::NotFound` (disposable internal orphan/stub).
/// - `Err(...)` (fail closed) whenever an external target is missing or unreadable (moved/unmounted/
///   deleted main repo or another folder removed in the same run), any path component is a symlink,
///   or any non-`NotFound` I/O error (such as `PermissionDenied`) occurs while probing an internal
///   target or its markers.
/// - `Ok(None)` when `.git` is a directory or points to a present gitdir that should be inspected by git.
fn check_internal_orphan_gitdir(dir: &Path, candidate_root: &Path) -> Result<Option<PathBuf>> {
    let dotgit = dir.join(".git");
    if !std::fs::symlink_metadata(&dotgit)?.is_file() {
        return Ok(None);
    }
    let text = std::fs::read_to_string(&dotgit)?;
    let Some(raw) = text.lines().next().and_then(|l| l.strip_prefix("gitdir:")).map(str::trim) else {
        return Ok(None);
    };
    if raw.is_empty() {
        return Ok(None);
    }
    let Some(lexical) = normalize_lexical(dir, raw) else {
        bail!("invalid gitdir path '{raw}' in {}", dotgit.display());
    };
    if !lexical.starts_with(candidate_root) || lexical == candidate_root {
        let resolved = resolve_existing_prefix(&lexical).unwrap_or_else(|| lexical.clone());
        return match std::fs::symlink_metadata(&resolved) {
            Ok(_) => Ok(None),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => bail!(
                "git worktree target {} is missing outside candidate (main repo moved, unmounted, or deleted; inspect or remove manually)",
                resolved.display()
            ),
            Err(e) => bail!(
                "git worktree target {} is unreadable outside candidate: {e}",
                resolved.display()
            ),
        };
    }
    // Walk every component from `candidate_root` down to `lexical`: if any component is a symlink
    // (including a broken symlink pointing outside the candidate), fail closed.
    let mut cur = candidate_root.to_path_buf();
    if let Ok(rel) = lexical.strip_prefix(candidate_root) {
        for comp in rel.components() {
            cur.push(comp);
            match std::fs::symlink_metadata(&cur) {
                Ok(m) if m.file_type().is_symlink() => bail!(
                    "git worktree target {} traverses symlink {} (fail closed)",
                    lexical.display(),
                    cur.display()
                ),
                Ok(_) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => break,
                Err(e) => return Err(e.into()),
            }
        }
    }
    match std::fs::symlink_metadata(&lexical) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Some(lexical)),
        Err(e) => Err(e.into()),
        Ok(m) if m.is_dir() => {
            for entry in ["HEAD", "objects", "refs", "commondir"] {
                match std::fs::symlink_metadata(lexical.join(entry)) {
                    Ok(_) => return Ok(None),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e.into()),
                }
            }
            Ok(Some(lexical))
        }
        Ok(_) => Ok(None),
    }
}

/// Recursively discover git repositories and worktrees (`.git` files or directories) under `root`
/// with no depth cap, never following symlinks or crossing filesystems, ignoring empty `.git`
/// marker files (such as `uv` sdists) and skipping `.git/` and Cargo profile output trees so scans
/// stay fast. Fails closed on I/O errors or symlink/non-regular `.git`.
fn discover_git_repos(root: &Path) -> Result<Vec<DiscoveredRepo>> {
    use std::os::unix::fs::MetadataExt;
    let root_meta = std::fs::symlink_metadata(root)?;
    if !root_meta.is_dir() {
        return Ok(Vec::new());
    }
    let root_dev = root_meta.dev();
    let mut repos = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let dotgit = dir.join(".git");
        match std::fs::symlink_metadata(&dotgit) {
            Ok(m) if m.file_type().is_symlink() => {
                bail!("unexpected symlink .git at {} (fail closed)", dotgit.display());
            }
            Ok(m) if m.is_file() || m.is_dir() => {
                let empty_file = m.is_file()
                    && (m.len() == 0
                        || (m.len() <= 4096
                            && std::fs::read_to_string(&dotgit)
                                .map(|s| s.trim().is_empty())
                                .unwrap_or(false)));
                if !empty_file {
                    let rel = dir
                        .strip_prefix(root)
                        .ok()
                        .map(|r| r.to_string_lossy().into_owned())
                        .unwrap_or_default();
                    repos.push(DiscoveredRepo { path: dir.clone(), rel });
                }
            }
            Ok(_) => bail!("unexpected non-regular .git entry at {} (fail closed)", dotgit.display()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        let dir_is_cargo_target = has_cargo_target_marker(&dir);
        for entry in std::fs::read_dir(&dir)? {
            let entry = entry?;
            if !entry.file_type()?.is_dir() {
                continue;
            }
            let name = entry.file_name();
            if name == ".git" || name == "node_modules" || name == "__pycache__" || name == ".pytest_cache" {
                continue;
            }
            if dir_is_cargo_target
                && matches!(
                    name.to_str(),
                    Some("debug" | "release" | "deps" | "build" | "incremental" | ".fingerprint" | "doc" | "package" | "tmp")
                )
            {
                continue;
            }
            let child = entry.path();
            if is_cargo_profile_dir(&child) {
                continue;
            }
            if entry.metadata()?.dev() == root_dev {
                stack.push(child);
            }
        }
    }
    repos.sort_by(|a, b| a.rel.cmp(&b.rel));
    Ok(repos)
}

fn run_git_repo<I, S>(repo: &Path, args: I, index: Option<&Path>) -> Result<Vec<u8>>
where
    I: IntoIterator<Item = S>,
    S: AsRef<std::ffi::OsStr>,
{
    let args: Vec<std::ffi::OsString> = args.into_iter().map(|s| s.as_ref().to_os_string()).collect();
    let mut cmd = Command::new("git");
    cmd.env("GIT_OPTIONAL_LOCKS", "0")
        .arg("-C")
        .arg(repo)
        .arg("--git-dir=.git")
        .arg("--work-tree=.")
        .args(["-c", "core.fsmonitor=false", "-c", "core.hooksPath=/dev/null"])
        .args(&args);
    if let Some(i) = index {
        cmd.env("GIT_INDEX_FILE", i);
    }
    let o = cmd.output()?;
    if !o.status.success() {
        bail!("git {args:?} in {} failed: {}", repo.display(), String::from_utf8_lossy(&o.stderr).trim());
    }
    Ok(o.stdout)
}

fn git_config_scoped(repo: &Path, pattern: &str) -> Result<Vec<(String, String, String)>> {
    let o = Command::new("git")
        .env("GIT_OPTIONAL_LOCKS", "0")
        .arg("-C")
        .arg(repo)
        .arg("--git-dir=.git")
        .args([
            "-c",
            "core.fsmonitor=false",
            "-c",
            "core.hooksPath=/dev/null",
            "config",
            "--show-scope",
            "--null",
            "--get-regexp",
            pattern,
        ])
        .output()?;
    if o.status.code() == Some(1) && o.stderr.is_empty() {
        return Ok(Vec::new());
    }
    if !o.status.success() {
        bail!(
            "git config {pattern} in {} failed: {}",
            repo.display(),
            String::from_utf8_lossy(&o.stderr).trim()
        );
    }
    let mut out = Vec::new();
    let mut parts = o.stdout.split(|&b| b == 0);
    while let Some(scope_b) = parts.next() {
        if scope_b.is_empty() {
            continue;
        }
        let Some(kv_b) = parts.next() else {
            bail!("malformed git config --show-scope --null output in {}", repo.display());
        };
        let scope = String::from_utf8_lossy(scope_b).into_owned();
        let kv = String::from_utf8_lossy(kv_b);
        let (k, v) = kv.split_once('\n').unwrap_or((kv.as_ref(), ""));
        out.push((scope, k.to_string(), v.to_string()));
    }
    Ok(out)
}

fn git_ref_exists(repo: &Path, rev: &str) -> Result<bool> {
    let o = Command::new("git")
        .env("GIT_OPTIONAL_LOCKS", "0")
        .arg("-C")
        .arg(repo)
        .arg("--git-dir=.git")
        .args(["rev-parse", "--verify", "-q", rev])
        .output()?;
    if o.status.success() {
        Ok(true)
    } else if o.status.code() == Some(1) && o.stderr.is_empty() {
        Ok(false)
    } else {
        bail!("git rev-parse {rev} in {} failed: {}", repo.display(), String::from_utf8_lossy(&o.stderr).trim());
    }
}

fn run_git_repo_stdin<I, S>(repo: &Path, args: I, stdin_data: &str) -> Result<Vec<u8>>
where
    I: IntoIterator<Item = S>,
    S: AsRef<std::ffi::OsStr>,
{
    use std::io::Write;
    let args: Vec<std::ffi::OsString> = args.into_iter().map(|s| s.as_ref().to_os_string()).collect();
    let mut child = Command::new("git")
        .env("GIT_OPTIONAL_LOCKS", "0")
        .arg("-C")
        .arg(repo)
        .arg("--git-dir=.git")
        .arg("--work-tree=.")
        .args(["-c", "core.fsmonitor=false", "-c", "core.hooksPath=/dev/null"])
        .args(&args)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()?;
    let mut stdin = child.stdin.take();
    let write_res = std::thread::scope(|s| {
        let writer = s.spawn(move || -> std::io::Result<()> {
            if let Some(mut pipe) = stdin.take() {
                pipe.write_all(stdin_data.as_bytes())?;
            }
            Ok(())
        });
        let out = child.wait_with_output();
        let w = writer.join().unwrap_or_else(|_| Err(std::io::Error::other("stdin writer panicked")));
        (out, w)
    });
    let o = write_res.0?;
    if !o.status.success() {
        bail!("git {args:?} in {} failed: {}", repo.display(), String::from_utf8_lossy(&o.stderr).trim());
    }
    write_res.1?;
    Ok(o.stdout)
}

fn repo_rev_args(state: &GitRepoState) -> Vec<&'static str> {
    let mut args = Vec::new();
    if !state.is_linked_worktree {
        args.push("--branches");
        // Omit `--tags` ONLY for submodules (`.git/.../modules/...`), whose fetched upstream tags
        // live directly in `refs/tags/*` (#621) and would otherwise produce needless bundles across
        // clean worktrees. Standalone clones keep `--tags` even with a network remote so local-only
        // tags are always archived.
        if !state.is_submodule {
            args.push("--tags");
        }
    }
    args
}

/// Build the `--stdin` revision input for `git rev-list` and `git bundle create`: exact positive
/// refs (`HEAD`, single `refs/stash`, preserved tracking refs) plus exact
/// `^<refname>` exclusions for non-local network remote refs (immune to remote-prefix collisions
/// like `"a"` vs `"a/b"` and never bounded by `ARG_MAX`).
fn repo_rev_stdin(state: &GitRepoState) -> String {
    let mut buf = String::new();
    if state.has_head {
        buf.push_str("HEAD\n");
    }
    if !state.is_linked_worktree {
        if state.stash_shas.len() == 1 {
            buf.push_str("refs/stash\n");
        }
        for r in &state.preserved_remote_refs {
            buf.push_str(r);
            buf.push('\n');
        }
    }
    for (_, r) in &state.excluded_remote_refs {
        buf.push('^');
        buf.push_str(r);
        buf.push('\n');
    }
    buf
}

fn repo_has_positive_revs(state: &GitRepoState) -> bool {
    !repo_rev_args(state).is_empty()
        || state.has_head
        || (!state.is_linked_worktree && (state.stash_shas.len() == 1 || !state.preserved_remote_refs.is_empty()))
}

fn verify_git_bundle(repo: &Path, bundle: &Path) -> Result<()> {
    run_git_repo(repo, [std::ffi::OsStr::new("bundle"), std::ffi::OsStr::new("verify"), bundle.as_os_str()], None)?;
    Ok(())
}

/// Read-only inspection of one discovered git repo/worktree (safe for `--plan` and `--apply`).
fn inspect_git_repo(repo: &Path, candidate_root: &Path) -> Result<GitRepoState> {
    use std::os::unix::ffi::OsStrExt;
    if let Some(orphan_gd) = check_internal_orphan_gitdir(repo, candidate_root)? {
        return Ok(GitRepoState {
            orphan_gitdir: Some(orphan_gd),
            is_linked_worktree: false,
            is_submodule: false,
            common_dir: PathBuf::new(),
            registered_worktree_common_dir: None,
            excluded_remote_refs: Vec::new(),
            preserved_remote_refs: Vec::new(),
            has_head: false,
            stash_shas: Vec::new(),
            has_unpushed: false,
            has_dirty: false,
            dirty_bytes: 0,
            has_ignored: false,
        });
    }
    let dirs_out = String::from_utf8_lossy(&run_git_repo(
        repo,
        [
            "rev-parse",
            "--path-format=absolute",
            "--git-dir",
            "--git-common-dir",
            "--is-shallow-repository",
        ],
        None,
    )?)
    .into_owned();
    let mut lines = dirs_out.lines().map(str::trim).filter(|l| !l.is_empty());
    let (Some(raw_gd), Some(raw_cd), Some(raw_shallow)) = (lines.next(), lines.next(), lines.next()) else {
        bail!("git rev-parse returned incomplete paths in {}", repo.display());
    };
    let is_shallow = raw_shallow == "true";
    let gd = PathBuf::from(raw_gd);
    let cd = PathBuf::from(raw_cd);
    let canon_gd = gd.canonicalize().unwrap_or_else(|_| gd.clone());
    let canon_cd = cd.canonicalize().unwrap_or_else(|_| cd.clone());
    let is_linked_worktree = canon_gd != canon_cd;
    let is_submodule = !is_linked_worktree && is_submodule_gitdir(repo, &canon_gd);
    if !is_linked_worktree {
        check_live_external_worktrees(&canon_gd, candidate_root)?;
    }
    let registered_worktree_common_dir = if is_linked_worktree {
        std::fs::read_to_string(canon_gd.join("gitdir"))
            .ok()
            .and_then(|back| {
                let raw = back.trim();
                let back_path = if Path::new(raw).is_absolute() {
                    PathBuf::from(raw)
                } else {
                    canon_gd.join(raw)
                };
                let back_canon = back_path.canonicalize().ok()?;
                let repo_dotgit = repo.join(".git").canonicalize().ok()?;
                (back_canon == repo_dotgit).then_some(canon_cd.clone())
            })
    } else {
        None
    };

    // Refuse before running `git status` or `git add` if the repository's own config defines any
    // clean/smudge/process filter (prevents repo-controlled command execution while ignoring
    // system/global defaults such as `/etc/gitconfig`'s `filter.lfs.*`).
    for (scope, key, val) in git_config_scoped(repo, r"^filter\..*\.(clean|smudge|process)$")? {
        if matches!(scope.as_str(), "local" | "worktree") && !val.trim().is_empty() {
            bail!(
                "repo config defines filter '{key}' (refusing to execute repo-defined filters; --force does not bypass archive safety — inspect/archive manually and remove the filter or directory)"
            );
        }
    }

    // Classify configured remotes into real non-local network remotes vs local-path remotes, then
    // assign every concrete `refs/remotes/*` ref by longest-matching configured remote name so
    // exact remote boundaries (e.g. `"a"` vs `"a/b"`) never collide and local-remote branches are
    // preserved.
    let mut remote_urls: HashMap<String, Vec<String>> = HashMap::new();
    for (_scope, key, val) in git_config_scoped(repo, r"^remote\..*\.url$")? {
        if let Some(name) = key.strip_prefix("remote.").and_then(|s| s.strip_suffix(".url")) {
            if !name.is_empty() {
                remote_urls.entry(name.to_string()).or_default().push(val);
            }
        }
    }
    let remote_is_nonlocal: HashMap<String, bool> = remote_urls
        .into_iter()
        .map(|(name, urls)| {
            let ok = !urls.is_empty() && urls.iter().all(|u| is_nonlocal_remote_url(u));
            (name, ok)
        })
        .collect();
    let has_nonlocal_remote = remote_is_nonlocal.values().any(|&v| v);
    let mut remote_names_by_len: Vec<&str> = remote_is_nonlocal.keys().map(String::as_str).collect();
    remote_names_by_len.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));

    let mut excluded_remote_refs = Vec::new();
    let mut preserved_remote_refs = Vec::new();
    let refs_out = String::from_utf8_lossy(&run_git_repo(
        repo,
        ["for-each-ref", "--format=%(objectname)\t%(refname)\t%(symref)", "refs/remotes"],
        None,
    )?)
    .into_owned();
    for line in refs_out.lines() {
        let mut cols = line.split('\t');
        let (Some(sha), Some(refname), symref) = (cols.next(), cols.next(), cols.next()) else {
            continue;
        };
        if sha.is_empty() || refname.is_empty() || symref.is_some_and(|s| !s.is_empty()) {
            continue;
        }
        let tail = refname.strip_prefix("refs/remotes/").unwrap_or("");
        let matched_nonlocal = remote_names_by_len
            .iter()
            .find(|&&r| tail.strip_prefix(r).is_some_and(|rest| rest.starts_with('/')))
            .and_then(|&r| remote_is_nonlocal.get(r).copied())
            .unwrap_or(false);
        // A standalone clone loses its entire object store. Tracking refs may predate
        // set-url, resolve through insteadOf, or point back here via an SSH alias. Never
        // subtract their history, and preserve even tips reachable only through those refs.
        if (is_linked_worktree || is_submodule) && matched_nonlocal {
            excluded_remote_refs.push((sha.to_string(), refname.to_string()));
        } else {
            preserved_remote_refs.push(refname.to_string());
        }
    }

    // A shallow repository without a verified non-local remote boundary produces a bundle that
    // passes `git bundle verify` yet fails on `git fetch` because shallow parent commits are absent.
    if is_shallow && (!has_nonlocal_remote || excluded_remote_refs.is_empty()) {
        bail!(
            "shallow git repo without a trusted remote boundary cannot be safely bundled (--force does not bypass archive safety — unshallow or remove manually)"
        );
    }

    let has_head = git_ref_exists(repo, "HEAD")?;
    let stash_shas = if !is_linked_worktree && git_ref_exists(repo, "refs/stash")? {
        String::from_utf8_lossy(&run_git_repo(repo, ["rev-list", "-g", "refs/stash"], None)?)
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty())
            .map(str::to_string)
            .collect()
    } else {
        Vec::new()
    };

    let mut state = GitRepoState {
        orphan_gitdir: None,
        is_linked_worktree,
        is_submodule,
        common_dir: canon_cd,
        registered_worktree_common_dir,
        excluded_remote_refs,
        preserved_remote_refs,
        has_head,
        stash_shas,
        has_unpushed: false,
        has_dirty: false,
        dirty_bytes: 0,
        has_ignored: false,
    };
    if repo_has_positive_revs(&state) {
        let mut check: Vec<&str> = vec!["rev-list", "--max-count=1"];
        check.extend(repo_rev_args(&state));
        check.push("--stdin");
        let stdin_data = repo_rev_stdin(&state);
        state.has_unpushed = !run_git_repo_stdin(repo, &check, &stdin_data)?.is_empty();
    }
    if !state.has_unpushed && state.stash_shas.len() > 1 {
        let mut stdin_data = String::new();
        for sha in &state.stash_shas {
            stdin_data.push_str(sha);
            stdin_data.push('\n');
        }
        for (_, r) in &state.excluded_remote_refs {
            stdin_data.push('^');
            stdin_data.push_str(r);
            stdin_data.push('\n');
        }
        state.has_unpushed = !run_git_repo_stdin(repo, ["rev-list", "--max-count=1", "--stdin"], &stdin_data)?.is_empty();
    }

    let status = run_git_repo(
        repo,
        ["status", "--porcelain=v1", "-z", "--untracked-files=all", "--ignored=matching", "--no-renames"],
        None,
    )?;
    for entry in status.split(|&b| b == 0) {
        if entry.len() <= 3 {
            continue;
        }
        if &entry[..3] == b"!! " {
            state.has_ignored = true;
            continue;
        }
        state.has_dirty = true;
        let rel = Path::new(std::ffi::OsStr::from_bytes(&entry[3..]));
        match std::fs::symlink_metadata(repo.join(rel)) {
            Ok(m) if m.is_file() || m.file_type().is_symlink() => {
                state.dirty_bytes = state.dirty_bytes.saturating_add(m.len());
            }
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
    }
    let limit = max_git_archive_dirty_bytes();
    if state.dirty_bytes > limit {
        bail!(
            "dirty/untracked files ({}) exceed {} archive cap (--force does not bypass archive safety — commit, clean, or move large files before removing)",
            human_bytes(state.dirty_bytes),
            human_bytes(limit)
        );
    }
    Ok(state)
}

/// Plan-time visibility and fail-closed verification for git repos inside `builds`/`task-caches`/`tmp`
/// and root/nested git repos/clones inside `worktrees`.
fn inspect_tree_git_repos(
    kind: &str,
    canon: &Path,
    skip_root: bool,
    reasons: &mut Vec<String>,
    notes: &mut Vec<String>,
) {
    let default_scope = if kind == "worktrees" { "nested" } else { "contained" };
    let repos = match discover_git_repos(canon) {
        Ok(r) => r,
        Err(e) => {
            reasons.push(format!("{default_scope} git repo scan failed (fail closed): {e:#}"));
            return;
        }
    };
    for repo in repos {
        let is_root_wt = kind == "worktrees" && repo.rel.is_empty();
        if skip_root && repo.rel.is_empty() {
            continue;
        }
        let scope = if is_root_wt { "worktree" } else { default_scope };
        match inspect_git_repo(&repo.path, canon) {
            Err(e) => reasons.push(format!(
                "{scope} git repo '{}' check failed (fail closed): {e:#}",
                repo.display_rel()
            )),
            Ok(st) => {
                if let Some(gd) = &st.orphan_gitdir {
                    notes.push(format!(
                        "{scope} orphan worktree '{}' (its git metadata {} is gone; nothing to archive through git)",
                        repo.display_rel(),
                        gd.display()
                    ));
                    continue;
                }
                let what = if st.is_linked_worktree { "worktree" } else { "repo" };
                let ign = if st.has_ignored { "; ignored files not archived" } else { "" };
                if is_root_wt {
                    if st.has_ignored {
                        notes.push("ignored files not archived".to_string());
                    }
                    continue;
                }
                let mut changes = Vec::new();
                if st.has_unpushed {
                    changes.push("unpushed commits");
                }
                if st.has_dirty {
                    changes.push("uncommitted changes");
                }
                if !changes.is_empty() {
                    notes.push(format!(
                        "{scope} git {what} '{}' has {} (will archive to gc-archive before removal{ign})",
                        repo.display_rel(),
                        changes.join(" and ")
                    ));
                } else if kind != "worktrees" || st.has_ignored {
                    notes.push(format!("{scope} git {what} '{}' (clean{ign})", repo.display_rel()));
                }
            }
        }
    }
}

fn sanitize_archive_label(raw: &str) -> String {
    use sha2::{Digest, Sha256};
    let cleaned: String = raw
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') { c } else { '-' })
        .collect();
    if cleaned.len() <= 100 {
        cleaned
    } else {
        let digest = format!("{:x}", Sha256::digest(raw.as_bytes()));
        format!("{}-{}", &cleaned[..88], &digest[..10])
    }
}

fn archive_repo_label(kind: &str, root: &Path, owner: Option<&str>, rel: &str) -> String {
    let base = if kind == "worktrees" {
        owner.unwrap_or("worktree").to_string()
    } else {
        let name = root.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
        format!("{kind}-{name}")
    };
    let full = if rel.is_empty() { base } else { format!("{base}--{rel}") };
    sanitize_archive_label(&full)
}

/// Bundle all stash reflog entries (`refs/stashes/0..N`) via a temporary bare gitdir sharing the
/// repo's object store through `objects/info/alternates`, never mutating the source repo.
fn archive_stashes_bundle(repo: &Path, state: &GitRepoState, dir: &Path, stem: &str, out_bundle: &Path) -> Result<bool> {
    let mut stdin_data = String::new();
    for sha in &state.stash_shas {
        stdin_data.push_str(sha);
        stdin_data.push('\n');
    }
    for (_, r) in &state.excluded_remote_refs {
        stdin_data.push('^');
        stdin_data.push_str(r);
        stdin_data.push('\n');
    }
    if run_git_repo_stdin(repo, ["rev-list", "--max-count=1", "--stdin"], &stdin_data)?.is_empty() {
        return Ok(false);
    }
    let tmp_gd = dir.join(format!("{stem}.stashes-gd"));
    let res: Result<()> = (|| {
        std::fs::create_dir_all(tmp_gd.join("objects/info"))?;
        std::fs::create_dir_all(tmp_gd.join("refs/stashes"))?;
        std::fs::write(tmp_gd.join("HEAD"), format!("{}\n", state.stash_shas[0]))?;
        let mut alt = format!("{}\n", state.common_dir.join("objects").display());
        if let Ok(extra) = std::fs::read_to_string(state.common_dir.join("objects/info/alternates")) {
            alt.push_str(&extra);
        }
        std::fs::write(tmp_gd.join("objects/info/alternates"), alt)?;
        for (idx, sha) in state.stash_shas.iter().enumerate() {
            std::fs::write(tmp_gd.join(format!("refs/stashes/{idx}")), format!("{sha}\n"))?;
        }
        let has_remote_refs = !state.excluded_remote_refs.is_empty();
        if has_remote_refs {
            let mut packed = String::new();
            for (sha, refname) in &state.excluded_remote_refs {
                packed.push_str(sha);
                packed.push(' ');
                packed.push_str(refname);
                packed.push('\n');
            }
            std::fs::write(tmp_gd.join("packed-refs"), packed)?;
        }
        let mut cmd = Command::new("git");
        cmd.env("GIT_OPTIONAL_LOCKS", "0")
            .arg("--git-dir")
            .arg(&tmp_gd)
            .args(["-c", "core.fsmonitor=false", "-c", "core.hooksPath=/dev/null", "bundle", "create"])
            .arg(out_bundle)
            .arg("--glob=refs/stashes/*");
        if has_remote_refs {
            cmd.args(["--not", "--remotes"]);
        }
        let o = cmd.output()?;
        if !o.status.success() {
            bail!(
                "archive: git stash bundle create in {} failed: {}",
                repo.display(),
                String::from_utf8_lossy(&o.stderr).trim()
            );
        }
        verify_git_bundle(repo, out_bundle)?;
        Ok(())
    })();
    let _ = std::fs::remove_dir_all(&tmp_gd);
    if let Err(e) = res {
        let _ = std::fs::remove_file(out_bundle);
        return Err(e);
    }
    Ok(true)
}

/// Archive one git repository/worktree's unpushed commits (bundle, verified via `git bundle verify`)
/// and uncommitted changes incl. untracked files (streamed `.patch`) under `work/data/gc-archive/`.
/// Ignored files (build output) are not kept.
fn archive_git_repo(
    ws: &Workspace,
    repo: &Path,
    label: &str,
    state: &GitRepoState,
    exclude_unborn_nested: &[String],
) -> Result<Vec<String>> {
    use std::os::unix::fs::PermissionsExt;
    if state.orphan_gitdir.is_some() {
        return Ok(Vec::new());
    }
    let limit = max_git_archive_dirty_bytes();
    if state.dirty_bytes > limit {
        bail!(
            "archive: dirty/untracked files ({}) in {} exceed {} archive cap (--force does not bypass archive safety — commit, clean, or move large files before removing)",
            human_bytes(state.dirty_bytes),
            repo.display(),
            human_bytes(limit)
        );
    }
    let dir = ws.data_dir.join("gc-archive");
    std::fs::create_dir_all(&dir)?;
    let stem = format!(
        "{}-{}-{}-{}",
        chrono::Utc::now().format("%Y%m%dT%H%M%SZ"),
        label,
        std::process::id(),
        &uuid::Uuid::new_v4().simple().to_string()[..8]
    );
    let named = |ext: &str| dir.join(format!("{stem}.{ext}"));
    let tmp_index = named("index");
    let patch_path = named("patch");
    let mut written = Vec::new();
    let res: Result<()> = (|| {
        if repo_has_positive_revs(state) {
            let revs = repo_rev_args(state);
            let stdin_data = repo_rev_stdin(state);
            let mut check: Vec<&str> = vec!["rev-list", "--max-count=1"];
            check.extend(&revs);
            check.push("--stdin");
            if !run_git_repo_stdin(repo, &check, &stdin_data)?.is_empty() {
                let f = named("bundle");
                let mut bundle_args: Vec<std::ffi::OsString> = vec!["bundle".into(), "create".into(), f.as_os_str().to_os_string()];
                bundle_args.extend(revs.iter().map(Into::into));
                bundle_args.push("--stdin".into());
                run_git_repo_stdin(repo, &bundle_args, &stdin_data)?;
                if let Err(e) = verify_git_bundle(repo, &f) {
                    let _ = std::fs::remove_file(&f);
                    return Err(e);
                }
                written.push(f.display().to_string());
            }
        }
        if !state.is_linked_worktree && state.stash_shas.len() > 1 {
            let sf = named("stashes.bundle");
            if archive_stashes_bundle(repo, state, &dir, &stem, &sf)? {
                written.push(sf.display().to_string());
            }
        }
        // Stage everything into a copy of the index so the real one is untouched.
        let real_index = PathBuf::from(
            String::from_utf8_lossy(&run_git_repo(
                repo,
                ["rev-parse", "--path-format=absolute", "--git-path", "index"],
                None,
            )?)
            .trim(),
        );
        if real_index.is_file() {
            std::fs::copy(&real_index, &tmp_index)?;
            let _ = std::fs::set_permissions(&tmp_index, std::fs::Permissions::from_mode(0o600));
        } else if state.has_head {
            run_git_repo(repo, ["read-tree", "HEAD"], Some(&tmp_index))?;
        }
        let base_tree = if state.has_head {
            "HEAD".to_string()
        } else {
            String::from_utf8_lossy(&run_git_repo(repo, ["hash-object", "-t", "tree", "/dev/null"], None)?)
                .trim()
                .to_string()
        };
        let path_excludes: Vec<String> = exclude_unborn_nested
            .iter()
            .map(|rel| format!(":(exclude,literal){rel}"))
            .collect();
        let mut add_args: Vec<&str> = vec!["add", "-A", "--", "."];
        add_args.extend(path_excludes.iter().map(String::as_str));
        run_git_repo(repo, &add_args, Some(&tmp_index))?;
        // Stream diff straight to the patch file (never buffering full diff in RAM) with external
        // diff drivers and textconv disabled.
        let patch_file = std::fs::File::create(&patch_path)?;
        let o = Command::new("git")
            .env("GIT_OPTIONAL_LOCKS", "0")
            .env("GIT_INDEX_FILE", &tmp_index)
            .arg("-C")
            .arg(repo)
            .arg("--git-dir=.git")
            .arg("--work-tree=.")
            .args(["-c", "core.fsmonitor=false", "-c", "core.hooksPath=/dev/null"])
            .args(["diff", "--cached", "--binary", "--no-ext-diff", "--no-textconv", &base_tree])
            .stdout(std::process::Stdio::from(patch_file))
            .stderr(std::process::Stdio::piped())
            .output()?;
        if !o.status.success() {
            bail!(
                "git diff in {} failed: {}",
                repo.display(),
                String::from_utf8_lossy(&o.stderr).trim()
            );
        }
        if std::fs::metadata(&patch_path)?.len() > 0 {
            written.push(patch_path.display().to_string());
        } else {
            let _ = std::fs::remove_file(&patch_path);
        }
        Ok(())
    })();
    let _ = std::fs::remove_file(&tmp_index);
    if let Err(e) = res {
        let _ = std::fs::remove_file(&patch_path);
        for f in &written {
            let _ = std::fs::remove_file(f);
        }
        return Err(e);
    }
    Ok(written)
}

/// Discover, inspect, and archive every git repository/worktree inside `root`. Fails closed (and
/// removes any partial archive files written during this attempt) if discovery, inspection, or
/// archiving fails for any repo. Returns `(archive_paths, external_registered_worktrees_deepest_first)`.
fn archive_tree_git_repos(
    ws: &Workspace,
    root: &Path,
    kind: &str,
    owner: Option<&str>,
    skip_root: bool,
) -> Result<(Vec<String>, Vec<(PathBuf, PathBuf)>)> {
    let discovered = discover_git_repos(root)?;
    let mut inspected = Vec::new();
    for repo in discovered {
        if skip_root && repo.rel.is_empty() {
            continue;
        }
        let state = inspect_git_repo(&repo.path, root)?;
        inspected.push((repo, state));
    }
    let mut all_written = Vec::new();
    let mut unregister = Vec::new();
    for (repo, state) in &inspected {
        if state.orphan_gitdir.is_some() {
            continue;
        }
        let exclude_unborn: Vec<String> = inspected
            .iter()
            .filter(|(other, other_st)| {
                other_st.orphan_gitdir.is_none()
                    && !other_st.has_head
                    && other.path != repo.path
                    && other.path.starts_with(&repo.path)
            })
            .filter_map(|(other, _)| other.path.strip_prefix(&repo.path).ok()?.to_str().map(str::to_string))
            .collect();
        let label = archive_repo_label(kind, root, owner, &repo.rel);
        match archive_git_repo(ws, &repo.path, &label, state, &exclude_unborn) {
            Ok(files) => all_written.extend(files),
            Err(e) => {
                for f in &all_written {
                    let _ = std::fs::remove_file(f);
                }
                return Err(e);
            }
        }
        if let Some(common) = &state.registered_worktree_common_dir {
            let is_top_worktree = kind == "worktrees" && repo.rel.is_empty();
            if !is_top_worktree && !common.starts_with(root) {
                unregister.push((repo.path.clone(), common.clone()));
            }
        }
    }
    // Unregister nested/contained linked worktrees deepest-first before removing the outer tree.
    unregister.sort_by(|a, b| b.0.components().count().cmp(&a.0.components().count()).then_with(|| b.0.cmp(&a.0)));
    Ok((all_written, unregister))
}

/// Archive the worktree's (and any nested git clones') unpushed commits (bundle) and uncommitted
/// changes incl. untracked files (patch) under `work/data/gc-archive/`.
#[cfg(test)]
fn archive_unpushed(ws: &Workspace, wt: &Path, owner: &str) -> Result<Vec<String>> {
    let (files, _) = archive_tree_git_repos(ws, wt, "worktrees", Some(owner), false)?;
    Ok(files)
}

fn unregister_linked_worktrees(worktrees: &[(PathBuf, PathBuf)]) -> Result<()> {
    for (wt, common) in worktrees {
        let o = Command::new("git")
            .arg("--git-dir")
            .arg(common)
            .args(["worktree", "remove", "--force", "--force"])
            .arg(wt)
            .output()?;
        if !o.status.success() {
            bail!(
                "git worktree remove {} failed (repository {}): {}",
                wt.display(),
                common.display(),
                String::from_utf8_lossy(&o.stderr).trim()
            );
        }
    }
    Ok(())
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

/// Archive (worktrees, builds, task-caches, tmp with git repos/nested clones), write the audit row,
/// remove, then record the result on that row.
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
    let remnant = c.kind == "worktrees" && missing_git_entry(&path)?;
    let freed_bytes = if remnant { 0 } else { c.bytes };
    let (archive, unregister_wts) = if remnant {
        // No index to distinguish source from disposable output. Move everything intact,
        // including read-only caches, without chmod or a destructive cross-device fallback.
        let dir = ws.data_dir.join("gc-archive");
        std::fs::create_dir_all(&dir)?;
        (vec![dir.join(format!("remnant-{}", uuid::Uuid::new_v4())).display().to_string()], Vec::new())
    } else if matches!(c.kind.as_str(), "worktrees" | "builds" | "task-caches" | "tmp") {
        archive_tree_git_repos(ws, &path, &c.kind, c.owner.as_deref(), orphan.is_some())?
    } else {
        (Vec::new(), Vec::new())
    };
    let mut details = provenance(host, actor);
    details["kind"] = c.kind.clone().into();
    details["path"] = c.path.clone().into();
    if c.kind == "kache" {
        // The audit row shows what kache freed (set once it has run), never the preview's estimate.
        details["planned_bytes"] = c.bytes.into();
        details["bytes"] = 0.into();
    } else {
        details["bytes"] = freed_bytes.into();
    }
    details["forced"] = forced.into();
    details["overridden_reasons"] = if forced { c.live_reasons.clone().into() } else { serde_json::json!([]) };
    details["archive"] = archive.clone().into();
    if !c.notes.is_empty() {
        details["notes"] = c.notes.clone().into();
    }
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
            let result = if remnant {
                // The pending row records the destination for crash recovery. Only
                // retain it in the final audit if the move actually succeeded.
                details["archive"] = serde_json::json!([]);
                if !missing_git_entry(&path)? {
                    bail!("worktree acquired a .git entry during removal");
                }
                std::fs::rename(&path, &archive[0])?;
                details["archive"] = archive.clone().into();
                "removed (missing .git, archived entire directory)".to_string()
            } else {
                make_removable(&path)?;
                unregister_linked_worktrees(&unregister_wts)?;
                match &orphan {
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
        _ => (|| {
            make_removable(&path)?;
            unregister_linked_worktrees(&unregister_wts)?;
            if path.exists() {
                std::fs::remove_dir_all(&path)?;
            }
            Ok("removed".to_string())
        })(),
    };
    details["result"] = match &res { Ok(r) => r.clone(), Err(e) => format!("failed: {e:#}") }.into();
    if let Some((reclaimed, _)) = &kache_gc {
        details["bytes"] = (*reclaimed).into();
    }
    conn.execute("UPDATE events SET details_json = ?1 WHERE id = ?2", params![details.to_string(), id])?;
    res?;
    let (bytes, notes) = kache_gc.unwrap_or((freed_bytes, Vec::new()));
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

    /// A fake `docker`: `ps` lists `<id> <state>` lines and `inspect` prints them as docker does.
    /// Each container is (id, name, running, mount sources).
    fn fake_docker(dir: &Path, name: &str, containers: &[(&str, &str, bool, Vec<PathBuf>)]) -> String {
        let all: Vec<serde_json::Value> = containers.iter().map(|(id, n, running, mounts)| serde_json::json!({
            "Id": id, "Name": format!("/{n}"), "State": {"Status": if *running { "running" } else { "exited" }, "Running": running},
            "Mounts": mounts.iter().map(|m| serde_json::json!({"Type": "bind", "Source": m.display().to_string(), "RW": false})).collect::<Vec<_>>(),
        })).collect();
        let json = dir.join(format!("{name}.json"));
        std::fs::write(&json, serde_json::to_vec(&all).unwrap()).unwrap();
        let ps_file = dir.join(format!("{name}.ps"));
        let ps_lines: String = containers
            .iter()
            .map(|(id, _, running, _)| format!("{id} {}\n", if *running { "running" } else { "exited" }))
            .collect();
        std::fs::write(&ps_file, ps_lines).unwrap();
        fake(
            dir,
            name,
            &format!("case \"$1\" in ps) cat '{}';; inspect) cat '{}';; esac", ps_file.display(), json.display()),
        )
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
    fn test_item1016_aged_remnant_skips_gc_and_uses_default_branch() {
        let _serial = one_at_a_time();
        let (_tmp, ws, conn) = scratch_ws(false);
        let actor = Actor::new(&ws, "agy", None).unwrap();
        let wt = ws.peers_dir.join("agy/tasks/leftover");
        std::fs::create_dir_all(&wt).unwrap();
        std::fs::write(wt.join("draft"), "work").unwrap();
        age(&wt.join("draft"), 5);
        age(&wt, 5);
        let report = apply(&ws, &conn, "h", &["worktrees"], 72, &actor, &quiet()).unwrap();
        assert!(report.removed.is_empty() && report.failed.is_empty());
        let kept = report.skipped.iter().find(|c| c.path == wt.to_str().unwrap()).unwrap();
        assert_eq!(kept.live_reasons, [REMNANT]);
        assert_eq!(kept.branch.as_deref(), Some("work/agy/leftover"));
        assert!(wt.join("draft").is_file());

        let remove = || remove_worktree(&ws, &conn, "leftover", false, &actor, &quiet());
        conn.execute("INSERT INTO items (title, status, created_at, updated_at) VALUES ('i', 'open', 't', 't')", []).unwrap();
        conn.execute("INSERT INTO reviews (item_id, author_peer, reviewer_peer, branch, status, created_at, updated_at)
            VALUES (?1, 'agy', 'agy', 'work/agy/leftover', 'pending', 't', 't')", [conn.last_insert_rowid()]).unwrap();
        assert!(remove().unwrap_err().to_string().contains("active review"));
        conn.execute("INSERT INTO worktrees (path, peer_id, task_slug, branch, created_at) VALUES (?1, 'agy', 'leftover', '', 't')", [wt.to_str().unwrap()]).unwrap();
        assert!(remove().unwrap_err().to_string().contains("active review"));
        conn.execute("UPDATE items SET status = 'cancelled'", []).unwrap();

        // Exercise a failed rename on systems that enforce the read-only mode.
        use std::os::unix::fs::PermissionsExt;
        let archive = ws.data_dir.join("gc-archive");
        std::fs::create_dir_all(&archive).unwrap();
        std::fs::set_permissions(&archive, std::fs::Permissions::from_mode(0o500)).unwrap();
        if std::fs::File::create(archive.join("probe")).is_err() {
            assert!(remove().is_err());
            let row = &audit(&conn, None, 1).unwrap()[0];
            assert!(row["result"].as_str().unwrap().starts_with("failed:"));
            assert_eq!(row["archive"], serde_json::json!([]));
            assert!(wt.join("draft").is_file());
        }
        std::fs::set_permissions(&archive, std::fs::Permissions::from_mode(0o700)).unwrap();
        remove().unwrap();
        assert!(!wt.exists());
    }

    #[test]
    fn test_item1016_remnant_archives_whole_tree_and_respects_live_refs() {
        let _serial = one_at_a_time();
        let (_tmp, ws, conn) = scratch_ws(false);
        let actor = Actor::new(&ws, "agy", None).unwrap();
        git(&ws.repo_root, &["init", "-q", "-b", "dev"]);
        std::fs::write(ws.repo_root.join(".gitignore"), "peerswarm.state/").unwrap();
        git(&ws.repo_root, &["add", ".gitignore"]);
        git(&ws.repo_root, &["commit", "-q", "-m", "parent"]);
        let index = ws.repo_root.join(".git/index");
        let before = std::fs::read(&index).unwrap();
        let wt = ws.peers_dir.join("agy/tasks/remnant");
        use std::os::unix::fs::PermissionsExt;
        std::fs::create_dir_all(wt.join(".pytest_cache")).unwrap();
        std::fs::set_permissions(wt.join(".pytest_cache"), std::fs::Permissions::from_mode(0o500)).unwrap();
        std::fs::write(wt.join("draft"), "keep").unwrap();
        let path = wt.display().to_string();
        let c = LiveContext::load(&ws, &conn, &quiet(), true).unwrap().candidate(&ws, &conn, "worktrees", &wt, None);
        assert!(c.branch.is_none() && c.live_reasons.iter().any(|r| r == REMNANT));
        std::os::unix::fs::symlink(ws.repo_root.join(".git"), wt.join(".git")).unwrap();
        assert!(remove_worktree(&ws, &conn, &path, true, &actor, &quiet()).is_err());
        std::fs::remove_file(wt.join(".git")).unwrap();
        conn.execute("INSERT INTO worktrees (path, peer_id, task_slug, branch, created_at) VALUES (?1, 'agy', 'remnant', 'custom', 't')", [&path]).unwrap();
        let listing = crate::state::list_worktrees(&ws, &conn, Some("agy")).unwrap();
        let listed = listing.iter().find(|w| w.path == path).unwrap();
        assert!(listed.head.is_empty() && listed.dirty);
        conn.execute("INSERT INTO items (title, status, created_at, updated_at) VALUES ('i', 'open', 't', 't')", []).unwrap();
        conn.execute("INSERT INTO reviews (item_id, author_peer, reviewer_peer, branch, status, created_at, updated_at)
            VALUES (?1, 'agy', 'agy', 'custom', 'changes_requested', 't', 't')", [conn.last_insert_rowid()]).unwrap();
        let remove = || remove_worktree(&ws, &conn, "remnant", false, &actor, &quiet());
        assert!(remove().unwrap_err().to_string().contains("active review"));
        conn.execute("UPDATE items SET status = 'done'", []).unwrap();
        conn.execute("INSERT INTO merges (branch, submitted_by, status, created_at, updated_at) VALUES ('custom', 'agy', 'pending', 't', 't')", []).unwrap();
        assert!(remove().unwrap_err().to_string().contains("active merge"));
        conn.execute("UPDATE merges SET status = 'merged'", []).unwrap();
        remove().unwrap();
        assert!(!wt.exists());
        let row = &audit(&conn, None, 1).unwrap()[0];
        assert_eq!(row["bytes"], 0);
        let saved = Path::new(row["archive"][0].as_str().unwrap());
        assert_eq!(std::fs::metadata(saved.join(".pytest_cache")).unwrap().permissions().mode() & 0o777, 0o500);
        assert_eq!(std::fs::read_to_string(saved.join("draft")).unwrap(), "keep");
        assert_eq!(std::fs::read(index).unwrap(), before);
        assert_eq!(conn.query_row("SELECT count(*) FROM worktrees", [], |r| r.get::<_, i64>(0)).unwrap(), 0);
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

    /// Container mounts (Review #2918 I3 + Review #2922 `created` parity):
    /// - Active (`running`, `paused`, `restarting`, `created`) containers mounting any broad or
    ///   ancestor root (`repo_root`, `peerswarm.state`, `caches`, `caches/builds`, `work`, or
    ///   anything above them) fail closed and blanket-protect candidates underneath them unless
    ///   positively verified as a placement export container.
    /// - Stopped (`exited`) containers relax broad mounts so they do not blanket-protect siblings.
    /// - Narrow mounts keep their source and what is under it (plus folders above for active
    ///   containers; never above for stopped containers). Each reason names the container.
    #[test]
    fn test_item265_container_mounts_broad_running_and_stopped() {
        let _serial = one_at_a_time();
        let (t, ws, conn) = scratch_ws(false);
        let x = ws.caches_dir.join("builds/x");
        let task_cache = ws.caches_dir.join("my-task-cache");
        let wip_run = ws.caches_dir.join("wip-run/r1");
        let wt = ws.peers_dir.join("agy/tasks/wt-i3");
        let scratch = ws.work_dir.join("scratch/s1");
        std::fs::create_dir_all(x.join("sub")).unwrap();
        for d in [&task_cache, &wip_run, &wt, &scratch] {
            std::fs::create_dir_all(d).unwrap();
        }
        let (x, sub) = (x.canonicalize().unwrap(), x.join("sub").canonicalize().unwrap());
        let (task_cache, wip_run, wt, scratch) = (
            task_cache.canonicalize().unwrap(),
            wip_run.canonicalize().unwrap(),
            wt.canonicalize().unwrap(),
            scratch.canonicalize().unwrap(),
        );
        let bin = t.path().join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        let container_for = |name: &str, running: bool, mounts: Vec<PathBuf>, kind: &str, target: &Path| -> Vec<String> {
            let docker = fake_docker(&bin, name, &[("0123456789abcdef0123", name, running, mounts)]);
            let ctx = LiveContext::load(&ws, &conn, &Probes { docker, ..quiet() }, false).unwrap();
            reasons(&ctx, &ws, &conn, kind, target).into_iter().filter(|r| r.contains("container")).collect()
        };
        let container = |name: &str, running: bool, mounts: Vec<PathBuf>| -> Vec<String> {
            container_for(name, running, mounts, "builds", &x)
        };
        let root = ws.repo_root.canonicalize().unwrap();
        let state = ws.state_dir.canonicalize().unwrap();
        let caches = ws.caches_dir.canonicalize().unwrap();
        let builds = ws.caches_dir.join("builds").canonicalize().unwrap();
        let work = ws.work_dir.canonicalize().unwrap();

        // Stopped containers relax ALL broad/ancestor roots and never blanket-protect siblings.
        for (i, broad) in [
            root.clone(),
            state.clone(),
            caches.clone(),
            builds.clone(),
            work.clone(),
            root.parent().unwrap().to_path_buf(),
            PathBuf::from("/"),
        ]
        .into_iter()
        .enumerate()
        {
            assert_eq!(container(&format!("stopped-broad-{i}"), false, vec![broad.clone()]), Vec::<String>::new(), "{}", broad.display());
        }
        for (kind, target) in [
            ("task-caches", &task_cache),
            ("worktrees", &wt),
            ("builds", &wip_run),
            ("builds", &x),
            ("tmp", &scratch),
        ] {
            assert_eq!(
                container_for("stopped-repo-all", false, vec![root.clone()], kind, target),
                Vec::<String>::new(),
                "stopped repo mount must not blanket-protect {kind}"
            );
        }

        // Running containers mounting ANY broad/ancestor root FAIL CLOSED across all kinds under it!
        for (i, broad) in [
            root.clone(),
            state.clone(),
            caches.clone(),
            builds.clone(),
            root.parent().unwrap().to_path_buf(),
            PathBuf::from("/"),
        ]
        .into_iter()
        .enumerate()
        {
            let name = format!("running-broad-{i}");
            let r = container(&name, true, vec![broad.clone()]);
            assert_eq!(
                r,
                vec![format!("container mount {} ({name} 0123456789ab, running)", broad.display())],
                "running broad mount {} must fail closed",
                broad.display()
            );
        }
        // Explicitly verify `task-caches`, `worktrees`, `wip-run`, `builds/*`, and `tmp` under
        // running `repo_root`, `peerswarm.state`, and `caches` mounts.
        for (label, mount_src) in [("repo", &root), ("state", &state)] {
            for (kind, target) in [
                ("task-caches", &task_cache),
                ("worktrees", &wt),
                ("builds", &wip_run),
                ("builds", &x),
                ("tmp", &scratch),
            ] {
                let r = container_for(&format!("run-{label}-{kind}"), true, vec![mount_src.clone()], kind, target);
                assert!(
                    r.iter().any(|s| s.starts_with(&format!("container mount {}", mount_src.display()))),
                    "running {label} mount must blanket-protect {kind}: {r:?}"
                );
            }
        }
        for (kind, target) in [("task-caches", &task_cache), ("builds", &wip_run), ("builds", &x)] {
            let r = container_for(&format!("run-caches-{kind}"), true, vec![caches.clone()], kind, target);
            assert!(
                r.iter().any(|s| s.starts_with(&format!("container mount {}", caches.display()))),
                "running caches mount must blanket-protect {kind}: {r:?}"
            );
        }
        assert!(container_for("run-caches-wt", true, vec![caches.clone()], "worktrees", &wt).is_empty());
        assert!(container_for("run-caches-tmp", true, vec![caches.clone()], "tmp", &scratch).is_empty());

        // `created` container (between `docker create` and `docker start`, Running=false) MUST
        // ALSO fail closed on broad mounts (Review #2922 cross-engine parity).
        let created_json = bin.join("created-broad.json");
        let created_ps = bin.join("created-broad.ps");
        std::fs::write(
            &created_json,
            serde_json::to_vec(&serde_json::json!([{
                "Id": "0123456789abcdef0123",
                "Name": "/created-broad",
                "State": {"Status": "created", "Running": false},
                "Mounts": [{"Type": "bind", "Source": caches.display().to_string(), "Destination": "/caches"}],
            }]))
            .unwrap(),
        )
        .unwrap();
        std::fs::write(&created_ps, "0123456789abcdef0123 created\n").unwrap();
        let created_docker = fake(
            &bin,
            "docker-created-broad",
            &format!("case \"$1\" in ps) cat '{}';; inspect) cat '{}';; esac", created_ps.display(), created_json.display()),
        );
        let ctx_created = LiveContext::load(&ws, &conn, &Probes { docker: created_docker, ..quiet() }, false).unwrap();
        let r_created: Vec<String> = reasons(&ctx_created, &ws, &conn, "builds", &x)
            .into_iter()
            .filter(|r| r.contains("container"))
            .collect();
        assert_eq!(
            r_created,
            vec![format!("container mount {} (created-broad 0123456789ab, created)", caches.display())]
        );

        // A running container mounting builds/x keeps it, and names itself.
        let r = container("running-x", true, vec![x.clone()]);
        assert_eq!(r, vec![format!("container mount {} (running-x 0123456789ab, running)", x.display())]);
        // A running container mounting builds/x/sub keeps builds/x (removing it would remove the mount).
        let r = container("running-sub", true, vec![sub.clone()]);
        assert_eq!(r, vec![format!("container mount {} (running-sub 0123456789ab, running)", sub.display())]);
        // A stopped container mounting builds/x/sub ALSO keeps builds/x (#1355: removing builds/x
        // would destroy the stopped container's narrow mount), while broad stopped mounts stay relaxed.
        let r = container("stopped-sub", false, vec![sub.clone()]);
        assert_eq!(r, vec![format!("container mount {} (stopped-sub 0123456789ab, stopped)", sub.display())]);
        let r = container("stopped-x", false, vec![x.clone()]);
        assert_eq!(r, vec![format!("container mount {} (stopped-x 0123456789ab, stopped)", x.display())]);
        let docker_stopped_x = fake_docker(&bin, "stopped-parent-x", &[("0123456789abcdef0123", "stopped-parent-x", false, vec![x.clone()])]);
        let ctx_stopped_x = LiveContext::load(&ws, &conn, &Probes { docker: docker_stopped_x, ..quiet() }, false).unwrap();
        let r_sub: Vec<String> = reasons(&ctx_stopped_x, &ws, &conn, "builds", &sub).into_iter().filter(|r| r.contains("container")).collect();
        assert_eq!(r_sub, vec![format!("container mount {} (stopped-parent-x 0123456789ab, stopped)", x.display())]);
        // Unrelated mounts keep nothing.
        assert!(container("running-other", true, vec![t.path().join("elsewhere"), ws.caches_dir.join("builds/x-2")]).is_empty());
        // Plan: stopped broad-only container leaves builds/x removable; stopped container with a
        // narrow descendant mount builds/x/sub protects builds/x (#1355); running repo mount protects it.
        age(&sub, 10);
        age(&x, 10);
        let docker_stopped_broad_only = fake_docker(&bin, "docker-plan-stopped-broad", &[
            ("aaaaaaaaaaaaaaaa", "old-duel", false, vec![root.clone()]),
        ]);
        let preview_broad = plan(&ws, &conn, "h", &["builds"], 72, &Probes { docker: docker_stopped_broad_only, ..quiet() }).unwrap();
        let c_broad = preview_broad.categories["builds"].iter().find(|c| c.path == x.display().to_string()).expect("builds/x listed");
        assert!(!c_broad.live, "{:?}", c_broad.live_reasons);

        let docker_stopped_narrow_sub = fake_docker(&bin, "docker-plan-stopped-sub", &[
            ("aaaaaaaaaaaaaaaa", "old-duel", false, vec![root.clone()]),
            ("bbbbbbbbbbbbbbbb", "old-wip", false, vec![root.clone(), sub.clone()]),
        ]);
        let preview = plan(&ws, &conn, "h", &["builds"], 72, &Probes { docker: docker_stopped_narrow_sub, ..quiet() }).unwrap();
        let c = preview.categories["builds"].iter().find(|c| c.path == x.display().to_string()).expect("builds/x listed");
        assert!(
            c.live && c.live_reasons.iter().any(|r| r.contains(&sub.display().to_string()) && r.contains("old-wip") && r.contains("stopped")),
            "stopped container mounting builds/x/sub must keep builds/x live: {:?}",
            c.live_reasons
        );

        let docker_running_plan = fake_docker(&bin, "docker-plan-running", &[
            ("aaaaaaaaaaaaaaaa", "live-duel", true, vec![root.clone()]),
        ]);
        let preview_live = plan(&ws, &conn, "h", &["builds"], 72, &Probes { docker: docker_running_plan, ..quiet() }).unwrap();
        let c_live = preview_live.categories["builds"].iter().find(|c| c.path == x.display().to_string()).expect("builds/x listed");
        assert!(c_live.live && c_live.live_reasons.iter().any(|r| r.contains("container mount")), "{:?}", c_live.live_reasons);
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

    #[test]
    fn test_item805_broad_builds_and_work_mounts_protect_active_targets_only() {
        let _serial = one_at_a_time();
        let (t, ws, conn) = scratch_ws(false);
        let builds = ws.caches_dir.join("builds");
        let scratch = ws.work_dir.join("scratch");
        let make_old = |base: &Path, name: &str| {
            let d = base.join(name);
            std::fs::create_dir_all(d.join("sub")).unwrap();
            std::fs::write(d.join("sub/a.bin"), "old").unwrap();
            age(&d.join("sub/a.bin"), 10);
            age(&d.join("sub"), 10);
            age(&d, 10);
            d.canonicalize().unwrap()
        };
        let unrelated = make_old(&builds, "unrelated-stale");
        let sibling = make_old(&builds, "custom-staging-2");
        let narrow_home = make_old(&builds, "container-home");
        let arg_staging = make_old(&builds, "custom-staging");
        let env_target = make_old(&builds, "env-target");
        let host_ref = make_old(&builds, "host-ref-target");
        let job_target = make_old(&builds, "job-target");
        let job_log_target = make_old(&builds, "job-log-target");
        let placement_inputs = make_old(&builds, "placement-inputs");
        let v4_placement_inputs = make_old(&builds, "v4-placement-inputs");
        let dev_targets = make_old(&builds, "dev-targets");
        let wip_inst = make_old(&builds, "wip-abc");
        let old_scratch = make_old(&scratch, "old-scratch");
        let ref_scratch = make_old(&scratch, "ref-scratch");

        let builds_canon = builds.canonicalize().unwrap();
        let work_canon = ws.work_dir.canonicalize().unwrap();

        // Active job referencing `job-target` by command and `job-log-target` by log_path.
        conn.execute(
            "INSERT INTO jobs (name, unit_name, host, peer_id, workdir, locks_json, command, log_path, exit_file, status, started_at, last_checked_at)
             VALUES ('j', 'u-805', 'local', 'agy', '/', '[]', ?1, ?2, '/tmp/e', 'running', 't', 't')",
            params![
                format!("export CARGO_TARGET_DIR={}", job_target.display()),
                job_log_target.join("run.log").display().to_string()
            ],
        )
        .unwrap();

        // Active placement export job matching `cuteafd-dev.sh` + `peerswarm-ephemeral.sh` contract.
        let placement_gen = "abcdef0123456789abcdef0123456789";
        let placement_unit = format!("peerswarm-placement-r1-{placement_gen}.service");
        conn.execute(
            "INSERT INTO jobs (name, unit_name, host, peer_id, workdir, locks_json, command, log_path, exit_file, status, started_at, last_checked_at)
             VALUES ('placement', ?1, 'local', 'agy', '/', '[]', 'export-placement-inputs', '/tmp/pl.log', '/tmp/pl.exit', 'running', 't', 't')",
            params![placement_unit],
        )
        .unwrap();
        let placement_job_id = conn.last_insert_rowid();
        let placement_name = format!("/cuteafd-placement-{placement_job_id}-{placement_gen}");
        let ws_id = crate::ephemeral::workspace_id(&ws);
        let valid_labels = serde_json::json!({
            "io.peerswarm.managed": "ephemeral-job",
            "io.peerswarm.workspace": ws_id,
            "io.peerswarm.job_id": placement_job_id.to_string(),
            "io.peerswarm.generation": placement_gen,
            "io.peerswarm.unit": placement_unit,
        });

        let finished_gen = "fedcba9876543210fedcba9876543210";
        let finished_unit = format!("peerswarm-placement-r1-{finished_gen}.service");
        conn.execute(
            "INSERT INTO jobs (name, unit_name, host, peer_id, workdir, locks_json, command, log_path, exit_file, status, started_at, last_checked_at)
             VALUES ('placement-done', ?1, 'local', 'agy', '/', '[]', 'export-placement-inputs', '/tmp/pl2.log', '/tmp/pl2.exit', 'succeeded', 't', 't')",
            params![finished_unit],
        )
        .unwrap();
        let finished_job_id = conn.last_insert_rowid();

        let bin = t.path().join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        // Use a test-private container destination so live `cuteafd-dev.sh` containers running on
        // the host (which are absent from this fake Docker snapshot and open `/opt/cuteafd-target`)
        // cannot collide with the fail-closed `/proc` unmapped-container guard during this unit test.
        let ctr_target = format!("/test-gc805-target-{}", std::process::id());
        let make_docker_probe = |label: &str, containers: serde_json::Value| -> Probes {
            let json_path = bin.join(format!("{label}.json"));
            let ps_path = bin.join(format!("{label}.ps"));
            std::fs::write(&json_path, serde_json::to_vec(&containers).unwrap()).unwrap();
            let ps_lines: String = containers
                .as_array()
                .unwrap()
                .iter()
                .map(|c| {
                    let id = c["Id"].as_str().unwrap_or("602f8bf3620f");
                    let st = c["State"]["Status"].as_str().unwrap_or("running");
                    format!("{id} {st}\n")
                })
                .collect();
            std::fs::write(&ps_path, ps_lines).unwrap();
            let docker = fake(
                &bin,
                &format!("docker-{label}"),
                &format!("case \"$1\" in ps) cat '{}';; inspect) cat '{}';; esac", ps_path.display(), json_path.display()),
            );
            Probes { docker, ..quiet() }
        };

        // Safety checks BEFORE applying:
        // 1. Arbitrary/unknown RUNNING container mounting `caches/builds` or `work` MUST fail closed.
        let unknown_running = make_docker_probe("unknown-running", serde_json::json!([{
            "Id": "1111111111110000000000000000000000000000000000000000000000000000",
            "Name": "/interactive-dev-shell",
            "State": {"Status": "running", "Running": true},
            "Config": {"Env": ["HOME=/tmp"], "WorkingDir": "/workspace/cuteafd"},
            "Mounts": [
                {"Type": "bind", "Source": builds_canon.display().to_string(), "Destination": ctr_target},
                {"Type": "bind", "Source": work_canon.display().to_string(), "Destination": work_canon.display().to_string()},
            ],
        }]));
        let p_unknown = plan(&ws, &conn, "h", &["builds", "tmp"], 3, &unknown_running).unwrap();
        let u_build = p_unknown.categories["builds"].iter().find(|c| Path::new(&c.path) == unrelated).unwrap();
        let u_tmp = p_unknown.categories["tmp"].iter().find(|c| Path::new(&c.path) == old_scratch).unwrap();
        assert!(u_build.live && u_build.live_reasons.iter().any(|r| r.contains("container mount")), "{u_build:?}");
        assert!(u_tmp.live && u_tmp.live_reasons.iter().any(|r| r.contains("container mount")), "{u_tmp:?}");

        // 2. Placement exception N1 tightening: every incomplete/unverified variant MUST fail closed!
        let fail_closed_variants = vec![
            (
                "placement-wd-inside",
                serde_json::json!([{
                    "Id": "2222222222220000000000000000000000000000000000000000000000000000",
                    "Name": placement_name,
                    "State": {"Status": "running", "Running": true},
                    "Config": {
                        "Env": ["PEERSWARM_PLACEMENT_ADMISSION={\"workers\":1}"],
                        "Labels": valid_labels,
                        "WorkingDir": ctr_target,
                    },
                    "Mounts": [{"Type": "bind", "Source": builds_canon.display().to_string(), "Destination": ctr_target}],
                }]),
            ),
            (
                "placement-empty-admission",
                serde_json::json!([{
                    "Id": "2222222222220000000000000000000000000000000000000000000000000001",
                    "Name": placement_name,
                    "State": {"Status": "running", "Running": true},
                    "Config": {
                        "Env": ["PEERSWARM_PLACEMENT_ADMISSION=   "],
                        "Labels": valid_labels,
                        "WorkingDir": "/workspace/cuteafd",
                    },
                    "Mounts": [{"Type": "bind", "Source": builds_canon.display().to_string(), "Destination": ctr_target}],
                }]),
            ),
            (
                "placement-missing-labels",
                serde_json::json!([{
                    "Id": "2222222222220000000000000000000000000000000000000000000000000002",
                    "Name": placement_name,
                    "State": {"Status": "running", "Running": true},
                    "Config": {
                        "Env": ["PEERSWARM_PLACEMENT_ADMISSION={\"workers\":1}"],
                        "WorkingDir": "/workspace/cuteafd",
                    },
                    "Mounts": [{"Type": "bind", "Source": builds_canon.display().to_string(), "Destination": ctr_target}],
                }]),
            ),
            (
                "placement-terminal-job",
                serde_json::json!([{
                    "Id": "2222222222220000000000000000000000000000000000000000000000000003",
                    "Name": format!("/cuteafd-placement-{finished_job_id}-{finished_gen}"),
                    "State": {"Status": "running", "Running": true},
                    "Config": {
                        "Env": ["PEERSWARM_PLACEMENT_ADMISSION={\"workers\":1}"],
                        "Labels": {
                            "io.peerswarm.managed": "ephemeral-job",
                            "io.peerswarm.workspace": ws_id,
                            "io.peerswarm.job_id": finished_job_id.to_string(),
                            "io.peerswarm.generation": finished_gen,
                            "io.peerswarm.unit": finished_unit,
                        },
                        "WorkingDir": "/workspace/cuteafd",
                    },
                    "Mounts": [{"Type": "bind", "Source": builds_canon.display().to_string(), "Destination": ctr_target}],
                }]),
            ),
            (
                "placement-created-state",
                serde_json::json!([{
                    "Id": "2222222222220000000000000000000000000000000000000000000000000004",
                    "Name": placement_name,
                    "State": {"Status": "created", "Running": false},
                    "Config": {
                        "Env": ["PEERSWARM_PLACEMENT_ADMISSION={\"workers\":1}"],
                        "Labels": valid_labels,
                        "WorkingDir": "/workspace/cuteafd",
                    },
                    "Mounts": [{"Type": "bind", "Source": builds_canon.display().to_string(), "Destination": ctr_target}],
                }]),
            ),
            (
                "placement-wrong-workspace",
                serde_json::json!([{
                    "Id": "2222222222220000000000000000000000000000000000000000000000000005",
                    "Name": placement_name,
                    "State": {"Status": "running", "Running": true},
                    "Config": {
                        "Env": ["PEERSWARM_PLACEMENT_ADMISSION={\"workers\":1}"],
                        "Labels": {
                            "io.peerswarm.managed": "ephemeral-job",
                            "io.peerswarm.workspace": "0".repeat(64),
                            "io.peerswarm.job_id": placement_job_id.to_string(),
                            "io.peerswarm.generation": placement_gen,
                            "io.peerswarm.unit": placement_unit,
                        },
                        "WorkingDir": "/workspace/cuteafd",
                    },
                    "Mounts": [{"Type": "bind", "Source": builds_canon.display().to_string(), "Destination": ctr_target}],
                }]),
            ),
        ];
        for (label, payload) in fail_closed_variants {
            let probe = make_docker_probe(label, payload);
            let p = plan(&ws, &conn, "h", &["builds"], 3, &probe).unwrap();
            let b = p.categories["builds"].iter().find(|c| Path::new(&c.path) == unrelated).unwrap();
            assert!(
                b.live && b.live_reasons.iter().any(|r| r.contains("container mount")),
                "{label} must fail closed: {b:?}"
            );
        }

        // 3. STOPPED container mounting `caches/builds` and `work` does NOT blanket-protect siblings,
        // while still protecting its narrow mount AND specific translated / WorkingDir-relative refs!
        let stopped_broad = make_docker_probe("stopped-broad", serde_json::json!([{
            "Id": "3333333333330000000000000000000000000000000000000000000000000000",
            "Name": "/old-exited-dev",
            "State": {"Status": "exited", "Running": false},
            "Config": {
                "WorkingDir": ctr_target,
                "Cmd": ["bash", "./custom-staging/run.sh"],
                "Env": ["HOME=/tmp/home", format!("CARGO_TARGET_DIR={ctr_target}/env-target/sub")],
            },
            "Mounts": [
                {"Type": "bind", "Source": builds_canon.display().to_string(), "Destination": ctr_target},
                {"Type": "bind", "Source": work_canon.display().to_string(), "Destination": work_canon.display().to_string()},
                {"Type": "bind", "Source": narrow_home.display().to_string(), "Destination": "/tmp/dev-home"},
            ],
        }]));
        let p_stopped = plan(&ws, &conn, "h", &["builds", "tmp"], 3, &stopped_broad).unwrap();
        assert!(!p_stopped.categories["builds"].iter().find(|c| Path::new(&c.path) == unrelated).unwrap().live);
        assert!(!p_stopped.categories["builds"].iter().find(|c| Path::new(&c.path) == sibling).unwrap().live);
        assert!(!p_stopped.categories["tmp"].iter().find(|c| Path::new(&c.path) == old_scratch).unwrap().live);
        assert!(p_stopped.categories["builds"].iter().find(|c| Path::new(&c.path) == narrow_home).unwrap().live);
        assert!(
            p_stopped.categories["builds"]
                .iter()
                .find(|c| Path::new(&c.path) == arg_staging)
                .unwrap()
                .live_reasons
                .iter()
                .any(|r| r.contains(&format!("via WorkingDir {ctr_target}"))),
            "stopped container relative WorkingDir ref must protect custom-staging"
        );
        assert!(
            p_stopped.categories["builds"]
                .iter()
                .find(|c| Path::new(&c.path) == env_target)
                .unwrap()
                .live_reasons
                .iter()
                .any(|r| r.contains(&format!("container ref {ctr_target}/env-target"))),
            "stopped container translated Env ref must protect env-target"
        );
        // Verify `mentions_relative` does not falsely match `/tmp/home` against `tmp`.
        assert!(!mentions_relative("HOME=/tmp/home\nPATH=/usr/bin", "tmp"));
        assert!(mentions_relative("bash ./custom-staging/run.sh", "custom-staging"));
        assert!(mentions_relative("TARGET=custom-staging/out", "custom-staging"));
        assert!(!mentions_relative("bash custom-staging-2/run.sh", "custom-staging"));

        // 4. Verified running `cuteafd-placement-<job_id>-<gen>` with active job, valid labels,
        // non-empty admission receipt, and WorkingDir outside mount unlocks unrelated siblings
        // while protecting every active/hard-protected target.
        let probes = make_docker_probe("placement", serde_json::json!([{
            "Id": "602f8bf3620f0000000000000000000000000000000000000000000000000000",
            "Name": placement_name,
            "Path": "python3",
            "Args": [
                "scripts/build/export-placement-inputs.py",
                "--output", format!("{ctr_target}/placement-inputs/cand-1"),
                "--staging", format!("{ctr_target}/custom-staging/out"),
                "--scratch", format!("{}/scratch/ref-scratch/work", work_canon.display()),
            ],
            "State": {"Status": "running", "Running": true},
            "Config": {
                "Env": [
                    "PEERSWARM_PLACEMENT_ADMISSION={\"workers\":2}",
                    format!("CUTEAFD_BUILD_ROOT={ctr_target}"),
                    format!("CARGO_TARGET_DIR={ctr_target}/env-target/sub"),
                    format!("HOST_INPUT={}", host_ref.display()),
                ],
                "Labels": valid_labels,
                "WorkingDir": "/workspace/cuteafd",
            },
            "Mounts": [
                {"Type": "bind", "Source": builds_canon.display().to_string(), "Destination": ctr_target},
                {"Type": "bind", "Source": work_canon.display().to_string(), "Destination": work_canon.display().to_string()},
                {"Type": "bind", "Source": narrow_home.display().to_string(), "Destination": "/tmp/dev-home"},
            ],
        }]));

        let preview = plan(&ws, &conn, "h", &["builds", "tmp"], 3, &probes).unwrap();
        let find = |kind: &str, p: &Path| {
            preview.categories[kind]
                .iter()
                .find(|c| Path::new(&c.path) == p)
                .unwrap_or_else(|| panic!("missing {kind} candidate {}", p.display()))
        };

        // Unrelated builds, prefix siblings, and unreferenced work/scratch MUST be removable!
        assert!(!find("builds", &unrelated).live, "{:?}", find("builds", &unrelated).live_reasons);
        assert!(!find("builds", &sibling).live, "{:?}", find("builds", &sibling).live_reasons);
        assert!(!find("tmp", &old_scratch).live, "{:?}", find("tmp", &old_scratch).live_reasons);

        // Active/protected targets MUST all stay live!
        assert!(find("builds", &narrow_home).live_reasons.iter().any(|r| r.contains("container mount")));
        assert!(find("builds", &arg_staging).live_reasons.iter().any(|r| r.contains(&format!("container ref {ctr_target}/custom-staging"))));
        assert!(find("builds", &env_target).live_reasons.iter().any(|r| r.contains(&format!("container ref {ctr_target}/env-target"))));
        assert!(find("builds", &host_ref).live_reasons.iter().any(|r| r.contains("container ref")));
        assert!(find("builds", &job_target).live_reasons.iter().any(|r| r.contains("active job")));
        assert!(find("builds", &job_log_target).live_reasons.iter().any(|r| r.contains("active job")));
        assert!(find("builds", &placement_inputs).live_reasons.iter().any(|r| r.starts_with("hard-protected")));
        assert!(find("builds", &v4_placement_inputs).live_reasons.iter().any(|r| r.starts_with("hard-protected")));
        assert!(find("builds", &dev_targets).live_reasons.iter().any(|r| r.starts_with("hard-protected")));
        assert!(find("builds", &wip_inst).live_reasons.iter().any(|r| r.starts_with("hard-protected")));
        assert!(find("tmp", &ref_scratch).live_reasons.iter().any(|r| r.contains("container ref")));

        let actor = Actor::new(&ws, "agy", None).unwrap();
        let rep = apply(&ws, &conn, "h", &["builds", "tmp"], 3, &actor, &probes).unwrap();
        assert!(rep.failed.is_empty(), "{:?}", rep.failed);
        let mut removed: Vec<PathBuf> = rep.removed.iter().map(|r| PathBuf::from(&r.path)).collect();
        removed.sort();
        let mut expected = vec![unrelated.clone(), sibling.clone(), old_scratch.clone()];
        expected.sort();
        assert_eq!(removed, expected, "removed mismatch; skipped={:?}", rep.skipped);
        for keep in [
            &narrow_home, &arg_staging, &env_target, &host_ref, &job_target, &job_log_target,
            &placement_inputs, &v4_placement_inputs, &dev_targets, &wip_inst, &ref_scratch,
        ] {
            assert!(keep.is_dir(), "protected path was deleted: {}", keep.display());
        }
    }

    #[test]
    fn test_item805_scan_tree_ignores_dir_mtime_bump_and_protects_empty_new_dirs() {
        let _serial = one_at_a_time();
        let (t, ws, conn) = scratch_ws(false);
        let builds = ws.caches_dir.join("builds");

        // 1a. Multi-day-old build whose anchored `target/` (with `CACHEDIR.TAG`) has its
        // `debug/deps/` dir mtime bumped to NOW when `kache target-cleanup` unlinks a stale artifact.
        let kache_cleaned = builds.join("old-kache-cleaned");
        let deps = kache_cleaned.join("target/debug/deps");
        std::fs::create_dir_all(&deps).unwrap();
        let tag_a = kache_cleaned.join("target/CACHEDIR.TAG");
        std::fs::write(&tag_a, "Signature: 8a477f597d28d172789f06886806bc55\n").unwrap();
        let keep_file = deps.join("keep.rlib");
        let stale_file = deps.join("stale.rlib");
        std::fs::write(&keep_file, "keep").unwrap();
        std::fs::write(&stale_file, "stale").unwrap();
        for p in [&tag_a, &keep_file, &stale_file, &deps, &kache_cleaned.join("target/debug"), &kache_cleaned.join("target"), &kache_cleaned] {
            age(p, 10);
        }
        // Unlinking `stale.rlib` bumps `deps/` st_mtime to NOW, just like `kache target-cleanup`.
        std::fs::remove_file(&stale_file).unwrap();
        assert!(
            SystemTime::now().duration_since(std::fs::metadata(&deps).unwrap().modified().unwrap()).unwrap_or_default() < Duration::from_secs(60),
            "fixture must bump parent dir mtime to now"
        );
        let (_, newest) = scan_tree(&kache_cleaned).unwrap();
        let kache_age = SystemTime::now().duration_since(newest).unwrap_or_default();
        assert!(kache_age >= Duration::from_secs(9 * 86400), "anchored target/ dir mtime bump must not reset age: {kache_age:?}");

        // 1b. Anchored `target-kache/` with `CACHEDIR.TAG`.
        let kache_prefixed_tag = builds.join("old-target-kache-tag");
        let pdeps_tag = kache_prefixed_tag.join("target-kache/release/deps");
        std::fs::create_dir_all(&pdeps_tag).unwrap();
        let tag_b = kache_prefixed_tag.join("target-kache/CACHEDIR.TAG");
        std::fs::write(&tag_b, "Signature: 8a477f597d28d172789f06886806bc55\n").unwrap();
        let pkeep_t = pdeps_tag.join("keep.rlib");
        let pstale_t = pdeps_tag.join("stale.rlib");
        std::fs::write(&pkeep_t, "keep").unwrap();
        std::fs::write(&pstale_t, "stale").unwrap();
        for p in [&tag_b, &pkeep_t, &pstale_t, &pdeps_tag, &kache_prefixed_tag.join("target-kache/release"), &kache_prefixed_tag.join("target-kache"), &kache_prefixed_tag] {
            age(p, 10);
        }
        std::fs::remove_file(&pstale_t).unwrap();
        let (_, pnewest_t) = scan_tree(&kache_prefixed_tag).unwrap();
        assert!(SystemTime::now().duration_since(pnewest_t).unwrap_or_default() >= Duration::from_secs(9 * 86400));

        // 1c. Anchored `target-kache/` with `.rustc_info.json` (without `CACHEDIR.TAG`).
        let kache_prefixed_rustc = builds.join("old-target-kache-rustc");
        let pdeps_r = kache_prefixed_rustc.join("target-kache/release/deps");
        std::fs::create_dir_all(&pdeps_r).unwrap();
        let rustc_info = kache_prefixed_rustc.join("target-kache/.rustc_info.json");
        std::fs::write(&rustc_info, "{}").unwrap();
        let pkeep_r = pdeps_r.join("keep.rlib");
        let pstale_r = pdeps_r.join("stale.rlib");
        std::fs::write(&pkeep_r, "keep").unwrap();
        std::fs::write(&pstale_r, "stale").unwrap();
        for p in [&rustc_info, &pkeep_r, &pstale_r, &pdeps_r, &kache_prefixed_rustc.join("target-kache/release"), &kache_prefixed_rustc.join("target-kache"), &kache_prefixed_rustc] {
            age(p, 10);
        }
        std::fs::remove_file(&pstale_r).unwrap();
        let (_, pnewest_r) = scan_tree(&kache_prefixed_rustc).unwrap();
        assert!(SystemTime::now().duration_since(pnewest_r).unwrap_or_default() >= Duration::from_secs(9 * 86400));

        // 1d. Top-level Cargo target dir directly under `builds/<name>` holding `.rustc_info.json`.
        let direct_cargo = builds.join("old-direct-cargo");
        let ddeps = direct_cargo.join("release/deps");
        std::fs::create_dir_all(&ddeps).unwrap();
        let direct_rustc = direct_cargo.join(".rustc_info.json");
        std::fs::write(&direct_rustc, "{}").unwrap();
        let dkeep = ddeps.join("keep.rlib");
        let dstale = ddeps.join("stale.rlib");
        std::fs::write(&dkeep, "keep").unwrap();
        std::fs::write(&dstale, "stale").unwrap();
        for p in [&direct_rustc, &dkeep, &dstale, &ddeps, &direct_cargo.join("release"), &direct_cargo] {
            age(p, 10);
        }
        std::fs::remove_file(&dstale).unwrap();
        let (_, dnewest) = scan_tree(&direct_cargo).unwrap();
        assert!(SystemTime::now().duration_since(dnewest).unwrap_or_default() >= Duration::from_secs(9 * 86400));

        // 2. Review #2918 I2 negative tests: non-Cargo `target-*` trees (e.g. speculator/draft
        // `builds/spec-draft/target-model/layers` with fresh dirs and 10-day-old files, or an
        // empty brand-new `target-kache/` without marker files) MUST count directory mtime normally!
        let spec_draft = builds.join("spec-draft");
        let spec_layers = spec_draft.join("target-model/layers");
        std::fs::create_dir_all(&spec_layers).unwrap();
        let spec_weights = spec_layers.join("layer0.safetensors");
        std::fs::write(&spec_weights, "weights").unwrap();
        age(&spec_weights, 10);
        // Backdate candidate root to isolate the child `target-model/` dir mtime check.
        age(&spec_draft, 10);
        let (_, spec_newest) = scan_tree(&spec_draft).unwrap();
        assert!(
            SystemTime::now().duration_since(spec_newest).unwrap_or_default() < Duration::from_secs(60),
            "unanchored target-model/layers with fresh dirs + old files must stay fresh/protected"
        );

        let unanchored_empty_tk = builds.join("old-with-empty-target-kache");
        std::fs::create_dir_all(unanchored_empty_tk.join("target-kache")).unwrap();
        age(&unanchored_empty_tk, 10);
        let (_, utk_newest) = scan_tree(&unanchored_empty_tk).unwrap();
        assert!(
            SystemTime::now().duration_since(utk_newest).unwrap_or_default() < Duration::from_secs(60),
            "brand-new empty target-kache/ without Cargo markers must stay fresh/protected"
        );

        // 2b. Review #2908 I1 negative tests: brand-new directory populated with preserved-mtime
        // files (`cp -p` / `shutil.copy2` / hardlink clone) OUTSIDE Cargo target roots MUST stay protected!
        let cp_p_new = builds.join("new-cp-p-restore");
        std::fs::create_dir_all(&cp_p_new).unwrap();
        let old_copied = cp_p_new.join("restored.bin");
        std::fs::write(&old_copied, "copied").unwrap();
        age(&old_copied, 10); // file has old mtime, but directory `cp_p_new` has fresh mtime NOW!
        let (_, cp_newest) = scan_tree(&cp_p_new).unwrap();
        assert!(
            SystemTime::now().duration_since(cp_newest).unwrap_or_default() < Duration::from_secs(60),
            "fresh dir populated with old-mtime cp -p files must stay protected"
        );

        let old_with_fresh_nontarget_dir = builds.join("old-with-fresh-nontarget-dir");
        std::fs::create_dir_all(&old_with_fresh_nontarget_dir).unwrap();
        std::fs::write(old_with_fresh_nontarget_dir.join("old.o"), "old").unwrap();
        age(&old_with_fresh_nontarget_dir.join("old.o"), 10);
        age(&old_with_fresh_nontarget_dir, 10);
        let restored_sub = old_with_fresh_nontarget_dir.join("restored-cache");
        std::fs::create_dir_all(&restored_sub).unwrap();
        std::fs::write(restored_sub.join("cached.o"), "old").unwrap();
        age(&restored_sub.join("cached.o"), 10);
        // Backdate root to isolate the non-target child dir mtime check.
        age(&old_with_fresh_nontarget_dir, 10);
        let (_, sub_newest) = scan_tree(&old_with_fresh_nontarget_dir).unwrap();
        assert!(
            SystemTime::now().duration_since(sub_newest).unwrap_or_default() < Duration::from_secs(60),
            "fresh non-target subdir with old-mtime files must stay protected"
        );

        // 3. Truly empty newly-created directory MUST remain protected during the grace window.
        let fresh_empty = builds.join("fresh-empty");
        std::fs::create_dir_all(fresh_empty.join("sub")).unwrap();
        let (_, fresh_newest) = scan_tree(&fresh_empty).unwrap();
        assert!(SystemTime::now().duration_since(fresh_newest).unwrap_or_default() < Duration::from_secs(60));

        // 4. Truly empty directory aged 10 days IS removable.
        let old_empty = builds.join("old-empty");
        std::fs::create_dir_all(old_empty.join("sub")).unwrap();
        age(&old_empty.join("sub"), 10);
        age(&old_empty, 10);

        // 5. Old build with a genuinely new file written inside anchored `target/` IS still protected.
        let old_with_fresh = builds.join("old-with-fresh-file");
        std::fs::create_dir_all(old_with_fresh.join("target/debug")).unwrap();
        let fresh_tag = old_with_fresh.join("target/CACHEDIR.TAG");
        std::fs::write(&fresh_tag, "Signature: 8a477f597d28d172789f06886806bc55\n").unwrap();
        std::fs::write(old_with_fresh.join("target/debug/old.o"), "old").unwrap();
        for p in [fresh_tag, old_with_fresh.join("target/debug/old.o"), old_with_fresh.join("target/debug"), old_with_fresh.join("target"), old_with_fresh.clone()] {
            age(&p, 10);
        }
        std::fs::write(old_with_fresh.join("target/debug/new.o"), "fresh").unwrap();

        // 6. Symlink inside old build pointing to a brand-new external file MUST NOT follow target mtime.
        let outside_fresh = t.path().join("outside-fresh.txt");
        std::fs::write(&outside_fresh, "brand new").unwrap();
        let old_symlink = builds.join("old-symlink-dir");
        std::fs::create_dir_all(&old_symlink).unwrap();
        std::os::unix::fs::symlink(&outside_fresh, old_symlink.join("link")).unwrap();
        age_link(&old_symlink.join("link"), 10);
        age(&old_symlink, 10);

        let actor = Actor::new(&ws, "agy", None).unwrap();
        let rep = apply(&ws, &conn, "h", &["builds"], 3, &actor, &quiet()).unwrap();
        assert!(rep.failed.is_empty(), "{:?}", rep.failed);
        assert!(!kache_cleaned.exists(), "anchored target/ dir-mtime-bumped old build must be removed");
        assert!(!kache_prefixed_tag.exists(), "anchored target-kache/ (CACHEDIR.TAG) must be removed");
        assert!(!kache_prefixed_rustc.exists(), "anchored target-kache/ (.rustc_info.json) must be removed");
        assert!(!direct_cargo.exists(), "anchored top-level Cargo target (.rustc_info.json) must be removed");
        assert!(!old_empty.exists(), "old empty build must be removed");
        assert!(!old_symlink.exists(), "old build with aged symlink to fresh target must be removed");
        assert!(spec_draft.is_dir(), "unanchored spec-draft/target-model/layers must stay protected");
        assert!(unanchored_empty_tk.is_dir(), "empty brand-new target-kache/ without markers must stay protected");
        assert!(cp_p_new.is_dir(), "fresh cp -p restored dir outside Cargo target roots must stay protected");
        assert!(old_with_fresh_nontarget_dir.is_dir(), "fresh non-target subdir must stay protected");
        assert!(fresh_empty.is_dir(), "brand-new empty directory must stay protected");
        assert!(old_with_fresh.is_dir(), "build with fresh regular file inside anchored target/ must stay protected");
        assert!(outside_fresh.is_file(), "external symlink target must remain untouched");
    }

    #[test]
    fn test_item805_apply_scales_linearly_without_on_live_context_and_preserves_toctou() {
        let _serial = one_at_a_time();
        let (t, ws, conn) = scratch_ws(false);
        let bin = t.path().join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        let docker_ps_calls = t.path().join("docker.ps.calls");
        let docker_inspect_calls = t.path().join("docker.inspect.calls");
        let docker_ps_state = t.path().join("docker.ps.state");
        let docker_inspect_state = t.path().join("docker.inspect.state");
        let docker_fail_flag = t.path().join("docker.fail");
        let systemctl_calls = t.path().join("systemctl.calls");

        let unrelated_cid = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let set_docker_state = |containers: serde_json::Value| {
            let ps_lines: String = containers
                .as_array()
                .unwrap()
                .iter()
                .map(|c| {
                    format!(
                        "{} {}\n",
                        c["Id"].as_str().unwrap(),
                        c["State"]["Status"].as_str().unwrap()
                    )
                })
                .collect();
            std::fs::write(&docker_ps_state, ps_lines).unwrap();
            std::fs::write(&docker_inspect_state, serde_json::to_vec(&containers).unwrap()).unwrap();
        };
        set_docker_state(serde_json::json!([{
            "Id": unrelated_cid,
            "Name": "/unrelated-stopped",
            "State": {"Status": "exited", "Running": false},
            "Mounts": [{"Type": "bind", "Source": t.path().join("elsewhere").display().to_string(), "Destination": "/elsewhere"}],
        }]));

        let counting_probes = Probes {
            docker: fake(
                &bin,
                "docker-count",
                &format!(
                    "case \"$1\" in\n\
                       ps) echo 1 >> '{ps_calls}'; if [ -f '{fail}' ]; then echo daemon-err >&2; exit 1; fi; cat '{ps_state}';;\n\
                       inspect) echo 1 >> '{ins_calls}'; if [ -f '{fail}' ]; then echo daemon-err >&2; exit 1; fi; cat '{ins_state}';;\n\
                     esac",
                    fail = docker_fail_flag.display(),
                    ps_calls = docker_ps_calls.display(),
                    ps_state = docker_ps_state.display(),
                    ins_calls = docker_inspect_calls.display(),
                    ins_state = docker_inspect_state.display(),
                ),
            ),
            systemctl: fake(
                &bin,
                "systemctl-count",
                &format!("if [ \"$2\" = list-units ]; then echo 1 >> '{}'; fi", systemctl_calls.display()),
            ),
            gh: "true".into(),
        };
        let count_lines = |p: &Path| {
            std::fs::read_to_string(p)
                .map(|s| s.lines().count())
                .unwrap_or(0)
        };
        let make_old = |base: &Path, name: &str| {
            let d = base.join(name);
            std::fs::create_dir_all(&d).unwrap();
            std::fs::write(d.join("f"), "x").unwrap();
            age(&d.join("f"), 10);
            age(&d, 10);
            d.canonicalize().unwrap()
        };

        // 1. `plan_then_apply` over 40 removable dirs (20 builds + 20 tmp) runs the cheap
        // per-item `docker ps` liveness probe before each removal, while calling `docker inspect`
        // and `systemctl` ONCE (not 41 times) when the container set/state is unchanged.
        let builds = ws.caches_dir.join("builds");
        let scratch = ws.work_dir.join("scratch");
        for i in 0..20 {
            make_old(&builds, &format!("b-{i:02}"));
            make_old(&scratch, &format!("s-{i:02}"));
        }
        let actor = Actor::new(&ws, "agy", None).unwrap();
        let plan_file = t.path().join("plan805.json");
        let rep = plan_then_apply(&ws, &conn, "h", &["builds", "tmp"], 3, &actor, &counting_probes, &plan_file).unwrap();
        assert!(rep.failed.is_empty(), "{:?}", rep.failed);
        assert_eq!(rep.removed.len(), 40, "skipped={:?}", rep.skipped);
        assert_eq!(count_lines(&docker_ps_calls), 41, "expected initial + 40 per-item cheap docker ps probes");
        assert_eq!(count_lines(&docker_inspect_calls), 1, "unchanged container set must not re-run docker inspect O(N) times");
        assert_eq!(count_lines(&systemctl_calls), 1, "plan_then_apply must not reload systemctl O(N) times");

        // 2. Over 70 removable dirs (> LIVE_CONTEXT_REFRESH_BATCH = 64), full refreshes stay bounded
        // (initial + 1 batch refresh = 2 calls, NOT 71 calls).
        let _ = std::fs::remove_file(&docker_ps_calls);
        let _ = std::fs::remove_file(&docker_inspect_calls);
        let _ = std::fs::remove_file(&systemctl_calls);
        for i in 0..70 {
            make_old(&scratch, &format!("batch-{i:03}"));
        }
        let rep = apply(&ws, &conn, "h", &["tmp"], 3, &actor, &counting_probes).unwrap();
        assert!(rep.failed.is_empty(), "{:?}", rep.failed);
        assert_eq!(rep.removed.len(), 70);
        let di = count_lines(&docker_inspect_calls);
        let sc = count_lines(&systemctl_calls);
        assert!((2..=3).contains(&di), "expected bounded periodic refresh (2..=3), got docker_inspect={di}");
        assert!((2..=3).contains(&sc), "expected bounded periodic refresh (2..=3), got systemctl={sc}");

        // 2b. Review #2918 N2: skipped-on-recheck items ALSO increment `ops_since_refresh` so
        // 70 skipped candidates still trigger periodic full refresh (not postponed indefinitely).
        let _ = std::fs::remove_file(&systemctl_calls);
        for i in 0..70 {
            make_old(&scratch, &format!("skipbatch-{i:03}"));
        }
        let ctx_skip = LiveContext::load_for_kinds(&ws, &conn, &counting_probes, &["tmp"]).unwrap().for_age(3);
        let loaded_skip = Instant::now();
        let planned_skip = vec![("tmp".to_string(), candidates(&ws, &ctx_skip, "tmp", 3))];
        assert_eq!(planned_skip[0].1.iter().filter(|c| !c.live).count(), 70);
        let rep_skip = apply_planned(
            &ws,
            &conn,
            "h",
            &["tmp"],
            3,
            &actor,
            &counting_probes,
            planned_skip,
            ctx_skip,
            loaded_skip,
            None,
            None,
            &mut |_db, cand| {
                // Touch every candidate right before recheck so all 70 are skipped.
                std::fs::write(Path::new(&cand.path).join("fresh"), "1").unwrap();
            },
        )
        .unwrap();
        assert!(rep_skip.removed.is_empty() && rep_skip.skipped.len() == 70);
        let sc_skip = count_lines(&systemctl_calls);
        assert!((2..=3).contains(&sc_skip), "skipped items must still advance ops_since_refresh; got systemctl={sc_skip}");
        for i in 0..70 {
            let _ = std::fs::remove_dir_all(scratch.join(format!("skipbatch-{i:03}")));
        }

        // 3. Deterministic TOCTOU + Review #2918 B1 mid-run Docker container race test:
        // - `b-first` stays untouched -> removed
        // - `b-second`: a NEW container appears AFTER initial snapshot with a narrow bind mount
        //   on `builds/b-second` -> per-item `docker ps` detects the diff -> reloads `docker inspect`
        //   -> `builds/b-second` MUST BE KEPT!
        // - `b-restarted`: an existing stopped container mounting `builds` transitions `exited` ->
        //   `running` mid-apply -> state diff reloads `docker inspect` -> MUST BE KEPT!
        // - `b-probe-fail`: `docker ps` fails (`exit 1`) mid-apply -> MUST fail closed and keep!
        // - `fresh_dir`, `job_dir`, `pin_dir`, `proc_dir` -> all kept by local TOCTOU rechecks!
        let _ = std::fs::remove_file(&docker_ps_calls);
        let _ = std::fs::remove_file(&docker_inspect_calls);
        let _ = std::fs::remove_file(&docker_fail_flag);
        let builds_canon = builds.canonicalize().unwrap();
        set_docker_state(serde_json::json!([{
            "Id": unrelated_cid,
            "Name": "/stopped-broad-builds",
            "State": {"Status": "exited", "Running": false},
            "Mounts": [{"Type": "bind", "Source": builds_canon.display().to_string(), "Destination": "/opt/cuteafd-target"}],
        }]));

        let b_first = make_old(&builds, "toctou-0-b-first");
        let b_second = make_old(&builds, "toctou-1-b-second");
        let fresh_dir = make_old(&builds, "toctou-2-fresh");
        let job_dir = make_old(&builds, "toctou-3-job");
        let pin_dir = make_old(&builds, "toctou-4-pin");
        let proc_dir = make_old(&builds, "toctou-5-proc");
        let b_restarted = make_old(&builds, "toctou-6-b-restarted");
        let b_probe_fail = make_old(&builds, "toctou-7-b-probe-fail");

        let ctx = LiveContext::load_for_kinds(&ws, &conn, &counting_probes, &["builds"]).unwrap().for_age(3);
        let loaded_at = Instant::now();
        let planned = vec![("builds".to_string(), candidates(&ws, &ctx, "builds", 3))];
        assert_eq!(planned[0].1.iter().filter(|c| !c.live).count(), 8);

        let new_cid = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
        let mut spawned: Option<std::process::Child> = None;
        let rep = apply_planned(
            &ws,
            &conn,
            "h",
            &["builds"],
            3,
            &actor,
            &counting_probes,
            planned,
            ctx,
            loaded_at,
            None,
            None,
            &mut |db, cand| {
                let p = Path::new(&cand.path);
                if p == b_second {
                    // Mid-apply container start with a narrow bind mount on `builds/b-second`.
                    set_docker_state(serde_json::json!([
                        {
                            "Id": unrelated_cid,
                            "Name": "/stopped-broad-builds",
                            "State": {"Status": "exited", "Running": false},
                            "Mounts": [{"Type": "bind", "Source": builds_canon.display().to_string(), "Destination": "/opt/cuteafd-target"}],
                        },
                        {
                            "Id": new_cid,
                            "Name": "/mid-apply-worker",
                            "State": {"Status": "running", "Running": true},
                            "Mounts": [{"Type": "bind", "Source": b_second.display().to_string(), "Destination": "/work"}],
                        }
                    ]));
                } else if p == fresh_dir {
                    std::fs::write(p.join("touched-mid-apply"), "live").unwrap();
                } else if p == job_dir {
                    db.execute(
                        "INSERT INTO jobs (name, unit_name, host, peer_id, workdir, locks_json, command, log_path, exit_file, status, started_at, last_checked_at)
                         VALUES ('race', 'u-race', 'local', 'agy', ?1, '[]', 'sleep 1', '/tmp/l', '/tmp/e', 'running', 't', 't')",
                        params![cand.path],
                    )
                    .unwrap();
                } else if p == pin_dir {
                    let exp = (chrono::Utc::now() + chrono::Duration::days(3)).format("%Y-%m-%d").to_string();
                    std::fs::write(
                        ws.caches_dir.join("evidence-pins.json"),
                        format!(r#"{{"schema":1,"pins":[{{"path":"builds/toctou-4-pin","owner":"agy","expires":"{exp}","reason":"race"}}]}}"#),
                    )
                    .unwrap();
                } else if p == proc_dir {
                    let child = Command::new("sleep")
                        .arg("30")
                        .current_dir(p)
                        .spawn()
                        .unwrap();
                    spawned = Some(child);
                } else if p == b_restarted {
                    // Existing stopped broad-mount container transitions `exited` -> `running`!
                    set_docker_state(serde_json::json!([
                        {
                            "Id": unrelated_cid,
                            "Name": "/stopped-broad-builds",
                            "State": {"Status": "running", "Running": true},
                            "Mounts": [{"Type": "bind", "Source": builds_canon.display().to_string(), "Destination": "/opt/cuteafd-target"}],
                        }
                    ]));
                } else if p == b_probe_fail {
                    // Docker daemon fails mid-apply -> must fail closed!
                    std::fs::write(&docker_fail_flag, "1").unwrap();
                }
            },
        )
        .unwrap();
        let _ = std::fs::remove_file(&docker_fail_flag);
        if let Some(mut child) = spawned {
            let _ = child.kill();
            let _ = child.wait();
        }
        assert!(rep.failed.is_empty(), "{:?}", rep.failed);
        assert_eq!(
            rep.removed.iter().map(|r| PathBuf::from(&r.path)).collect::<Vec<_>>(),
            vec![b_first.clone()],
            "only untouched b-first should be removed; skipped={:?}",
            rep.skipped
        );
        assert!(!b_first.exists());
        assert!(b_second.is_dir(), "mid-apply newly mounted builds/b-second MUST be kept (B1)");
        assert!(fresh_dir.is_dir(), "freshly modified TOCTOU dir must stay");
        assert!(job_dir.is_dir(), "newly job-referenced TOCTOU dir must stay");
        assert!(pin_dir.is_dir(), "newly pinned TOCTOU dir must stay");
        assert!(proc_dir.is_dir(), "newly process-held TOCTOU dir must stay");
        assert!(b_restarted.is_dir(), "container restarted exited->running mid-apply MUST be kept (B1)");
        assert!(b_probe_fail.is_dir(), "docker ps probe failure mid-apply MUST fail closed (B1)");

        let skip_reasons = |target: &Path| {
            rep.skipped
                .iter()
                .find(|c| Path::new(&c.path) == target)
                .map(|c| c.live_reasons.clone())
                .unwrap_or_default()
        };
        assert!(
            skip_reasons(&b_second).iter().any(|r| r.contains("container mount") && r.contains("mid-apply-worker")),
            "b-second skipped reasons: {:?}",
            skip_reasons(&b_second)
        );
        assert!(
            skip_reasons(&b_restarted).iter().any(|r| r.contains("container mount") && r.contains("stopped-broad-builds")),
            "b-restarted skipped reasons: {:?}",
            skip_reasons(&b_restarted)
        );
        assert!(
            skip_reasons(&b_probe_fail).iter().any(|r| r.contains("container check failed (fail closed)")),
            "b-probe-fail skipped reasons: {:?}",
            skip_reasons(&b_probe_fail)
        );
        // Inspect ran only on initial load + 2 real container changes (`b-second`, `b-restarted`),
        // NOT on every unchanged item!
        assert_eq!(count_lines(&docker_inspect_calls), 3, "docker inspect must only reload on actual ps diffs");
        assert_eq!(count_lines(&docker_ps_calls), 9, "docker ps must probe before every candidate (1 initial + 8)");
    }

    fn age_tree_days(root: &Path, days: u64) {
        let mut all: Vec<PathBuf> = vec![root.to_path_buf()];
        let mut i = 0;
        while i < all.len() {
            if let Ok(m) = std::fs::symlink_metadata(&all[i]) {
                if m.is_dir() {
                    if let Ok(rd) = std::fs::read_dir(&all[i]) {
                        for e in rd.flatten() {
                            all.push(e.path());
                        }
                    }
                }
            }
            i += 1;
        }
        for p in all.iter().rev() {
            if std::fs::symlink_metadata(p).is_ok_and(|m| m.file_type().is_symlink()) {
                age_link(p, days);
            } else {
                age(p, days);
            }
        }
    }

    fn make_aged_worktree(repo: &Path, wt: &Path, branch: Option<&str>, days: u64) -> PathBuf {
        std::fs::create_dir_all(wt.parent().unwrap()).unwrap();
        match branch {
            Some(b) => git(repo, &["worktree", "add", "-q", "-b", b, &wt.display().to_string()]),
            None => git(repo, &["worktree", "add", "-q", "--detach", &wt.display().to_string()]),
        }
        age_tree_days(wt, days);
        wt.canonicalize().unwrap()
    }

    #[test]
    fn test_item1355_container_mounts_protect_worktrees_builds_and_task_caches_running_and_stopped() {
        let _serial = one_at_a_time();
        let (t, ws, conn) = scratch_ws(false);
        git(&ws.repo_root, &["init", "-q", "-b", "dev"]);
        std::fs::write(ws.repo_root.join(".gitignore"), "peerswarm.state/\n").unwrap();
        git(&ws.repo_root, &["add", ".gitignore"]);
        git(&ws.repo_root, &["commit", "-q", "-m", "init"]);

        let peers_tasks = ws.peers_dir.join("claude/tasks");
        let wt_running = make_aged_worktree(&ws.repo_root, &peers_tasks.join("wt-running-mount"), None, 10);
        let wt_stopped_exact = make_aged_worktree(&ws.repo_root, &peers_tasks.join("wt-stopped-exact"), None, 10);
        let wt_stopped_desc = make_aged_worktree(&ws.repo_root, &peers_tasks.join("wt-stopped-desc"), None, 10);
        std::fs::create_dir_all(wt_stopped_desc.join("third_party/sparkinfer")).unwrap();
        age_tree_days(&wt_stopped_desc, 10);
        let wt_paused = make_aged_worktree(&ws.repo_root, &peers_tasks.join("wt-paused-mount"), None, 10);
        let wt_created = make_aged_worktree(&ws.repo_root, &peers_tasks.join("wt-created-mount"), None, 10);
        let wt_labeled = make_aged_worktree(&ws.repo_root, &peers_tasks.join("glm54-1202-daemon"), None, 10);
        let wt_unmounted = make_aged_worktree(&ws.repo_root, &peers_tasks.join("glm54-1202-daemon-stale"), None, 10);

        let make_old_dir = |p: PathBuf, sub: &str| {
            std::fs::create_dir_all(p.join(sub)).unwrap();
            std::fs::write(p.join(sub).join("f.bin"), "old").unwrap();
            age_tree_days(&p, 10);
            p.canonicalize().unwrap()
        };
        let build_stopped_desc = make_old_dir(ws.caches_dir.join("builds/my-build-stopped"), "container-home");
        let wip_run_stopped = make_old_dir(
            ws.caches_dir.join("wip-run/claude-glm54-1202"),
            "real2/serve-glm54/bin",
        );
        let build_unmounted = make_old_dir(ws.caches_dir.join("builds/stale-unmounted-build"), "out");
        let tc_stopped_desc = make_old_dir(ws.caches_dir.join("glm54-task-cache"), "sub/data");
        let tc_unmounted = make_old_dir(ws.caches_dir.join("stale-unmounted-cache"), "sub");

        let bin = t.path().join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        let make_docker = |label: &str, containers: serde_json::Value| -> Probes {
            let json_path = bin.join(format!("{label}.json"));
            let ps_path = bin.join(format!("{label}.ps"));
            std::fs::write(&json_path, serde_json::to_vec(&containers).unwrap()).unwrap();
            let ps_lines: String = containers
                .as_array()
                .unwrap()
                .iter()
                .map(|c| {
                    format!(
                        "{} {}\n",
                        c["Id"].as_str().unwrap(),
                        c["State"]["Status"].as_str().unwrap()
                    )
                })
                .collect();
            std::fs::write(&ps_path, ps_lines).unwrap();
            Probes {
                docker: fake(
                    &bin,
                    &format!("docker-{label}"),
                    &format!("case \"$1\" in ps) cat '{}';; inspect) cat '{}';; esac", ps_path.display(), json_path.display()),
                ),
                ..quiet()
            }
        };

        let root_canon = ws.repo_root.canonicalize().unwrap();
        let probes = make_docker("mix1355", serde_json::json!([
            {
                "Id": "1000000000000000000000000000000000000000000000000000000000000001",
                "Name": "/c-running-wt",
                "State": {"Status": "running", "Running": true},
                "Mounts": [{"Type": "bind", "Source": wt_running.display().to_string(), "Destination": "/work"}],
            },
            {
                "Id": "1000000000000000000000000000000000000000000000000000000000000002",
                "Name": "/c-stopped-exact",
                "State": {"Status": "exited", "Running": false},
                "Mounts": [
                    {"Type": "bind", "Source": root_canon.display().to_string(), "Destination": "/repo"},
                    {"Type": "bind", "Source": wt_stopped_exact.display().to_string(), "Destination": "/src"},
                ],
            },
            {
                "Id": "1000000000000000000000000000000000000000000000000000000000000003",
                "Name": "/c-stopped-desc",
                "State": {"Status": "exited", "Running": false},
                "Mounts": [
                    {"Type": "bind", "Source": wt_stopped_desc.join("third_party/sparkinfer").display().to_string(), "Destination": "/sparkinfer"},
                    {"Type": "bind", "Source": build_stopped_desc.join("container-home").display().to_string(), "Destination": "/home/dev"},
                    {"Type": "bind", "Source": wip_run_stopped.join("real2/serve-glm54/bin").display().to_string(), "Destination": "/opt/cuteafd/bin"},
                    {"Type": "bind", "Source": tc_stopped_desc.join("sub/data").display().to_string(), "Destination": "/cache"},
                ],
            },
            {
                "Id": "1000000000000000000000000000000000000000000000000000000000000004",
                "Name": "/c-paused",
                "State": {"Status": "paused", "Running": true, "Paused": true},
                "Mounts": [{"Type": "bind", "Source": wt_paused.display().to_string(), "Destination": "/src"}],
            },
            {
                "Id": "1000000000000000000000000000000000000000000000000000000000000005",
                "Name": "/c-created",
                "State": {"Status": "created", "Running": false},
                "Mounts": [{"Type": "bind", "Source": wt_created.display().to_string(), "Destination": "/src"}],
            },
            {
                "Id": "1000000000000000000000000000000000000000000000000000000000000006",
                "Name": "/c-labeled",
                "State": {"Status": "exited", "Running": false},
                "Mounts": [],
                "Config": {
                    "Labels": {
                        "io.peerswarm.worktree": "glm54-1202-daemon"
                    }
                }
            }
        ]));

        let preview = plan(&ws, &conn, "h", &["worktrees", "builds", "task-caches"], 24, &probes).unwrap();
        let find = |kind: &str, p: &Path| {
            preview.categories[kind]
                .iter()
                .find(|c| Path::new(&c.path) == p)
                .unwrap_or_else(|| panic!("missing {kind} candidate {}", p.display()))
        };

        for (kind, protected, needle) in [
            ("worktrees", &wt_running, "c-running-wt"),
            ("worktrees", &wt_stopped_exact, "c-stopped-exact"),
            ("worktrees", &wt_stopped_desc, "c-stopped-desc"),
            ("worktrees", &wt_paused, "c-paused"),
            ("worktrees", &wt_created, "c-created"),
            ("worktrees", &wt_labeled, "container label io.peerswarm.worktree=glm54-1202-daemon"),
            ("builds", &build_stopped_desc, "c-stopped-desc"),
            ("builds", &wip_run_stopped, "c-stopped-desc"),
            ("task-caches", &tc_stopped_desc, "c-stopped-desc"),
        ] {
            let c = find(kind, protected);
            assert!(
                c.live && c.live_reasons.iter().any(|r| r.contains(needle)),
                "{kind} {} should be LIVE with {needle:?}, got: {:?}",
                protected.display(),
                c.live_reasons
            );
        }

        // Unmounted, unreferenced old paths (including prefix sibling) remain clean [candidate]s!
        assert!(!find("worktrees", &wt_unmounted).live, "{:?}", find("worktrees", &wt_unmounted).live_reasons);
        assert!(!find("builds", &build_unmounted).live, "{:?}", find("builds", &build_unmounted).live_reasons);
        assert!(!find("task-caches", &tc_unmounted).live, "{:?}", find("task-caches", &tc_unmounted).live_reasons);

        // Fail-closed: docker inspect error on a running container MUST keep all worktrees, builds, and task-caches live.
        let bad_inspect = Probes {
            docker: fake(
                &bin,
                "docker-bad-inspect",
                "case \"$1\" in ps) echo 'aaaa running';; inspect) echo 'Error: No such object: aaaa' >&2; exit 1;; esac",
            ),
            ..quiet()
        };
        let p_fail = plan(&ws, &conn, "h", &["worktrees", "builds", "task-caches"], 24, &bad_inspect).unwrap();
        for (kind, path) in [
            ("worktrees", &wt_unmounted),
            ("builds", &build_unmounted),
            ("task-caches", &tc_unmounted),
        ] {
            let c = p_fail.categories[kind].iter().find(|c| Path::new(&c.path) == path).unwrap();
            assert!(
                c.live && c.live_reasons.iter().any(|r| r.contains("container check failed (fail closed)")),
                "docker inspect failure must fail closed on {kind}: {:?}",
                c.live_reasons
            );
        }

        // Apply removes ONLY the 3 unmounted/unreferenced directories and preserves every container-backed path.
        let actor = Actor::new(&ws, "agy", None).unwrap();
        let rep = apply(&ws, &conn, "h", &["worktrees", "builds", "task-caches"], 24, &actor, &probes).unwrap();
        assert!(rep.failed.is_empty(), "{:?}", rep.failed);
        let mut removed: Vec<PathBuf> = rep.removed.iter().map(|r| PathBuf::from(&r.path)).collect();
        removed.sort();
        let mut expected = vec![wt_unmounted.clone(), build_unmounted.clone(), tc_unmounted.clone()];
        expected.sort();
        assert_eq!(removed, expected, "skipped={:?}", rep.skipped);
        for keep in [
            &wt_running, &wt_stopped_exact, &wt_stopped_desc, &wt_paused, &wt_created,
            &wt_labeled, &build_stopped_desc, &wip_run_stopped, &tc_stopped_desc,
        ] {
            assert!(keep.is_dir(), "container-protected path was deleted: {}", keep.display());
        }
    }

    #[test]
    fn test_item1355_active_item_comments_jobs_and_leases_protect_worktrees_builds_and_task_caches() {
        let _serial = one_at_a_time();
        let (_t, ws, conn) = scratch_ws(false);
        git(&ws.repo_root, &["init", "-q", "-b", "dev"]);
        std::fs::write(ws.repo_root.join(".gitignore"), "peerswarm.state/\n").unwrap();
        git(&ws.repo_root, &["add", ".gitignore"]);
        git(&ws.repo_root, &["commit", "-q", "-m", "init"]);

        let claude_tasks = ws.peers_dir.join("claude/tasks");
        // Exact #1212 incident scenario: detached worktree >24h referenced ONLY by failed jobs
        // belonging to an `in_progress` item (NO comments, NO branch, NO worktree_path).
        let wt_daemon = make_aged_worktree(&ws.repo_root, &claude_tasks.join("glm54-1202-daemon"), None, 10);
        let wt_daemon_sibling = make_aged_worktree(&ws.repo_root, &claude_tasks.join("glm54-1202-daemon-old"), None, 10);
        let wt_comment_ref = make_aged_worktree(&ws.repo_root, &claude_tasks.join("glm54-1202-commented"), None, 10);
        let wt_branch_in_comment = make_aged_worktree(
            &ws.repo_root,
            &claude_tasks.join("custom-landing-dir"),
            Some("work/claude/glm54-1202-joint"),
            10,
        );
        let wt_blocked_comment = make_aged_worktree(&ws.repo_root, &claude_tasks.join("blocked-comment-wt"), None, 10);
        let wt_blocked_job = make_aged_worktree(&ws.repo_root, &claude_tasks.join("blocked-job-wt"), None, 10);
        let wt_table_linked = make_aged_worktree(&ws.repo_root, &claude_tasks.join("wt-table-linked"), None, 10);
        let wt_queued_job = make_aged_worktree(&ws.repo_root, &claude_tasks.join("queued-wt-1355"), None, 10);
        let wt_fenced_lease = make_aged_worktree(&ws.repo_root, &claude_tasks.join("fenced-wt-1355"), None, 10);
        let wt_subagent_brief = make_aged_worktree(&ws.repo_root, &claude_tasks.join("subagent-wt-1355"), None, 10);
        let wt_done_ref = make_aged_worktree(&ws.repo_root, &claude_tasks.join("done-wt-1355"), None, 10);
        let wt_cancelled_ref = make_aged_worktree(&ws.repo_root, &claude_tasks.join("cancelled-wt-1355"), None, 10);
        let wt_backlog_ref = make_aged_worktree(&ws.repo_root, &claude_tasks.join("backlog-wt-1355"), None, 10);
        let wt_toctou = make_aged_worktree(&ws.repo_root, &claude_tasks.join("toctou-comment-wt"), None, 10);

        let make_old_dir = |p: PathBuf| {
            std::fs::create_dir_all(&p).unwrap();
            std::fs::write(p.join("artifact.bin"), "old").unwrap();
            age_tree_days(&p, 10);
            p.canonicalize().unwrap()
        };
        let build_title_ref = make_old_dir(ws.caches_dir.join("builds/agy-gc1355-target"));
        let build_queued_ref = make_old_dir(ws.caches_dir.join("builds/queued-build-1355"));
        let build_leased_task = make_old_dir(ws.caches_dir.join("builds/leased-build-1355"));
        let build_noise_generic = make_old_dir(ws.caches_dir.join("builds/report"));
        let build_noise_digits = make_old_dir(ws.caches_dir.join("builds/2026"));
        let build_explicit_noise_path = make_old_dir(ws.caches_dir.join("builds/check"));
        let build_stale = make_old_dir(ws.caches_dir.join("builds/truly-stale-build"));
        let tc_review_body = make_old_dir(ws.caches_dir.join("glm54-cache-1355"));
        let tc_stale = make_old_dir(ws.caches_dir.join("truly-stale-cache"));
        let tmp_ref = make_old_dir(ws.work_dir.join("scratch/glm54-scratch-1355"));
        let tmp_stale = make_old_dir(ws.work_dir.join("scratch/stale-scratch-1355"));

        // 1. Exact #1212 incident scenario: `in_progress` item with NULL branch & worktree_path,
        //    ZERO comments mentioning `glm54-1202-daemon`, and two FAILED jobs on that item whose
        //    `workdir` is `peers/claude/main` while `command` names `TREE=.../glm54-1202-daemon`.
        conn.execute(
            "INSERT INTO items (title, body, status, created_at, updated_at)
             VALUES ('GLM-5.4 2B live qual', 'Qualification run tracker', 'in_progress', 't', 't')",
            [],
        )
        .unwrap();
        let item_1212_id = conn.last_insert_rowid();
        let main_dir = ws.peers_dir.join("claude/main");
        std::fs::create_dir_all(&main_dir).unwrap();
        conn.execute(
            "INSERT INTO jobs (name, unit_name, host, peer_id, item_id, workdir, locks_json, command, log_path, exit_file, status, started_at, last_checked_at)
             VALUES ('glm54-start1', 'u-36893', 'local', 'claude', ?1, ?2, '[]', ?3, '/tmp/36893.log', '/tmp/36893.exit', 'failed', 't', 't')",
            params![item_1212_id, main_dir.display().to_string(), format!("env SLOT=real2 TREE={} bash run.sh", wt_daemon.display())],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO jobs (name, unit_name, host, peer_id, item_id, workdir, locks_json, command, log_path, exit_file, status, started_at, last_checked_at)
             VALUES ('glm54-start2', 'u-36907', 'local', 'claude', ?1, ?2, '[]', ?3, '/tmp/36907.log', '/tmp/36907.exit', 'failed', 't', 't')",
            params![item_1212_id, main_dir.display().to_string(), format!("env SLOT=real2 TREE={} bash run.sh", wt_daemon.display())],
        )
        .unwrap();
        let newest_failed_job_id = conn.last_insert_rowid();

        // 2. Second `in_progress` item with title/body/comments exercising basename, ellipsis,
        //    Markdown underscores, branch-in-comment, `tmp` scratch ref, noise guards, and explicit path.
        conn.execute(
            "INSERT INTO items (title, body, status, created_at, updated_at)
             VALUES ('GLM-5.4 live qual using agy-gc1355-target', 'See report 2026, caches/builds/check, and _glm54-scratch-1355_.', 'in_progress', 't', 't')",
            [],
        )
        .unwrap();
        let active_item_id = conn.last_insert_rowid();
        conn.execute(
            "INSERT INTO item_comments (item_id, author, body, created_at)
             VALUES (?1, 'claude', 'Start 3 uses glm54-1202-commented... Landing branch (work/claude/glm54-1202-joint) has different kernels.', 't')",
            params![active_item_id],
        )
        .unwrap();
        // Worktree linked via `worktrees.item_id` (even when `items.worktree_path` is NULL).
        conn.execute(
            "INSERT INTO worktrees (path, peer_id, task_slug, branch, item_id, created_at)
             VALUES (?1, 'claude', 'wt-table-linked', '', ?2, 't')",
            params![wt_table_linked.display().to_string(), active_item_id],
        )
        .unwrap();

        // 3. `review` item naming a task-cache in its body, and `blocked` item naming one worktree
        //    in a comment and another in a finished job.
        conn.execute(
            "INSERT INTO items (title, body, status, created_at, updated_at)
             VALUES ('Review item', 'Validate against glm54-cache-1355 before merge', 'review', 't', 't')",
            [],
        )
        .unwrap();
        let review_item_id = conn.last_insert_rowid();
        conn.execute(
            "INSERT INTO items (title, body, status, created_at, updated_at)
             VALUES ('Paused work', 'Waiting on dependency', 'blocked', 't', 't')",
            [],
        )
        .unwrap();
        let blocked_item_id = conn.last_insert_rowid();
        conn.execute(
            "INSERT INTO item_comments (item_id, author, body, created_at)
             VALUES (?1, 'claude', 'Paused on _blocked-comment-wt_ until dependency lands.', 't')",
            params![blocked_item_id],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO jobs (name, unit_name, host, peer_id, item_id, workdir, locks_json, command, log_path, exit_file, status, started_at, last_checked_at)
             VALUES ('blk-j', 'u-blk-1355', 'local', 'claude', ?1, ?2, '[]', 'cargo test', '/tmp/b.log', '/tmp/b.exit', 'succeeded', 't', 't')",
            params![blocked_item_id, wt_blocked_job.display().to_string()],
        )
        .unwrap();
        let blocked_job_id = conn.last_insert_rowid();

        // 4. Terminal (`done`, `cancelled`) and backlog (`open`) items mentioning old worktrees in
        //    comments AND finished jobs must NOT protect them.
        for (status, name) in [
            ("done", "done-wt-1355"),
            ("cancelled", "cancelled-wt-1355"),
            ("open", "backlog-wt-1355"),
        ] {
            conn.execute(
                "INSERT INTO items (title, body, status, created_at, updated_at) VALUES (?1, ?2, ?3, 't', 't')",
                params![format!("item {name}"), format!("body mentions {name}"), status],
            )
            .unwrap();
            let iid = conn.last_insert_rowid();
            conn.execute(
                "INSERT INTO item_comments (item_id, author, body, created_at) VALUES (?1, 'claude', ?2, 't')",
                params![iid, format!("comment mentions {name}")],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO jobs (name, unit_name, host, peer_id, item_id, workdir, locks_json, command, log_path, exit_file, status, started_at, last_checked_at)
                 VALUES ('old-j', ?1, 'local', 'claude', ?2, '/', '[]', ?3, '/tmp/o.log', '/tmp/o.exit', 'failed', 't', 't')",
                params![format!("u-{name}"), iid, format!("env TREE={name} bash run.sh")],
            )
            .unwrap();
        }

        // 5. Queued durable job whose command references a worktree (relative path) and build (basename).
        conn.execute(
            "INSERT INTO jobs (name, unit_name, host, peer_id, workdir, locks_json, command, log_path, exit_file, status, started_at, last_checked_at)
             VALUES ('q-job', 'u-queued-1355', 'local', 'claude', '/', '[]',
                     'env TARGET=queued-build-1355 TREE=peers/claude/tasks/queued-wt-1355 bash run.sh',
                     '/tmp/q.log', '/tmp/q.exit', 'queued', 't', 't')",
            [],
        )
        .unwrap();
        let queued_job_id = conn.last_insert_rowid();

        // 6. Held resource lease fenced on a failed job whose workdir is main, while its command names fenced-wt-1355;
        //    plus a queued lease whose `task` names `leased-build-1355`.
        conn.execute(
            "INSERT INTO jobs (name, unit_name, host, peer_id, workdir, locks_json, command, log_path, exit_file, status, started_at, last_checked_at)
             VALUES ('fenced-j', 'u-fenced-1355', 'local', 'claude', '/', '[]',
                     'env TREE=peers/claude/tasks/fenced-wt-1355 bash serve.sh',
                     '/tmp/f.log', '/tmp/f.exit', 'failed', 't', 't')",
            [],
        )
        .unwrap();
        let fenced_job_id = conn.last_insert_rowid();
        conn.execute(
            "INSERT INTO resource_tickets (resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, fenced_job_id, created_at)
             VALUES ('[\"gpu0\"]', 0, 0, 'held', 1, 1, 'claude', 'hold', ?1, 't')",
            params![fenced_job_id],
        )
        .unwrap();
        let fenced_lease_seq = conn.last_insert_rowid();
        conn.execute(
            "INSERT INTO resource_tickets (resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, task, created_at)
             VALUES ('[\"build\"]', 0, 0, 'queued', 1, 1, 'agy', 'cargo test', 'leased-build-1355', 't')",
            [],
        )
        .unwrap();
        let task_lease_seq = conn.last_insert_rowid();

        // 7. Running subagent whose brief names `subagent-wt-1355`.
        conn.execute(
            "INSERT INTO subagents (id, peer_id, brief, status, started_at, last_seen_at)
             VALUES ('sa-1355', 'agy', 'Inspect subagent-wt-1355 and report results.', 'running', 't', 't')",
            [],
        )
        .unwrap();

        let preview = plan(&ws, &conn, "h", &["worktrees", "builds", "task-caches", "tmp"], 24, &quiet()).unwrap();
        let find = |kind: &str, p: &Path| {
            preview.categories[kind]
                .iter()
                .find(|c| Path::new(&c.path) == p)
                .unwrap_or_else(|| panic!("missing {kind} candidate {}", p.display()))
        };

        // Exact #1212 incident: deduplicated to the newest failed job on the in_progress item.
        let daemon_cand = find("worktrees", &wt_daemon);
        assert_eq!(
            daemon_cand.live_reasons,
            vec![format!("referenced by active item #{item_1212_id} job #{newest_failed_job_id}")],
            "exact #1212 failed-job scenario must protect glm54-1202-daemon without spamming duplicate job lines"
        );

        // Every actively referenced path MUST be [LIVE] with the right reference label.
        for (kind, path, want) in [
            ("worktrees", &wt_comment_ref, format!("referenced by active item #{active_item_id}")),
            ("worktrees", &wt_branch_in_comment, format!("referenced by active item #{active_item_id}")),
            ("worktrees", &wt_blocked_comment, format!("referenced by active item #{blocked_item_id}")),
            ("worktrees", &wt_blocked_job, format!("referenced by active item #{blocked_item_id} job #{blocked_job_id}")),
            ("worktrees", &wt_table_linked, format!("referenced by active item #{active_item_id}")),
            ("worktrees", &wt_queued_job, format!("referenced by active job #{queued_job_id}")),
            ("worktrees", &wt_fenced_lease, format!("referenced by active lease #{fenced_lease_seq}")),
            ("worktrees", &wt_subagent_brief, "referenced by active subagent #sa-1355".to_string()),
            ("builds", &build_title_ref, format!("referenced by active item #{active_item_id}")),
            ("builds", &build_explicit_noise_path, format!("referenced by active item #{active_item_id}")),
            ("builds", &build_queued_ref, format!("referenced by active job #{queued_job_id}")),
            ("builds", &build_leased_task, format!("referenced by active lease #{task_lease_seq}")),
            ("task-caches", &tc_review_body, format!("referenced by active item #{review_item_id}")),
            ("tmp", &tmp_ref, format!("referenced by active item #{active_item_id}")),
        ] {
            let c = find(kind, path);
            assert!(
                c.live && c.live_reasons.iter().any(|r| r == &want),
                "{kind} {} expected {want:?}, got {:?}",
                path.display(),
                c.live_reasons
            );
        }

        // Unreferenced, terminal-item, backlog-prose, prefix-sibling, generic-word, and pure-numeric
        // paths MUST stay clean [candidate]s (zero false over-protection).
        for (kind, path) in [
            ("worktrees", &wt_daemon_sibling),
            ("worktrees", &wt_done_ref),
            ("worktrees", &wt_cancelled_ref),
            ("worktrees", &wt_backlog_ref),
            ("worktrees", &wt_toctou),
            ("builds", &build_noise_generic),
            ("builds", &build_noise_digits),
            ("builds", &build_stale),
            ("task-caches", &tc_stale),
            ("tmp", &tmp_stale),
        ] {
            let c = find(kind, path);
            assert!(
                !c.live,
                "{kind} {} should be a clean [candidate], got {:?}",
                path.display(),
                c.live_reasons
            );
        }

        // TOCTOU mid-apply protection: adding a comment to the in_progress item naming
        // `toctou-comment-wt` right before recheck prevents deleting it.
        let actor = Actor::new(&ws, "agy", None).unwrap();
        let ctx = LiveContext::load_for_kinds(&ws, &conn, &quiet(), &["worktrees"]).unwrap().for_age(24);
        let loaded_at = Instant::now();
        let planned = vec![("worktrees".to_string(), candidates(&ws, &ctx, "worktrees", 24))];
        let rep = apply_planned(
            &ws,
            &conn,
            "h",
            &["worktrees"],
            24,
            &actor,
            &quiet(),
            planned,
            ctx,
            loaded_at,
            None,
            None,
            &mut |db, cand| {
                if Path::new(&cand.path) == wt_toctou {
                    db.execute(
                        "INSERT INTO item_comments (item_id, author, body, created_at)
                         VALUES (?1, 'claude', 'Now actively using toctou-comment-wt!', 't')",
                        params![active_item_id],
                    )
                    .unwrap();
                }
            },
        )
        .unwrap();
        assert!(rep.failed.is_empty(), "{:?}", rep.failed);
        assert!(wt_toctou.is_dir(), "mid-apply item comment must protect toctou-comment-wt");
        assert!(wt_daemon.is_dir() && wt_comment_ref.is_dir() && wt_branch_in_comment.is_dir() && wt_blocked_comment.is_dir() && wt_blocked_job.is_dir() && wt_table_linked.is_dir());
        assert!(!wt_daemon_sibling.exists() && !wt_done_ref.exists() && !wt_cancelled_ref.exists() && !wt_backlog_ref.exists());

        // Once the in_progress/blocked items complete and subagent ends, their referenced dirs become [candidate]s.
        conn.execute("UPDATE items SET status = 'done' WHERE id IN (?1, ?2, ?3)", params![item_1212_id, active_item_id, blocked_item_id]).unwrap();
        conn.execute("UPDATE subagents SET status = 'completed' WHERE id = 'sa-1355'", []).unwrap();
        let after = plan(&ws, &conn, "h", &["worktrees", "builds", "tmp"], 24, &quiet()).unwrap();
        for (kind, path) in [
            ("worktrees", &wt_daemon),
            ("worktrees", &wt_comment_ref),
            ("worktrees", &wt_branch_in_comment),
            ("worktrees", &wt_blocked_comment),
            ("worktrees", &wt_blocked_job),
            ("worktrees", &wt_table_linked),
            ("worktrees", &wt_subagent_brief),
            ("builds", &build_title_ref),
            ("tmp", &tmp_ref),
        ] {
            let c = after.categories[kind].iter().find(|c| Path::new(&c.path) == path).unwrap();
            assert!(!c.live, "{kind} {} should be [candidate] after item/subagent completes: {:?}", path.display(), c.live_reasons);
        }

        // Verify punctuation & Markdown underscore boundary handling in `mentions` and `mentions_relative`.
        assert!(mentions("Start 3 uses glm54-1202-daemon.", "glm54-1202-daemon"));
        assert!(mentions("Start 3 uses glm54-1202-daemon. Next step", "glm54-1202-daemon"));
        assert!(mentions("Start 3 uses glm54-1202-daemon...", "glm54-1202-daemon"));
        assert!(mentions("Start 3 uses glm54-1202-daemon... next", "glm54-1202-daemon"));
        assert!(mentions("Start 3 uses _glm54-1202-daemon_.", "glm54-1202-daemon"));
        assert!(mentions("Start 3 uses __glm54-1202-daemon__...", "glm54-1202-daemon"));
        assert!(!mentions("Start 3 uses glm54-1202-daemon.bak", "glm54-1202-daemon"));
        assert!(!mentions("Start 3 uses glm54-1202-daemon..z", "glm54-1202-daemon"));
        assert!(!mentions("Start 3 uses glm54-1202-daemon...bar", "glm54-1202-daemon"));
        assert!(!mentions("Start 3 uses glm54-1202-daemon-2.", "glm54-1202-daemon"));
        assert!(!mentions("Start 3 uses pre_glm54-1202-daemon", "glm54-1202-daemon"));
        assert!(!mentions("Start 3 uses glm54-1202-daemon_2", "glm54-1202-daemon"));
        assert!(mentions_relative("See peers/claude/tasks/glm54-1202-daemon.", "peers/claude/tasks/glm54-1202-daemon"));
        assert!(mentions_relative("See _peers/claude/tasks/glm54-1202-daemon_...", "peers/claude/tasks/glm54-1202-daemon"));
        assert!(!mentions_relative("See peers/claude/tasks/glm54-1202-daemon.tar", "peers/claude/tasks/glm54-1202-daemon"));
        assert!(!mentions_relative("See /tmp/_peers/claude/tasks/glm54-1202-daemon_", "peers/claude/tasks/glm54-1202-daemon"));
    }

    #[test]
    fn test_item1355_worktree_remove_ignores_soft_free_text_but_keeps_strong_checks() {
        let _serial = one_at_a_time();
        let (t, ws, conn) = scratch_ws(false);
        git(&ws.repo_root, &["init", "-q", "-b", "dev"]);
        std::fs::write(ws.repo_root.join(".gitignore"), "peerswarm.state/\n").unwrap();
        git(&ws.repo_root, &["add", ".gitignore"]);
        git(&ws.repo_root, &["commit", "-q", "-m", "init"]);

        let tasks = ws.peers_dir.join("agy/tasks");
        // Soft-referenced worktrees: protected by `gc`, removable via explicit `worktree remove` without `--force`.
        let wt_comment = make_aged_worktree(&ws.repo_root, &tasks.join("soft-comment-wt"), None, 10);
        let wt_failed_job = make_aged_worktree(&ws.repo_root, &tasks.join("soft-failed-job-wt"), None, 10);
        let wt_brief = make_aged_worktree(&ws.repo_root, &tasks.join("soft-brief-wt"), None, 10);
        // Strong-referenced worktrees: MUST STILL refuse `worktree remove` without `--force`.
        let wt_item_path = make_aged_worktree(&ws.repo_root, &tasks.join("strong-item-path-wt"), None, 10);
        let wt_live_job = make_aged_worktree(&ws.repo_root, &tasks.join("strong-live-job-wt"), None, 10);
        let wt_ctr = make_aged_worktree(&ws.repo_root, &tasks.join("strong-ctr-wt"), None, 10);
        std::fs::create_dir_all(wt_ctr.join("sub")).unwrap();
        age_tree_days(&wt_ctr, 10);
        let wt_proc = make_aged_worktree(&ws.repo_root, &tasks.join("strong-proc-wt"), None, 10);

        conn.execute(
            "INSERT INTO items (title, body, status, worktree_path, created_at, updated_at)
             VALUES ('Active item', 'Discusses soft-comment-wt in body', 'in_progress', ?1, 't', 't')",
            params![wt_item_path.display().to_string()],
        )
        .unwrap();
        let item_id = conn.last_insert_rowid();
        conn.execute(
            "INSERT INTO item_comments (item_id, author, body, created_at)
             VALUES (?1, 'agy', 'Comment also notes soft-comment-wt.', 't')",
            params![item_id],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO jobs (name, unit_name, host, peer_id, item_id, workdir, locks_json, command, log_path, exit_file, status, started_at, last_checked_at)
             VALUES ('failed-hist', 'u-soft-hist', 'local', 'agy', ?1, '/', '[]', 'env TREE=soft-failed-job-wt bash run.sh', '/tmp/h.log', '/tmp/h.exit', 'failed', 't', 't')",
            params![item_id],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO jobs (name, unit_name, host, peer_id, workdir, locks_json, command, log_path, exit_file, status, started_at, last_checked_at)
             VALUES ('live-j', 'u-strong-live', 'local', 'agy', '/', '[]', 'env TREE=strong-live-job-wt bash run.sh', '/tmp/l.log', '/tmp/l.exit', 'running', 't', 't')",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO subagents (id, peer_id, brief, status, started_at, last_seen_at)
             VALUES ('sa-soft', 'agy', 'Mentioning soft-brief-wt in brief', 'running', 't', 't')",
            [],
        )
        .unwrap();

        let bin = t.path().join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        let probes = Probes {
            docker: fake_docker(&bin, "docker-rm-check", &[("aaaaaaaaaaaaaaaa", "c-stopped-rm", false, vec![wt_ctr.join("sub")])]),
            ..quiet()
        };

        // 1. Automated `gc --plan` protects all 6 DB/container-referenced worktrees (soft + strong;
        //    `wt_proc`'s live process is spawned in step 3 below).
        let preview = plan(&ws, &conn, "h", &["worktrees"], 24, &probes).unwrap();
        for p in [&wt_comment, &wt_failed_job, &wt_brief, &wt_item_path, &wt_live_job, &wt_ctr] {
            let c = preview.categories["worktrees"].iter().find(|c| Path::new(&c.path) == p).unwrap();
            assert!(c.live, "gc --plan must protect {}: {:?}", p.display(), c.live_reasons);
        }

        // 2. Explicit `worktree remove` WITHOUT `--force` succeeds on all 3 soft-only worktrees.
        let actor = Actor::new(&ws, "agy", None).unwrap();
        for p in [&wt_comment, &wt_failed_job, &wt_brief] {
            remove_worktree(&ws, &conn, &p.display().to_string(), false, &actor, &probes)
                .unwrap_or_else(|e| panic!("soft-only {} should not require --force: {e:#}", p.display()));
            assert!(!p.exists(), "removed soft-only worktree {}", p.display());
        }

        // 3. Explicit `worktree remove` WITHOUT `--force` STILL refuses all 4 strong-protected worktrees.
        let mut child = Command::new("sleep").arg("30").current_dir(&wt_proc).spawn().unwrap();
        std::thread::sleep(Duration::from_millis(100));
        for (p, want) in [
            (&wt_item_path, "active item"),
            (&wt_live_job, "active job"),
            (&wt_ctr, "container mount"),
            (&wt_proc, "in use by process"),
        ] {
            let err = remove_worktree(&ws, &conn, &p.display().to_string(), false, &actor, &probes).unwrap_err();
            let msg = format!("{err:#}");
            assert!(msg.contains(want), "expected refusal containing {want:?} for {}, got: {msg}", p.display());
            assert!(p.is_dir(), "strong-protected {} must not be deleted", p.display());
        }
        let _ = child.kill();
        let _ = child.wait();
    }

    #[test]
    fn test_item1362_builds_and_task_caches_archive_git_worktrees_and_repos_before_deletion() {
        use std::os::unix::fs::PermissionsExt;
        let _serial = one_at_a_time();
        let (t, ws, conn) = scratch_ws(false);
        let git_out_ok = |dir: &Path, args: &[&str]| -> String {
            let o = Command::new("git")
                .arg("-C")
                .arg(dir)
                .args(["-c", "user.name=t", "-c", "user.email=t@t"])
                .args(args)
                .output()
                .unwrap();
            assert!(o.status.success(), "git {args:?} in {}: {}", dir.display(), String::from_utf8_lossy(&o.stderr));
            String::from_utf8_lossy(&o.stdout).trim().to_string()
        };

        // Bare upstream remote + main repo pushed to `origin/dev`.
        let remote = t.path().join("upstream.git");
        std::fs::create_dir_all(&remote).unwrap();
        git(&remote, &["init", "--bare", "-q", "-b", "dev"]);
        git(&ws.repo_root, &["init", "-q", "-b", "dev"]);
        std::fs::write(ws.repo_root.join(".gitignore"), "peerswarm.state/\ntarget/\n").unwrap();
        std::fs::write(ws.repo_root.join("base.txt"), "base\n").unwrap();
        git(&ws.repo_root, &["add", ".gitignore", "base.txt"]);
        git(&ws.repo_root, &["commit", "-q", "-m", "base"]);
        git(&ws.repo_root, &["remote", "add", "origin", remote.to_str().unwrap()]);
        git(&ws.repo_root, &["push", "-q", "origin", "dev"]);
        // Mark `origin` as a real network remote (local-path remotes are tested separately below).
        git(&ws.repo_root, &["remote", "set-url", "origin", "https://example.invalid/upstream.git"]);

        // 1. Exact `caches/builds/matched1133/source` scenario: linked git worktree with 9 unpushed
        //    commits + 1 uncommitted/untracked file + Cargo target dir with CACHEDIR.TAG.
        let matched = ws.caches_dir.join("builds/matched1133");
        let matched_src = matched.join("source");
        std::fs::create_dir_all(&matched).unwrap();
        git(&ws.repo_root, &["worktree", "add", "-q", "--detach", matched_src.to_str().unwrap()]);
        for i in 1..=9 {
            std::fs::write(matched_src.join("base.txt"), format!("commit {i}\n")).unwrap();
            git(&matched_src, &["add", "base.txt"]);
            git(&matched_src, &["commit", "-q", "-m", &format!("local {i}")]);
        }
        let matched_head = git_out_ok(&matched_src, &["rev-parse", "HEAD"]);
        std::fs::write(matched_src.join("uncommitted.txt"), "keep matched1133 work\n").unwrap();
        std::fs::create_dir_all(matched.join("target-cpu-gate-kache/release")).unwrap();
        std::fs::write(matched.join("target-cpu-gate-kache/CACHEDIR.TAG"), "Signature: 8a477f597d28d172789f06886806bc55\n").unwrap();
        std::fs::write(matched.join("target-cpu-gate-kache/release/bin"), "elf").unwrap();

        // 2. Clean build worktree (HEAD on origin/dev, no dirty files) -> 0 archive files, unregistered.
        let clean_build = ws.caches_dir.join("builds/clean-build");
        let clean_src = clean_build.join("source");
        std::fs::create_dir_all(&clean_build).unwrap();
        git(&ws.repo_root, &["worktree", "add", "-q", "--detach", clean_src.to_str().unwrap()]);

        // 3. Build dir containing an unborn-HEAD repo (0 commits, 1 untracked file).
        let unborn_build = ws.caches_dir.join("builds/unborn-build");
        let unborn_repo = unborn_build.join("repo");
        std::fs::create_dir_all(&unborn_repo).unwrap();
        git(&unborn_repo, &["init", "-q"]);
        std::fs::write(unborn_repo.join("draft.txt"), "unborn draft\n").unwrap();

        // 4. `task-caches/dirty-cache`: standalone git clone with unpushed commit on `dev`, a second
        //    unpushed branch `exp`, a stash, a modified tracked file, and an untracked file.
        let dirty_cache = ws.caches_dir.join("dirty-cache");
        git(t.path(), &["clone", "-q", remote.to_str().unwrap(), dirty_cache.to_str().unwrap()]);
        git(&dirty_cache, &["remote", "set-url", "origin", "https://example.invalid/upstream.git"]);
        git(&dirty_cache, &["checkout", "-q", "-b", "exp"]);
        std::fs::write(dirty_cache.join("exp.txt"), "exp branch work\n").unwrap();
        git(&dirty_cache, &["add", "exp.txt"]);
        git(&dirty_cache, &["commit", "-q", "-m", "exp commit"]);
        let exp_head = git_out_ok(&dirty_cache, &["rev-parse", "HEAD"]);
        git(&dirty_cache, &["checkout", "-q", "dev"]);
        std::fs::write(dirty_cache.join("base.txt"), "stashed edit\n").unwrap();
        git(&dirty_cache, &["stash", "push", "-q", "-m", "wip-stash"]);
        let stash_sha = git_out_ok(&dirty_cache, &["rev-parse", "refs/stash"]);
        std::fs::write(dirty_cache.join("base.txt"), "local dev commit\n").unwrap();
        git(&dirty_cache, &["add", "base.txt"]);
        git(&dirty_cache, &["commit", "-q", "-m", "dev local"]);
        let dirty_cache_head = git_out_ok(&dirty_cache, &["rev-parse", "HEAD"]);
        std::fs::write(dirty_cache.join("base.txt"), "dirty modified\n").unwrap();
        std::fs::write(dirty_cache.join("extra.txt"), "cache untracked\n").unwrap();

        // 5. Fail-closed cases: corrupt `.git/` repo inside `builds` and symlink `.git` inside `task-caches`.
        let broken_build = ws.caches_dir.join("builds/broken-build");
        std::fs::create_dir_all(broken_build.join("source/.git/objects")).unwrap();
        std::fs::write(broken_build.join("source/.git/HEAD"), "corrupt-not-a-ref\n").unwrap();
        let sym_cache = ws.caches_dir.join("symlink-git-cache");
        std::fs::create_dir_all(sym_cache.join("repo")).unwrap();
        std::os::unix::fs::symlink(ws.repo_root.join(".git"), sym_cache.join("repo/.git")).unwrap();

        for p in [&matched, &clean_build, &unborn_build, &dirty_cache, &broken_build, &sym_cache] {
            age_tree_days(p, 5);
        }

        // Plan-time visibility + fail-closed checks.
        let preview = plan(&ws, &conn, "h", &["builds", "task-caches"], 24, &quiet()).unwrap();
        let find = |kind: &str, p: &Path| {
            let canon = p.canonicalize().unwrap();
            preview.categories[kind]
                .iter()
                .find(|c| Path::new(&c.path) == canon)
                .unwrap_or_else(|| panic!("missing {kind} candidate {}", p.display()))
        };
        let matched_c = find("builds", &matched);
        assert!(!matched_c.live, "{matched_c:?}");
        assert!(
            matched_c.notes.iter().any(|n| n.contains("contained git worktree 'source'")
                && n.contains("unpushed commits")
                && n.contains("uncommitted changes")),
            "{:?}",
            matched_c.notes
        );
        let clean_c = find("builds", &clean_build);
        assert!(!clean_c.live && clean_c.notes.iter().any(|n| n.contains("'source' (clean)")), "{clean_c:?}");
        let unborn_c = find("builds", &unborn_build);
        assert!(!unborn_c.live && unborn_c.notes.iter().any(|n| n.contains("'repo'") && n.contains("uncommitted changes")), "{unborn_c:?}");
        let dirty_c = find("task-caches", &dirty_cache);
        assert!(
            !dirty_c.live
                && dirty_c.notes.iter().any(|n| n.contains("contained git repo '.'")
                    && n.contains("unpushed commits")
                    && n.contains("uncommitted changes")),
            "{dirty_c:?}"
        );
        let broken_c = find("builds", &broken_build);
        assert!(
            broken_c.live && broken_c.live_reasons.iter().any(|r| r.contains("contained git repo 'source' check failed (fail closed)")),
            "{broken_c:?}"
        );
        let sym_c = find("task-caches", &sym_cache);
        assert!(
            sym_c.live && sym_c.live_reasons.iter().any(|r| r.contains("scan failed (fail closed)") && r.contains("symlink .git")),
            "{sym_c:?}"
        );

        let actor = Actor::new(&ws, "agy", None).unwrap();
        // Fail-closed when `gc-archive` is unwritable (on OSes enforcing mode 0500).
        let archive_dir = ws.data_dir.join("gc-archive");
        std::fs::create_dir_all(&archive_dir).unwrap();
        std::fs::set_permissions(&archive_dir, std::fs::Permissions::from_mode(0o500)).unwrap();
        if std::fs::File::create(archive_dir.join("probe")).is_err() {
            let rep_fail = apply(&ws, &conn, "h", &["builds", "task-caches"], 24, &actor, &quiet()).unwrap();
            assert!(rep_fail.removed.is_empty(), "{:?}", rep_fail.removed);
            assert!(rep_fail.failed.len() >= 2, "{:?}", rep_fail.failed);
            assert!(matched_src.is_dir() && dirty_cache.is_dir(), "unarchivable trees must stay intact");
        }
        std::fs::set_permissions(&archive_dir, std::fs::Permissions::from_mode(0o700)).unwrap();

        // Real apply archives before deletion, unregisters linked worktrees, and leaves fail-closed dirs intact.
        let rep = apply(&ws, &conn, "h", &["builds", "task-caches"], 24, &actor, &quiet()).unwrap();
        assert!(rep.failed.is_empty(), "{:?}", rep.failed);
        assert!(!matched.exists() && !clean_build.exists() && !unborn_build.exists() && !dirty_cache.exists());
        assert!(broken_build.is_dir() && sym_cache.is_dir(), "fail-closed dirs must not be removed");

        // Linked worktrees under `builds/` were cleanly unregistered from the owning repo.
        let wt_list = git_out_ok(&ws.repo_root, &["worktree", "list", "--porcelain"]);
        assert!(!wt_list.contains("matched1133") && !wt_list.contains("clean-build"), "{wt_list}");

        let rm_for = |suffix: &str| {
            rep.removed
                .iter()
                .find(|r| r.path.ends_with(suffix))
                .unwrap_or_else(|| panic!("missing removal for {suffix}: {:?}", rep.removed))
        };
        assert!(rm_for("clean-build").archive.is_empty(), "clean repo needs no archive");

        // Round-trip restore `matched1133/source`: all 9 unpushed commits + uncommitted file.
        let m_arch = &rm_for("matched1133").archive;
        let m_bundle = m_arch.iter().find(|f| f.contains("builds-matched1133--source") && f.ends_with(".bundle")).unwrap();
        let m_patch = m_arch.iter().find(|f| f.contains("builds-matched1133--source") && f.ends_with(".patch")).unwrap();
        let m_restore = t.path().join("restore-matched");
        git(t.path(), &["clone", "-q", remote.to_str().unwrap(), m_restore.to_str().unwrap()]);
        git(&m_restore, &["fetch", "-q", m_bundle, "HEAD"]);
        git(&m_restore, &["checkout", "-q", "--detach", "FETCH_HEAD"]);
        git(&m_restore, &["apply", "--binary", m_patch]);
        assert_eq!(git_out_ok(&m_restore, &["rev-parse", "HEAD"]), matched_head);
        assert_eq!(git_out_ok(&m_restore, &["rev-list", "--count", "origin/dev..HEAD"]), "9");
        assert_eq!(std::fs::read_to_string(m_restore.join("base.txt")).unwrap(), "commit 9\n");
        assert_eq!(std::fs::read_to_string(m_restore.join("uncommitted.txt")).unwrap(), "keep matched1133 work\n");

        // Round-trip restore `dirty-cache`: `dev` unpushed commit + `exp` branch + stash + dirty & untracked files.
        let d_arch = &rm_for("dirty-cache").archive;
        let d_bundle = d_arch.iter().find(|f| f.contains("task-caches-dirty-cache-") && f.ends_with(".bundle")).unwrap();
        let d_patch = d_arch.iter().find(|f| f.contains("task-caches-dirty-cache-") && f.ends_with(".patch")).unwrap();
        let d_heads = git_out_ok(&ws.repo_root, &["bundle", "list-heads", d_bundle]);
        assert!(d_heads.contains(&dirty_cache_head) && d_heads.contains(&exp_head) && d_heads.contains(&stash_sha), "{d_heads}");
        let d_restore = t.path().join("restore-dirty-cache");
        git(t.path(), &["clone", "-q", remote.to_str().unwrap(), d_restore.to_str().unwrap()]);
        git(&d_restore, &["fetch", "-q", d_bundle, "refs/heads/exp:refs/heads/exp"]);
        git(&d_restore, &["fetch", "-q", d_bundle, "HEAD"]);
        git(&d_restore, &["checkout", "-q", "--detach", "FETCH_HEAD"]);
        git(&d_restore, &["apply", "--binary", d_patch]);
        assert_eq!(git_out_ok(&d_restore, &["rev-parse", "HEAD"]), dirty_cache_head);
        assert_eq!(git_out_ok(&d_restore, &["rev-parse", "refs/heads/exp"]), exp_head);
        assert_eq!(std::fs::read_to_string(d_restore.join("base.txt")).unwrap(), "dirty modified\n");
        assert_eq!(std::fs::read_to_string(d_restore.join("extra.txt")).unwrap(), "cache untracked\n");

        // Round-trip restore `unborn-build/repo`: patch applies onto an empty git repo.
        let u_arch = &rm_for("unborn-build").archive;
        let u_patch = u_arch.iter().find(|f| f.contains("builds-unborn-build--repo") && f.ends_with(".patch")).unwrap();
        let u_restore = t.path().join("restore-unborn");
        std::fs::create_dir_all(&u_restore).unwrap();
        git(&u_restore, &["init", "-q"]);
        git(&u_restore, &["apply", "--binary", u_patch]);
        assert_eq!(std::fs::read_to_string(u_restore.join("draft.txt")).unwrap(), "unborn draft\n");
    }

    #[test]
    fn test_item1362_worktree_nested_git_clones_archived_fully_and_fail_closed() {
        let _serial = one_at_a_time();
        let (t, ws, conn) = scratch_ws(false);
        let git_out_ok = |dir: &Path, args: &[&str]| -> String {
            let o = Command::new("git")
                .arg("-C")
                .arg(dir)
                .args(["-c", "user.name=t", "-c", "user.email=t@t"])
                .args(args)
                .output()
                .unwrap();
            assert!(o.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&o.stderr));
            String::from_utf8_lossy(&o.stdout).trim().to_string()
        };

        git(&ws.repo_root, &["init", "-q", "-b", "dev"]);
        std::fs::write(ws.repo_root.join(".gitignore"), "peerswarm.state/\n").unwrap();
        git(&ws.repo_root, &["add", ".gitignore"]);
        git(&ws.repo_root, &["commit", "-q", "-m", "init"]);

        // Separate upstream remote for the nested clone.
        let nested_remote = t.path().join("nested-upstream.git");
        std::fs::create_dir_all(&nested_remote).unwrap();
        git(&nested_remote, &["init", "--bare", "-q", "-b", "main"]);
        let seed = t.path().join("nested-seed");
        git(t.path(), &["clone", "-q", nested_remote.to_str().unwrap(), seed.to_str().unwrap()]);
        std::fs::write(seed.join("lib.rs"), "pub fn v() -> u32 { 1 }\n").unwrap();
        git(&seed, &["add", "lib.rs"]);
        git(&seed, &["commit", "-q", "-m", "v1"]);
        git(&seed, &["push", "-q", "origin", "main"]);

        let tasks = ws.peers_dir.join("agy/tasks");
        let wt = make_aged_worktree(&ws.repo_root, &tasks.join("nested-host"), Some("work/agy/nested-host"), 5);
        std::fs::write(wt.join("outer.txt"), "outer unpushed\n").unwrap();
        git(&wt, &["add", "outer.txt"]);
        git(&wt, &["commit", "-q", "-m", "outer commit"]);
        std::fs::write(wt.join("outer-dirty.txt"), "outer dirty\n").unwrap();

        // Separate nested git clone inside the worktree with unpushed commits (on main AND a second
        // branch) + dirty edit + untracked file.
        let nested_clone = wt.join("vendor/my-clone");
        std::fs::create_dir_all(nested_clone.parent().unwrap()).unwrap();
        git(t.path(), &["clone", "-q", nested_remote.to_str().unwrap(), nested_clone.to_str().unwrap()]);
        git(&nested_clone, &["checkout", "-q", "-b", "nested-exp"]);
        std::fs::write(nested_clone.join("exp.rs"), "pub fn exp() {}\n").unwrap();
        git(&nested_clone, &["add", "exp.rs"]);
        git(&nested_clone, &["commit", "-q", "-m", "nested exp"]);
        let nested_exp_sha = git_out_ok(&nested_clone, &["rev-parse", "HEAD"]);
        git(&nested_clone, &["checkout", "-q", "main"]);
        std::fs::write(nested_clone.join("lib.rs"), "pub fn v() -> u32 { 2 }\n").unwrap();
        git(&nested_clone, &["add", "lib.rs"]);
        git(&nested_clone, &["commit", "-q", "-m", "nested unpushed"]);
        let nested_main_sha = git_out_ok(&nested_clone, &["rev-parse", "HEAD"]);
        std::fs::write(nested_clone.join("lib.rs"), "pub fn v() -> u32 { 3 }\n").unwrap();
        std::fs::write(nested_clone.join("notes.txt"), "nested untracked\n").unwrap();

        // Also an unborn nested git repo inside the same worktree (must not break outer `git add -A`).
        let unborn_nested = wt.join("scratch/unborn-nested");
        std::fs::create_dir_all(&unborn_nested).unwrap();
        git(&unborn_nested, &["init", "-q"]);
        std::fs::write(unborn_nested.join("todo.txt"), "unborn nested file\n").unwrap();
        age_tree_days(&wt, 5);

        // Corrupt nested git repo inside a second worktree must fail closed in both plan and `--force` remove.
        let wt_broken = make_aged_worktree(&ws.repo_root, &tasks.join("nested-broken"), Some("work/agy/nested-broken"), 5);
        std::fs::create_dir_all(wt_broken.join("sub/.git/objects")).unwrap();
        std::fs::write(wt_broken.join("sub/.git/HEAD"), "corrupt-not-a-ref\n").unwrap();
        age_tree_days(&wt_broken, 5);

        let preview = plan(&ws, &conn, "h", &["worktrees"], 24, &quiet()).unwrap();
        let host_c = preview.categories["worktrees"].iter().find(|c| Path::new(&c.path) == wt).unwrap();
        assert!(!host_c.live, "{host_c:?}");
        assert!(
            host_c.notes.iter().any(|n| n.contains("nested git repo 'vendor/my-clone'")
                && n.contains("unpushed commits")
                && n.contains("uncommitted changes")),
            "{:?}",
            host_c.notes
        );
        assert!(
            host_c.notes.iter().any(|n| n.contains("nested git repo 'scratch/unborn-nested'") && n.contains("uncommitted changes")),
            "{:?}",
            host_c.notes
        );
        let broken_c = preview.categories["worktrees"].iter().find(|c| Path::new(&c.path) == wt_broken).unwrap();
        assert!(
            broken_c.live && broken_c.live_reasons.iter().any(|r| r.contains("nested git repo 'sub' check failed (fail closed)")),
            "{broken_c:?}"
        );

        let actor = Actor::new(&ws, "agy", None).unwrap();
        // Even `--force` worktree remove fails closed when archiving a broken nested repo fails.
        assert!(remove_worktree(&ws, &conn, &wt_broken.display().to_string(), true, &actor, &quiet()).is_err());
        assert!(wt_broken.is_dir(), "worktree with unarchivable nested repo must remain on disk");

        let rep = apply(&ws, &conn, "h", &["worktrees"], 24, &actor, &quiet()).unwrap();
        assert!(rep.failed.is_empty(), "{:?}", rep.failed);
        assert!(!wt.exists() && wt_broken.is_dir());
        let rm = rep.removed.iter().find(|r| Path::new(&r.path) == wt).unwrap();

        // Verify nested clone was fully archived (bundle + patch) and restores byte-for-byte.
        let n_bundle = rm.archive.iter().find(|f| f.contains("agy-nested-host--vendor-my-clone-") && f.ends_with(".bundle")).unwrap();
        let n_patch = rm.archive.iter().find(|f| f.contains("agy-nested-host--vendor-my-clone-") && f.ends_with(".patch")).unwrap();
        let n_restore = t.path().join("restore-nested-clone");
        git(t.path(), &["clone", "-q", nested_remote.to_str().unwrap(), n_restore.to_str().unwrap()]);
        git(&n_restore, &["fetch", "-q", n_bundle, "refs/heads/nested-exp:refs/heads/nested-exp"]);
        git(&n_restore, &["fetch", "-q", n_bundle, "HEAD"]);
        git(&n_restore, &["checkout", "-q", "--detach", "FETCH_HEAD"]);
        git(&n_restore, &["apply", "--binary", n_patch]);
        assert_eq!(git_out_ok(&n_restore, &["rev-parse", "HEAD"]), nested_main_sha);
        assert_eq!(git_out_ok(&n_restore, &["rev-parse", "refs/heads/nested-exp"]), nested_exp_sha);
        assert_eq!(std::fs::read_to_string(n_restore.join("lib.rs")).unwrap(), "pub fn v() -> u32 { 3 }\n");
        assert_eq!(std::fs::read_to_string(n_restore.join("notes.txt")).unwrap(), "nested untracked\n");

        // Verify unborn nested repo was also archived and restores byte-for-byte.
        let u_patch = rm.archive.iter().find(|f| f.contains("agy-nested-host--scratch-unborn-nested-") && f.ends_with(".patch")).unwrap();
        let u_restore = t.path().join("restore-unborn-nested");
        std::fs::create_dir_all(&u_restore).unwrap();
        git(&u_restore, &["init", "-q"]);
        git(&u_restore, &["apply", "--binary", u_patch]);
        assert_eq!(std::fs::read_to_string(u_restore.join("todo.txt")).unwrap(), "unborn nested file\n");
    }

    #[test]
    fn test_item1362_review4887_nits_subagent_brief_note_and_recent_itemless_jobs() {
        let _serial = one_at_a_time();
        let (_t, ws, conn) = scratch_ws(false);
        git(&ws.repo_root, &["init", "-q", "-b", "dev"]);
        std::fs::write(ws.repo_root.join(".gitignore"), "peerswarm.state/\n").unwrap();
        git(&ws.repo_root, &["add", ".gitignore"]);
        git(&ws.repo_root, &["commit", "-q", "-m", "init"]);

        let tasks = ws.peers_dir.join("agy/tasks");
        let wt_brief = make_aged_worktree(&ws.repo_root, &tasks.join("brief-noted-wt"), None, 5);
        let wt_itemless = make_aged_worktree(&ws.repo_root, &tasks.join("itemless-wt-44561"), None, 5);
        let companion_build = ws.caches_dir.join("builds/itemless-wt-44561");
        let recent_build = ws.caches_dir.join("builds/itemless-recent-build");
        let old_build = ws.caches_dir.join("builds/itemless-old-build");
        for b in [&companion_build, &recent_build, &old_build] {
            std::fs::create_dir_all(b).unwrap();
            std::fs::write(b.join("out.bin"), "x").unwrap();
            age_tree_days(b, 5);
        }

        // Nit 1: Running subagent with `worktree_path = NULL` mentioning `brief-noted-wt` in brief.
        conn.execute(
            "INSERT INTO subagents (id, peer_id, brief, status, started_at, last_seen_at)
             VALUES ('sa-brief-note', 'agy', 'Audit brief-noted-wt before cleanup', 'running', 't', 't')",
            [],
        )
        .unwrap();

        // Nit 2: Itemless finished jobs (`item_id IS NULL`): two within 24h (deduped to newest) vs one >24h old.
        let ts_ago = |hours: i64| {
            (chrono::Utc::now() - chrono::Duration::hours(hours))
                .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
        };
        let t_2h = ts_ago(2);
        let t_1h = ts_ago(1);
        let t_26h = ts_ago(26);
        conn.execute(
            "INSERT INTO jobs (name, unit_name, host, peer_id, workdir, locks_json, command, log_path, exit_file, status, started_at, finished_at, last_checked_at)
             VALUES ('j-old-recent', 'u-il-1', 'local', 'agy', '/', '[]', 'run itemless-recent-build and itemless-wt-44561', '/tmp/1.log', '/tmp/1.exit', 'failed', ?1, ?1, ?1)",
            params![t_2h],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO jobs (name, unit_name, host, peer_id, workdir, locks_json, command, log_path, exit_file, status, started_at, finished_at, last_checked_at)
             VALUES ('j-newest-recent', 'u-il-2', 'local', 'agy', '/', '[]', 'run itemless-recent-build again', '/tmp/2.log', '/tmp/2.exit', 'succeeded', ?1, ?1, ?1)",
            params![t_1h],
        )
        .unwrap();
        let newest_recent_job = conn.last_insert_rowid();
        conn.execute(
            "INSERT INTO jobs (name, unit_name, host, peer_id, workdir, locks_json, command, log_path, exit_file, status, started_at, finished_at, last_checked_at)
             VALUES ('j-stale', 'u-il-3', 'local', 'agy', '/', '[]', 'run itemless-old-build', '/tmp/3.log', '/tmp/3.exit', 'failed', ?1, ?1, ?1)",
            params![t_26h],
        )
        .unwrap();

        let preview = plan(&ws, &conn, "h", &["worktrees", "builds"], 24, &quiet()).unwrap();
        let find = |kind: &str, p: &Path| {
            let canon = p.canonicalize().unwrap();
            preview.categories[kind].iter().find(|c| Path::new(&c.path) == canon).unwrap()
        };
        // Recent itemless job (<24h) protects in automated gc (deduped to newest); >24h does not.
        let rec_c = find("builds", &recent_build);
        assert_eq!(rec_c.live_reasons, vec![format!("referenced by recent job #{newest_recent_job}")]);
        assert!(!find("builds", &old_build).live, "itemless job >24h ago must not protect");
        assert!(find("worktrees", &wt_itemless).live);
        assert!(find("worktrees", &wt_brief).live);

        // Nit 1: explicit `worktree remove` WITHOUT `--force` succeeds and returns the subagent brief note.
        let actor = Actor::new(&ws, "agy", None).unwrap();
        let (removed, notes) = remove_worktree_with_notes(&ws, &conn, &wt_brief.display().to_string(), false, &actor, &quiet()).unwrap();
        assert_eq!(Path::new(&removed), wt_brief);
        assert!(!wt_brief.exists());
        assert!(
            notes.iter().any(|n| n.contains("still mentioned in the brief of running subagent #sa-brief-note")),
            "expected non-blocking subagent brief note, got: {notes:?}"
        );
        let row = &audit(&conn, None, 1).unwrap()[0];
        assert!(
            row["notes"].as_array().is_some_and(|a| a.iter().any(|n| n.as_str().unwrap_or("").contains("sa-brief-note"))),
            "audit row should record brief note: {row}"
        );

        // Nit 2 + Nit 3: recent itemless job is soft (`worktree remove` succeeds without `--force`),
        // while companion `caches/builds/itemless-wt-44561` stays in place because a finished job names it.
        remove_worktree(&ws, &conn, &wt_itemless.display().to_string(), false, &actor, &quiet()).unwrap();
        assert!(!wt_itemless.exists());
        assert!(companion_build.is_dir(), "companion build named by recent finished job must stay in place");
    }

    #[test]
    fn test_item1362_r2_local_remote_does_not_count_as_pushed_after_origin_deleted() {
        let _serial = one_at_a_time();
        let (t, ws, conn) = scratch_ws(false);
        let git_out_ok = |dir: &Path, args: &[&str]| -> String {
            let o = Command::new("git")
                .arg("-C")
                .arg(dir)
                .args(["-c", "user.name=t", "-c", "user.email=t@t"])
                .args(args)
                .output()
                .unwrap();
            assert!(o.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&o.stderr));
            String::from_utf8_lossy(&o.stdout).trim().to_string()
        };

        // URL classifier checks.
        for nonlocal in [
            "https://github.com/org/repo.git",
            "http://git.example.com/repo.git",
            "ssh://git@github.com/org/repo.git",
            "git://github.com/org/repo.git",
            "git@github.com:org/repo.git",
            "raptor:repos/cuteafd.git",
        ] {
            assert!(is_nonlocal_remote_url(nonlocal), "expected non-local: {nonlocal}");
        }
        for local in [
            "",
            "/home/tj/Developer/cuteafd",
            "./local-origin",
            "../local-origin.git",
            "local-origin.git",
            "file:///tmp/origin.git",
            "file:/tmp/origin.git",
            "/tmp/dir:colon/repo.git",
        ] {
            assert!(!is_nonlocal_remote_url(local), "expected local: {local}");
        }

        // Create a local origin repo, clone it twice (one with 0 extra commits, one with 1 extra commit),
        // then DELETE the local origin repo completely (exact Review #4890 Blocker scenario).
        let local_origin = t.path().join("local-origin");
        std::fs::create_dir_all(&local_origin).unwrap();
        git(&local_origin, &["init", "-q", "-b", "main"]);
        std::fs::write(local_origin.join("core.txt"), "from local origin v1\n").unwrap();
        git(&local_origin, &["add", "core.txt"]);
        git(&local_origin, &["commit", "-q", "-m", "local origin commit 1"]);
        std::fs::write(local_origin.join("core.txt"), "from local origin v2\n").unwrap();
        git(&local_origin, &["add", "core.txt"]);
        git(&local_origin, &["commit", "-q", "-m", "local origin commit 2"]);
        let origin_head = git_out_ok(&local_origin, &["rev-parse", "HEAD"]);

        let clone_no_extra = ws.caches_dir.join("builds/local-clone-same/repo");
        std::fs::create_dir_all(clone_no_extra.parent().unwrap()).unwrap();
        git(t.path(), &["clone", "-q", local_origin.to_str().unwrap(), clone_no_extra.to_str().unwrap()]);

        let clone_with_extra = ws.caches_dir.join("builds/local-clone-extra/repo");
        std::fs::create_dir_all(clone_with_extra.parent().unwrap()).unwrap();
        git(t.path(), &["clone", "-q", &format!("file://{}", local_origin.display()), clone_with_extra.to_str().unwrap()]);
        std::fs::write(clone_with_extra.join("extra.txt"), "local clone commit 3\n").unwrap();
        git(&clone_with_extra, &["add", "extra.txt"]);
        git(&clone_with_extra, &["commit", "-q", "-m", "local clone commit 3"]);
        let extra_head = git_out_ok(&clone_with_extra, &["rev-parse", "HEAD"]);

        // Delete the local origin completely before gc runs!
        std::fs::remove_dir_all(&local_origin).unwrap();
        assert!(!local_origin.exists());

        for d in [ws.caches_dir.join("builds/local-clone-same"), ws.caches_dir.join("builds/local-clone-extra")] {
            age_tree_days(&d, 5);
        }

        // Plan must report BOTH clones as having unpushed commits (local remote never counts as pushed!).
        let preview = plan(&ws, &conn, "h", &["builds"], 24, &quiet()).unwrap();
        for suffix in ["local-clone-same", "local-clone-extra"] {
            let c = preview.categories["builds"].iter().find(|c| c.path.ends_with(suffix)).unwrap_or_else(|| panic!("missing build in GC preview: {suffix}"));
            assert!(!c.live, "{c:?}");
            assert!(
                c.notes.iter().any(|n| n.contains("unpushed commits")),
                "{suffix} must report unpushed commits when remote is local: {:?}",
                c.notes
            );
        }

        // Apply creates self-contained bundles (verified via `git bundle verify`) that restore into
        // empty repos with ZERO dependence on the deleted local origin!
        let actor = Actor::new(&ws, "agy", None).unwrap();
        let rep = apply(&ws, &conn, "h", &["builds"], 24, &actor, &quiet()).unwrap();
        assert!(rep.failed.is_empty(), "{:?}", rep.failed);
        assert_eq!(rep.removed.len(), 2);

        for (suffix, want_head, want_file, want_body) in [
            ("local-clone-same", origin_head, "core.txt", "from local origin v2\n"),
            ("local-clone-extra", extra_head, "extra.txt", "local clone commit 3\n"),
        ] {
            let rm = rep.removed.iter().find(|r| r.path.ends_with(suffix)).unwrap();
            let bundle = rm.archive.iter().find(|f| f.ends_with(".bundle")).unwrap_or_else(|| panic!("no bundle for {suffix}: {:?}", rm.archive));
            let restore = t.path().join(format!("restore-{suffix}"));
            std::fs::create_dir_all(&restore).unwrap();
            git(&restore, &["init", "-q"]);
            git(&restore, &["fetch", "-q", bundle, "HEAD"]);
            git(&restore, &["checkout", "-q", "--detach", "FETCH_HEAD"]);
            assert_eq!(git_out_ok(&restore, &["rev-parse", "HEAD"]), want_head);
            assert_eq!(std::fs::read_to_string(restore.join(want_file)).unwrap(), want_body);
        }
    }

    #[test]
    fn test_item1362_r2_tmp_deep_empty_and_orphan_git_handling() {
        let _serial = one_at_a_time();
        let (t, ws, conn) = scratch_ws(false);
        let git_out_ok = |dir: &Path, args: &[&str]| -> String {
            let o = Command::new("git")
                .arg("-C")
                .arg(dir)
                .args(["-c", "user.name=t", "-c", "user.email=t@t"])
                .args(args)
                .output()
                .unwrap();
            assert!(o.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&o.stderr));
            String::from_utf8_lossy(&o.stdout).trim().to_string()
        };

        // 1. Important 1: git clone inside `tmp` (`work/scratch/*`) is planned + archived before deletion.
        let tmp_dir = ws.work_dir.join("scratch/scratch-clone");
        let tmp_repo = tmp_dir.join("repo");
        std::fs::create_dir_all(&tmp_repo).unwrap();
        git(&tmp_repo, &["init", "-q", "-b", "main"]);
        std::fs::write(tmp_repo.join("s.txt"), "scratch commit\n").unwrap();
        git(&tmp_repo, &["add", "s.txt"]);
        git(&tmp_repo, &["commit", "-q", "-m", "scratch c1"]);
        let tmp_head = git_out_ok(&tmp_repo, &["rev-parse", "HEAD"]);
        std::fs::write(tmp_repo.join("dirty.txt"), "scratch dirty\n").unwrap();
        age_tree_days(&tmp_dir, 5);

        // 2. Important 3: empty `.git` file (`uv`), missing-target `gitdir:` file (orphan worktree)
        //    with a valid sibling repo, and pytest stub `.git` file (dir with no git metadata).
        let uv_cache = ws.caches_dir.join("uv-empty-dotgit");
        std::fs::create_dir_all(uv_cache.join("pkg")).unwrap();
        std::fs::write(uv_cache.join("pkg/.git"), "").unwrap();
        std::fs::write(uv_cache.join("pkg/setup.py"), "pass\n").unwrap();
        age_tree_days(&uv_cache, 5);

        let orphan_build = ws.caches_dir.join("builds/orphan-plus-sibling");
        std::fs::create_dir_all(orphan_build.join("gone-wt")).unwrap();
        // Missing target strictly INSIDE the candidate folder counts as a disposable internal orphan.
        std::fs::write(orphan_build.join("gone-wt/.git"), "gitdir: ../internal-gone/meta\n").unwrap();
        let sibling_repo = orphan_build.join("valid-sibling");
        std::fs::create_dir_all(&sibling_repo).unwrap();
        git(&sibling_repo, &["init", "-q", "-b", "main"]);
        std::fs::write(sibling_repo.join("keep.txt"), "sibling commit\n").unwrap();
        git(&sibling_repo, &["add", "keep.txt"]);
        git(&sibling_repo, &["commit", "-q", "-m", "sib"]);
        let sib_head = git_out_ok(&sibling_repo, &["rev-parse", "HEAD"]);
        age_tree_days(&orphan_build, 5);

        let stub_build = ws.caches_dir.join("builds/pytest-stub-build");
        std::fs::create_dir_all(stub_build.join("stub-gd/modules")).unwrap();
        std::fs::write(stub_build.join("stub-gd/gitdir"), "dummy\n").unwrap();
        std::fs::create_dir_all(stub_build.join("feature")).unwrap();
        std::fs::write(stub_build.join("feature/.git"), "gitdir: ../stub-gd\n").unwrap();
        age_tree_days(&stub_build, 5);

        // 3. Important 4: git repo at depth 10 (> old depth-8 cap) is still discovered and archived.
        let deep_cache = ws.caches_dir.join("deep-cache");
        let deep_repo = deep_cache.join("d1/d2/d3/d4/d5/d6/d7/d8/d9/d10/deep-repo");
        std::fs::create_dir_all(&deep_repo).unwrap();
        git(&deep_repo, &["init", "-q", "-b", "main"]);
        std::fs::write(deep_repo.join("deep.txt"), "depth 10 work\n").unwrap();
        git(&deep_repo, &["add", "deep.txt"]);
        git(&deep_repo, &["commit", "-q", "-m", "deep c1"]);
        let deep_head = git_out_ok(&deep_repo, &["rev-parse", "HEAD"]);
        std::fs::write(deep_repo.join("deep-dirty.txt"), "depth 10 dirty\n").unwrap();
        age_tree_days(&deep_cache, 5);

        // Plan verifies all 5 are removable (none blocked forever!) with proper notes.
        let preview = plan(&ws, &conn, "h", &["tmp", "builds", "task-caches"], 24, &quiet()).unwrap();
        let find = |kind: &str, suffix: &str| {
            preview.categories[kind].iter().find(|c| c.path.ends_with(suffix)).unwrap()
        };
        assert!(!find("tmp", "scratch-clone").live && find("tmp", "scratch-clone").notes.iter().any(|n| n.contains("contained git repo 'repo'")));
        assert!(!find("task-caches", "uv-empty-dotgit").live && find("task-caches", "uv-empty-dotgit").notes.is_empty());
        let ob = find("builds", "orphan-plus-sibling");
        assert!(!ob.live && ob.notes.iter().any(|n| n.contains("orphan worktree 'gone-wt'")) && ob.notes.iter().any(|n| n.contains("'valid-sibling'")), "{ob:?}");
        let sb = find("builds", "pytest-stub-build");
        assert!(!sb.live && sb.notes.iter().any(|n| n.contains("orphan worktree 'feature'")), "{sb:?}");
        let dc = find("task-caches", "deep-cache");
        assert!(!dc.live && dc.notes.iter().any(|n| n.contains("deep-repo") && n.contains("unpushed commits")), "{dc:?}");

        let actor = Actor::new(&ws, "agy", None).unwrap();
        let rep = apply(&ws, &conn, "h", &["tmp", "builds", "task-caches"], 24, &actor, &quiet()).unwrap();
        assert!(rep.failed.is_empty(), "{:?}", rep.failed);
        assert!(!tmp_dir.exists() && !uv_cache.exists() && !orphan_build.exists() && !stub_build.exists() && !deep_cache.exists());

        // Restore tmp repo, sibling repo alongside orphan, and depth-10 repo.
        for (suffix, want_head, want_dirty) in [
            ("scratch-clone", tmp_head, Some(("dirty.txt", "scratch dirty\n"))),
            ("orphan-plus-sibling", sib_head, None),
            ("deep-cache", deep_head, Some(("deep-dirty.txt", "depth 10 dirty\n"))),
        ] {
            let rm = rep.removed.iter().find(|r| r.path.ends_with(suffix)).unwrap();
            let bundle = rm.archive.iter().find(|f| f.ends_with(".bundle")).unwrap();
            let rest = t.path().join(format!("rest-{suffix}"));
            std::fs::create_dir_all(&rest).unwrap();
            git(&rest, &["init", "-q"]);
            git(&rest, &["fetch", "-q", bundle, "HEAD"]);
            git(&rest, &["checkout", "-q", "--detach", "FETCH_HEAD"]);
            assert_eq!(git_out_ok(&rest, &["rev-parse", "HEAD"]), want_head);
            if let Some((fname, content)) = want_dirty {
                let patch = rm.archive.iter().find(|f| f.ends_with(".patch")).unwrap();
                git(&rest, &["apply", "--binary", patch]);
                assert_eq!(std::fs::read_to_string(rest.join(fname)).unwrap(), content);
            }
        }
    }

    #[test]
    fn test_item1362_r2_dirty_cap_filters_textconv_multistash_tags_ignored_and_verify() {
        let _serial = one_at_a_time();
        struct ResetCap;
        impl Drop for ResetCap {
            fn drop(&mut self) {
                GIT_ARCHIVE_MAX_DIRTY_BYTES_OVERRIDE.store(0, Ordering::SeqCst);
            }
        }
        let _reset_cap = ResetCap;
        let (t, ws, conn) = scratch_ws(false);
        let git_out_ok = |dir: &Path, args: &[&str]| -> String {
            let o = Command::new("git")
                .arg("-C")
                .arg(dir)
                .args(["-c", "user.name=t", "-c", "user.email=t@t"])
                .args(args)
                .output()
                .unwrap();
            assert!(o.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&o.stderr));
            String::from_utf8_lossy(&o.stdout).trim().to_string()
        };

        // 1. Important 2: dirty/untracked size cap keeps folder fail-closed in plan and apply.
        let huge_dir = ws.caches_dir.join("builds/huge-dirty");
        let huge_repo = huge_dir.join("repo");
        std::fs::create_dir_all(&huge_repo).unwrap();
        git(&huge_repo, &["init", "-q", "-b", "main"]);
        std::fs::write(huge_repo.join("a.txt"), "ok\n").unwrap();
        git(&huge_repo, &["add", "a.txt"]);
        git(&huge_repo, &["commit", "-q", "-m", "init"]);
        std::fs::write(huge_repo.join("big.bin"), vec![b'x'; 2048]).unwrap();
        age_tree_days(&huge_dir, 5);

        // 2. Important 5a: repo-defined `textconv` must NEVER execute and must NOT corrupt patch.
        let tc_marker = t.path().join("textconv-executed");
        let tc_dir = ws.caches_dir.join("builds/textconv-repo");
        let tc_repo = tc_dir.join("repo");
        std::fs::create_dir_all(&tc_repo).unwrap();
        git(&tc_repo, &["init", "-q", "-b", "main"]);
        std::fs::write(tc_repo.join(".gitattributes"), "*.txt diff=evilconv\n").unwrap();
        std::fs::write(tc_repo.join("data.txt"), "original\n").unwrap();
        git(&tc_repo, &["add", ".gitattributes", "data.txt"]);
        git(&tc_repo, &["commit", "-q", "-m", "init"]);
        git(&tc_repo, &["config", "diff.evilconv.textconv", &format!("sh -c 'touch {}; echo CORRUPTED'", tc_marker.display())]);
        std::fs::write(tc_repo.join("data.txt"), "real edited content\n").unwrap();
        age_tree_days(&tc_dir, 5);

        // 3. Important 5b: repo-defined `filter.*.clean` must NEVER execute and keeps folder fail-closed.
        let flt_marker = t.path().join("filter-executed");
        let flt_dir = ws.caches_dir.join("builds/filter-repo");
        let flt_repo = flt_dir.join("repo");
        std::fs::create_dir_all(&flt_repo).unwrap();
        git(&flt_repo, &["init", "-q", "-b", "main"]);
        std::fs::write(flt_repo.join(".gitattributes"), "*.txt filter=evilflt\n").unwrap();
        std::fs::write(flt_repo.join("f.txt"), "v1\n").unwrap();
        git(&flt_repo, &["add", ".gitattributes", "f.txt"]);
        git(&flt_repo, &["commit", "-q", "-m", "init"]);
        git(&flt_repo, &["config", "filter.evilflt.clean", &format!("sh -c 'touch {}; cat'", flt_marker.display())]);
        std::fs::write(flt_repo.join("f.txt"), "v2\n").unwrap();
        age_tree_days(&flt_dir, 5);

        // 4. Nits A + B + Blocker 1: 3 stacked stashes + local tag on a standalone clone with a
        //    real non-local remote (`https://example.invalid/...`) + ignored files note.
        let bare = t.path().join("remote-nits.git");
        std::fs::create_dir_all(&bare).unwrap();
        git(&bare, &["init", "--bare", "-q", "-b", "main"]);
        let nits_dir = ws.caches_dir.join("builds/stashes-tags-ignored");
        let nits_repo = nits_dir.join("repo");
        std::fs::create_dir_all(nits_repo.parent().unwrap()).unwrap();
        git(t.path(), &["clone", "-q", bare.to_str().unwrap(), nits_repo.to_str().unwrap()]);
        std::fs::write(nits_repo.join(".gitignore"), "*.ignored\n").unwrap();
        std::fs::write(nits_repo.join("work.txt"), "base\n").unwrap();
        git(&nits_repo, &["add", ".gitignore", "work.txt"]);
        git(&nits_repo, &["commit", "-q", "-m", "base"]);
        git(&nits_repo, &["push", "-q", "origin", "main"]);
        git(&nits_repo, &["remote", "set-url", "origin", "https://example.invalid/nits.git"]);
        // Off-branch local tag on a standalone clone with a network remote MUST be archived!
        let base_sha = git_out_ok(&nits_repo, &["rev-parse", "HEAD"]);
        git(&nits_repo, &["checkout", "-q", "--detach", &base_sha]);
        std::fs::write(nits_repo.join("tagged.txt"), "local tag on network-remote clone\n").unwrap();
        git(&nits_repo, &["add", "tagged.txt"]);
        git(&nits_repo, &["commit", "-q", "-m", "local tag commit"]);
        let local_tag_sha = git_out_ok(&nits_repo, &["rev-parse", "HEAD"]);
        git(&nits_repo, &["tag", "v-local-clone-tag"]);
        git(&nits_repo, &["checkout", "-q", "main"]);
        // Three stacked stashes (stash@{2} is oldest = "stash-0").
        for i in 0..3 {
            std::fs::write(nits_repo.join("work.txt"), format!("stash-{i}\n")).unwrap();
            git(&nits_repo, &["stash", "push", "-q", "-m", &format!("s{i}")]);
        }
        // Ignored file present in worktree.
        std::fs::write(nits_repo.join("artifact.ignored"), "build output\n").unwrap();
        age_tree_days(&nits_dir, 5);

        // Set low dirty cap (1024 B) so `huge-dirty` (2048 B) trips the cap without allocating 2 GiB.
        GIT_ARCHIVE_MAX_DIRTY_BYTES_OVERRIDE.store(1024, Ordering::SeqCst);

        let preview = plan(&ws, &conn, "h", &["builds"], 24, &quiet()).unwrap();
        let find = |suffix: &str| preview.categories["builds"].iter().find(|c| c.path.ends_with(suffix)).unwrap_or_else(|| panic!("missing build in GC preview: {suffix}"));

        let huge_c = find("huge-dirty");
        assert!(
            huge_c.live
                && huge_c.live_reasons.iter().any(|r| r.contains("exceed")
                    && r.contains("archive cap")
                    && r.contains("--force does not bypass archive safety")),
            "{huge_c:?}"
        );
        let flt_c = find("filter-repo");
        assert!(
            flt_c.live
                && flt_c.live_reasons.iter().any(|r| r.contains("repo config defines filter")
                    && r.contains("--force does not bypass archive safety")),
            "{flt_c:?}"
        );
        assert!(!flt_marker.exists(), "repo clean filter must NEVER run during plan");

        let nits_c = find("stashes-tags-ignored");
        assert!(
            !nits_c.live
                && nits_c.notes.iter().any(|n| n.contains("unpushed commits") && n.contains("ignored files not archived")),
            "{nits_c:?}"
        );

        let actor = Actor::new(&ws, "agy", None).unwrap();
        let rep = apply(&ws, &conn, "h", &["builds"], 24, &actor, &quiet()).unwrap();
        assert!(rep.failed.is_empty(), "{:?}", rep.failed);
        assert!(huge_dir.is_dir() && flt_dir.is_dir(), "capped and filter repos must remain intact");
        assert!(!flt_marker.exists(), "repo clean filter must NEVER run during apply");
        assert!(!tc_marker.exists(), "repo textconv must NEVER run during plan or apply");
        assert!(!tc_dir.exists() && !nits_dir.exists());

        // Verify textconv repo patch contains real uncorrupted content and restores cleanly.
        let tc_rm = rep.removed.iter().find(|r| r.path.ends_with("textconv-repo")).unwrap();
        let tc_bundle = tc_rm.archive.iter().find(|f| f.ends_with(".bundle")).unwrap();
        let tc_patch = tc_rm.archive.iter().find(|f| f.ends_with(".patch")).unwrap();
        let tc_patch_str = std::fs::read_to_string(tc_patch).unwrap();
        assert!(tc_patch_str.contains("real edited content") && !tc_patch_str.contains("CORRUPTED"), "{tc_patch_str}");
        let tc_rest = t.path().join("rest-tc");
        std::fs::create_dir_all(&tc_rest).unwrap();
        git(&tc_rest, &["init", "-q"]);
        git(&tc_rest, &["fetch", "-q", tc_bundle, "HEAD"]);
        git(&tc_rest, &["checkout", "-q", "--detach", "FETCH_HEAD"]);
        git(&tc_rest, &["apply", "--binary", tc_patch]);
        assert_eq!(std::fs::read_to_string(tc_rest.join("data.txt")).unwrap(), "real edited content\n");

        // Verify BOTH the standalone clone's local tag AND all 3 stacked stashes were archived and
        // restore cleanly.
        let nits_rm = rep.removed.iter().find(|r| r.path.ends_with("stashes-tags-ignored")).unwrap();
        let tag_bundle = nits_rm
            .archive
            .iter()
            .find(|f| f.ends_with(".bundle") && !f.ends_with(".stashes.bundle"))
            .unwrap();
        let stashes_bundle = nits_rm.archive.iter().find(|f| f.ends_with(".stashes.bundle")).unwrap();
        let nits_rest = t.path().join("rest-nits");
        git(t.path(), &["clone", "-q", bare.to_str().unwrap(), nits_rest.to_str().unwrap()]);
        git(&nits_rest, &["fetch", "-q", tag_bundle, "refs/tags/v-local-clone-tag:refs/tags/v-local-clone-tag"]);
        assert_eq!(git_out_ok(&nits_rest, &["rev-parse", "refs/tags/v-local-clone-tag"]), local_tag_sha);
        assert_eq!(git_out_ok(&nits_rest, &["show", "refs/tags/v-local-clone-tag:tagged.txt"]), "local tag on network-remote clone");
        git(&nits_rest, &["fetch", "-q", stashes_bundle, "refs/stashes/*:refs/stashes/*"]);
        assert_eq!(git_out_ok(&nits_rest, &["show", "refs/stashes/0:work.txt"]), "stash-2");
        assert_eq!(git_out_ok(&nits_rest, &["show", "refs/stashes/1:work.txt"]), "stash-1");
        assert_eq!(git_out_ok(&nits_rest, &["show", "refs/stashes/2:work.txt"]), "stash-0");

        // Nit C: `verify_git_bundle` accepts a valid bundle and rejects a corrupted/truncated bundle.
        assert!(verify_git_bundle(&nits_rest, Path::new(stashes_bundle)).is_ok());
        let bad_bundle = t.path().join("corrupt.bundle");
        std::fs::write(&bad_bundle, b"# v2 git bundle\ncorrupt-payload\n").unwrap();
        assert!(verify_git_bundle(&nits_rest, &bad_bundle).is_err());

        // Also confirm direct `archive_tree_git_repos` fails closed on the dirty-cap repo without writing archives.
        assert!(archive_tree_git_repos(&ws, &huge_dir, "builds", None, false).is_err());
    }

    #[test]
    fn test_item1362_r3_external_missing_and_unreadable_worktree_targets_fail_closed() {
        use std::os::unix::fs::PermissionsExt;
        let _serial = one_at_a_time();
        let (t, ws, conn) = scratch_ws(false);
        git(&ws.repo_root, &["init", "-q", "-b", "dev"]);
        std::fs::write(ws.repo_root.join(".gitignore"), "peerswarm.state/\n").unwrap();
        git(&ws.repo_root, &["add", ".gitignore"]);
        git(&ws.repo_root, &["commit", "-q", "-m", "init"]);

        // (a) Moved/deleted external main repo for a worktree inside `builds/` -> KEPT fail-closed!
        let moved_origin = t.path().join("moved-origin");
        std::fs::create_dir_all(&moved_origin).unwrap();
        git(&moved_origin, &["init", "-q", "-b", "main"]);
        std::fs::write(moved_origin.join("m.txt"), "base\n").unwrap();
        git(&moved_origin, &["add", "m.txt"]);
        git(&moved_origin, &["commit", "-q", "-m", "init"]);
        let moved_build = ws.caches_dir.join("builds/moved-main-build");
        let moved_wt = moved_build.join("source");
        std::fs::create_dir_all(&moved_build).unwrap();
        git(&moved_origin, &["worktree", "add", "-q", "--detach", moved_wt.to_str().unwrap()]);
        std::fs::write(moved_wt.join("unsaved.txt"), "do not lose me\n").unwrap();
        // Simulate moved/unmounted main repository!
        let moved_elsewhere = t.path().join("moved-origin-relocated");
        std::fs::rename(&moved_origin, &moved_elsewhere).unwrap();
        age_tree_days(&moved_build, 5);

        // (b) Cross-folder worktree dependency: `builds/aaa-origin/repo` owns a live external
        //     worktree at `builds/zzz-wt/source`. `aaa-origin` MUST be kept while `zzz-wt/source`
        //     exists; `zzz-wt` archives & unregisters cleanly first, and on the next pass `aaa-origin`
        //     becomes removable!
        let build_origin = ws.caches_dir.join("builds/aaa-origin");
        let origin_repo = build_origin.join("repo");
        std::fs::create_dir_all(&origin_repo).unwrap();
        git(&origin_repo, &["init", "-q", "-b", "main"]);
        std::fs::write(origin_repo.join("o.txt"), "o\n").unwrap();
        git(&origin_repo, &["add", "o.txt"]);
        git(&origin_repo, &["commit", "-q", "-m", "init"]);
        let build_dependent = ws.caches_dir.join("builds/zzz-wt");
        let dep_wt = build_dependent.join("source");
        std::fs::create_dir_all(&build_dependent).unwrap();
        git(&origin_repo, &["worktree", "add", "-q", "--detach", dep_wt.to_str().unwrap()]);
        std::fs::write(dep_wt.join("unsaved-dep.txt"), "must survive\n").unwrap();
        age_tree_days(&build_origin, 5);
        age_tree_days(&build_dependent, 5);

        // (f) Broken symlink inside candidate along path to internal target -> KEPT fail-closed!
        let sym_orphan_build = ws.caches_dir.join("builds/broken-symlink-orphan");
        std::fs::create_dir_all(sym_orphan_build.join("wt")).unwrap();
        std::os::unix::fs::symlink("/outside/nonexistent/target", sym_orphan_build.join("link")).unwrap();
        std::fs::write(sym_orphan_build.join("wt/.git"), "gitdir: ../link/meta\n").unwrap();
        age_tree_days(&sym_orphan_build, 5);

        // (c) Unreadable (`0000`) internal target strictly inside candidate -> PermissionDenied MUST
        //     fail closed (never collapsed to "no git data")!
        let unread_build = ws.caches_dir.join("builds/unreadable-internal");
        let unread_gd = unread_build.join("gd");
        std::fs::create_dir_all(unread_gd.join("objects")).unwrap();
        std::fs::write(unread_gd.join("HEAD"), "ref: refs/heads/main\n").unwrap();
        std::fs::create_dir_all(unread_build.join("wt")).unwrap();
        std::fs::write(unread_build.join("wt/.git"), "gitdir: ../gd\n").unwrap();
        age_tree_days(&unread_build, 5);
        std::fs::set_permissions(&unread_gd, std::fs::Permissions::from_mode(0o000)).unwrap();
        let enforces_0000 = std::fs::symlink_metadata(unread_gd.join("HEAD")).is_err();

        // (d) Top-level worktree whose external main repo was moved/deleted -> KEPT fail-closed in
        //     automated gc AND refused by explicit `worktree remove` without `--force`!
        let tasks = ws.peers_dir.join("agy/tasks");
        std::fs::create_dir_all(&tasks).unwrap();
        let top_moved_wt = tasks.join("top-moved-wt");
        git(&moved_elsewhere, &["worktree", "add", "-q", "--detach", top_moved_wt.to_str().unwrap()]);
        std::fs::write(top_moved_wt.join("dirty.txt"), "top unsaved\n").unwrap();
        std::fs::remove_dir_all(&moved_elsewhere).unwrap();
        age_tree_days(&top_moved_wt, 5);

        // (e) Top-level pruned worktree whose owning `.git/worktrees` dir still exists (#466):
        //     automated `gc` keeps it fail-closed, while explicit `worktree remove` still removes it.
        let top_pruned_wt = tasks.join("top-pruned-wt");
        git(&ws.repo_root, &["worktree", "add", "-q", "--detach", top_pruned_wt.to_str().unwrap()]);
        let pruned_meta = PathBuf::from(
            std::fs::read_to_string(top_pruned_wt.join(".git"))
                .unwrap()
                .trim()
                .strip_prefix("gitdir: ")
                .unwrap(),
        );
        std::fs::remove_dir_all(&pruned_meta).unwrap();
        age_tree_days(&top_pruned_wt, 5);

        let preview = plan(&ws, &conn, "h", &["builds", "worktrees"], 24, &quiet()).unwrap();
        let find = |kind: &str, suffix: &str| {
            preview.categories[kind].iter().find(|c| c.path.ends_with(suffix)).unwrap()
        };

        let moved_c = find("builds", "moved-main-build");
        assert!(
            moved_c.live && moved_c.live_reasons.iter().any(|r| r.contains("missing outside candidate")),
            "{moved_c:?}"
        );
        let origin_c = find("builds", "aaa-origin");
        assert!(
            origin_c.live && origin_c.live_reasons.iter().any(|r| r.contains("repo owns live external git worktree")),
            "{origin_c:?}"
        );
        let sym_c = find("builds", "broken-symlink-orphan");
        assert!(
            sym_c.live && sym_c.live_reasons.iter().any(|r| r.contains("traverses symlink")),
            "{sym_c:?}"
        );
        if enforces_0000 {
            let unread_c = find("builds", "unreadable-internal");
            assert!(unread_c.live, "0000 internal gitdir must fail closed: {unread_c:?}");
        }
        assert!(find("worktrees", "top-moved-wt").live, "top-level worktree with moved main repo must be live in gc");
        assert!(find("worktrees", "top-pruned-wt").live, "top-level pruned worktree must be live in automated gc");

        let actor = Actor::new(&ws, "agy", None).unwrap();
        let rep = apply(&ws, &conn, "h", &["builds", "worktrees"], 24, &actor, &quiet()).unwrap();
        assert!(rep.failed.is_empty(), "{:?}", rep.failed);

        // Pass 1: `aaa-origin` stayed alive while `zzz-wt` archived its uncommitted file & unregistered cleanly.
        assert!(moved_wt.join("unsaved.txt").is_file(), "moved-main-build must remain intact");
        assert!(build_origin.is_dir(), "aaa-origin must stay intact while zzz-wt existed");
        assert!(!build_dependent.exists(), "zzz-wt archived and removed cleanly while aaa-origin lived");
        assert!(rep.removed.iter().any(|r| r.path.ends_with("zzz-wt") && r.archive.iter().any(|f| f.ends_with(".patch"))));
        assert!(sym_orphan_build.is_dir(), "broken symlink along internal orphan path must fail closed");
        assert!(top_moved_wt.join("dirty.txt").is_file(), "top-level moved worktree must stay intact in gc");
        assert!(top_pruned_wt.is_dir(), "top-level pruned worktree must stay intact in automated gc");
        if enforces_0000 {
            assert!(unread_build.is_dir(), "unreadable internal target must stay intact");
        }

        // Pass 2: once `zzz-wt` is gone (and `aaa-origin` ages past the 24h window after git
        // pruned `aaa-origin/repo/.git/worktrees/`), `aaa-origin` archives & removes cleanly.
        age_tree_days(&build_origin, 5);
        let rep2 = apply(&ws, &conn, "h", &["builds"], 24, &actor, &quiet()).unwrap();
        assert!(rep2.failed.is_empty(), "{:?}", rep2.failed);
        assert!(!build_origin.exists(), "aaa-origin should be archived & removed after external worktree is gone");

        // Restore permissions so TempDir cleanup succeeds cleanly.
        std::fs::set_permissions(&unread_gd, std::fs::Permissions::from_mode(0o700)).unwrap();

        // Explicit `worktree remove` without `--force`: refuses `top-moved-wt` (owning repo gone),
        // allows `top-pruned-wt` (owning `.git/worktrees` still exists, preserving #466).
        let err = remove_worktree(&ws, &conn, &top_moved_wt.display().to_string(), false, &actor, &quiet()).unwrap_err();
        assert!(format!("{err:#}").contains("orphan worktree"), "{err:#}");
        assert!(top_moved_wt.join("dirty.txt").is_file());
        remove_worktree(&ws, &conn, &top_pruned_wt.display().to_string(), false, &actor, &quiet()).unwrap();
        assert!(!top_pruned_wt.exists());
    }

    #[test]
    fn test_item1362_r3_shallow_local_remote_only_branch_exact_boundary_and_local_tags() {
        let _serial = one_at_a_time();
        let (t, ws, conn) = scratch_ws(false);
        let git_out_ok = |dir: &Path, args: &[&str]| -> String {
            let o = Command::new("git")
                .arg("-C")
                .arg(dir)
                .args(["-c", "user.name=t", "-c", "user.email=t@t"])
                .args(args)
                .output()
                .unwrap();
            assert!(o.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&o.stderr));
            String::from_utf8_lossy(&o.stdout).trim().to_string()
        };

        // Origin repo with 2 commits on `main` plus a second branch `only-on-local-remote`.
        let local_orig = t.path().join("local-orig");
        std::fs::create_dir_all(&local_orig).unwrap();
        git(&local_orig, &["init", "-q", "-b", "main"]);
        std::fs::write(local_orig.join("a.txt"), "v1\n").unwrap();
        git(&local_orig, &["add", "a.txt"]);
        git(&local_orig, &["commit", "-q", "-m", "c1"]);
        std::fs::write(local_orig.join("a.txt"), "v2\n").unwrap();
        git(&local_orig, &["add", "a.txt"]);
        git(&local_orig, &["commit", "-q", "-m", "c2"]);
        let main_sha = git_out_ok(&local_orig, &["rev-parse", "HEAD"]);
        git(&local_orig, &["checkout", "-q", "-b", "only-on-local-remote"]);
        std::fs::write(local_orig.join("branch.txt"), "fetched only from local remote\n").unwrap();
        git(&local_orig, &["add", "branch.txt"]);
        git(&local_orig, &["commit", "-q", "-m", "local-remote-only branch"]);
        let remote_only_sha = git_out_ok(&local_orig, &["rev-parse", "HEAD"]);
        git(&local_orig, &["checkout", "-q", "main"]);

        // (a) Shallow clone with a rewritten local origin -> KEPT fail-closed (shallow bundle can't fetch!).
        let shallow_build = ws.caches_dir.join("builds/shallow-local");
        let shallow_repo = shallow_build.join("repo");
        std::fs::create_dir_all(shallow_repo.parent().unwrap()).unwrap();
        git(t.path(), &["clone", "-q", "--depth", "1", &format!("file://{}", local_orig.display()), shallow_repo.to_str().unwrap()]);

        // A network-looking URL does not make shallow history restorable.
        git(&shallow_repo, &["remote", "set-url", "origin", "git@alias:upstream.git"]);
        age_tree_days(&shallow_build, 5);

        // #1365: tracking refs survive URL changes, including a branch absent from HEAD.
        // Keep object mtimes independent. Archiving one clone can freshen shared
        // loose objects, correctly protecting its hardlinked siblings on recheck.
        let rewrites = [
            ("set-url", "https://example.invalid/project.git"),
            ("instead-of", "https://example.invalid/rewrite.git"),
            ("ssh-alias", "git@alias:project.git"),
        ];
        for (name, url) in rewrites {
            let build = ws.caches_dir.join("builds").join(name);
            let repo = build.join("source");
            std::fs::create_dir_all(&build).unwrap();
            if name == "instead-of" {
                let rewrite = format!("url.{}.insteadOf={url}", local_orig.display());
                git(t.path(), &["clone", "-q", "--no-hardlinks", "--config", &rewrite, url, repo.to_str().unwrap()]);
            } else {
                git(t.path(), &["clone", "-q", "--no-hardlinks", local_orig.to_str().unwrap(), repo.to_str().unwrap()]);
                git(&repo, &["remote", "set-url", "origin", url]);
            }
            age_tree_days(&build, 5);
        }

        // (b) Exact remote exclusion boundary ("a" non-local vs "a/b" local) + branch existing ONLY
        //     under local remote `refs/remotes/a/b/only-on-local-remote` (not on any local branch).
        let boundary_build = ws.caches_dir.join("builds/remote-boundary-and-local-branch");
        let boundary_repo = boundary_build.join("repo");
        std::fs::create_dir_all(boundary_repo.parent().unwrap()).unwrap();
        git(t.path(), &["clone", "-q", "--no-hardlinks", local_orig.to_str().unwrap(), boundary_repo.to_str().unwrap()]);
        git(&boundary_repo, &["remote", "rename", "origin", "a/b"]);
        git(&boundary_repo, &["config", "remote.a.url", "https://example.invalid/a.git"]);
        git(&boundary_repo, &["update-ref", "refs/remotes/a/main", &main_sha]);
        // Now `HEAD`/`main` IS on non-local remote `a`, while `refs/remotes/a/b/only-on-local-remote`
        // exists ONLY under local remote `a/b` (whose name starts with `a/`!).
        age_tree_days(&boundary_build, 5);

        // (c) Local-only repo (no network remote) with an off-branch local tag -> tag IS archived!
        let local_tag_build = ws.caches_dir.join("builds/local-tag-repo");
        let local_tag_repo = local_tag_build.join("repo");
        std::fs::create_dir_all(&local_tag_repo).unwrap();
        git(&local_tag_repo, &["init", "-q", "-b", "main"]);
        std::fs::write(local_tag_repo.join("f.txt"), "base\n").unwrap();
        git(&local_tag_repo, &["add", "f.txt"]);
        git(&local_tag_repo, &["commit", "-q", "-m", "base"]);
        let lt_base = git_out_ok(&local_tag_repo, &["rev-parse", "HEAD"]);
        git(&local_tag_repo, &["checkout", "-q", "--detach", &lt_base]);
        std::fs::write(local_tag_repo.join("tag.txt"), "local-only tagged commit\n").unwrap();
        git(&local_tag_repo, &["add", "tag.txt"]);
        git(&local_tag_repo, &["commit", "-q", "-m", "tag commit"]);
        let lt_tag_sha = git_out_ok(&local_tag_repo, &["rev-parse", "HEAD"]);
        git(&local_tag_repo, &["tag", "v-local-only"]);
        git(&local_tag_repo, &["checkout", "-q", "main"]);
        age_tree_days(&local_tag_build, 5);

        // Delete the local origin before running gc!
        let saved_main_bare = t.path().join("saved-main.git");
        git(t.path(), &["clone", "-q", "--bare", "--single-branch", "-b", "main", local_orig.to_str().unwrap(), saved_main_bare.to_str().unwrap()]);
        std::fs::remove_dir_all(&local_orig).unwrap();

        let preview = plan(&ws, &conn, "h", &["builds"], 24, &quiet()).unwrap();
        let find = |suffix: &str| preview.categories["builds"].iter().find(|c| c.path.ends_with(suffix)).unwrap_or_else(|| panic!("missing build in GC preview: {suffix}"));

        let sh_c = find("shallow-local");
        assert!(
            sh_c.live
                && sh_c.live_reasons.iter().any(|r| r.contains("shallow git repo without a trusted remote boundary")
                    && r.contains("--force does not bypass archive safety")),
            "{sh_c:?}"
        );
        let bd_c = find("remote-boundary-and-local-branch");
        assert!(
            !bd_c.live && bd_c.notes.iter().any(|n| n.contains("unpushed commits")),
            "branch only under local remote a/b must be reported as unpushed and not excluded by remote a: {bd_c:?}"
        );

        let actor = Actor::new(&ws, "agy", None).unwrap();
        let rep = apply(&ws, &conn, "h", &["builds"], 24, &actor, &quiet()).unwrap();
        assert!(rep.failed.is_empty(), "{:?}", rep.failed);
        assert!(shallow_build.is_dir(), "shallow repo without network remote must stay intact");
        assert!(!boundary_build.exists() && !local_tag_build.exists(), "{rep:#?}");

        // Restore from each bundle alone, with neither the original nor a prerequisite clone.
        for (name, _) in rewrites {
            assert!(!ws.caches_dir.join("builds").join(name).exists());
            let removed = rep.removed.iter().find(|r| r.path.ends_with(name)).unwrap();
            let bundle = removed.archive.iter().find(|f| f.ends_with(".bundle")).unwrap();
            let restore = t.path().join(format!("restore-{name}"));
            git(t.path(), &["init", "-q", restore.to_str().unwrap()]);
            git(&restore, &["fetch", "-q", bundle, "HEAD", "refs/remotes/origin/only-on-local-remote:refs/heads/recovered"]);
            assert_eq!(git_out_ok(&restore, &["rev-parse", "FETCH_HEAD"]), main_sha);
            assert_eq!(git_out_ok(&restore, &["rev-parse", "recovered"]), remote_only_sha);
        }

        // Restore `refs/remotes/a/b/only-on-local-remote` on top of a clone having only `main`.
        let bd_rm = rep.removed.iter().find(|r| r.path.ends_with("remote-boundary-and-local-branch")).unwrap();
        let bd_bundle = bd_rm.archive.iter().find(|f| f.ends_with(".bundle")).unwrap();
        let bd_rest = t.path().join("rest-boundary");
        git(t.path(), &["clone", "-q", saved_main_bare.to_str().unwrap(), bd_rest.to_str().unwrap()]);
        git(&bd_rest, &["fetch", "-q", bd_bundle, "refs/remotes/a/b/only-on-local-remote:refs/heads/recovered"]);
        assert_eq!(git_out_ok(&bd_rest, &["rev-parse", "refs/heads/recovered"]), remote_only_sha);
        assert_eq!(git_out_ok(&bd_rest, &["show", "refs/heads/recovered:branch.txt"]), "fetched only from local remote");

        // Restore local-only tag `v-local-only` into an empty repo.
        let lt_rm = rep.removed.iter().find(|r| r.path.ends_with("local-tag-repo")).unwrap();
        let lt_bundle = lt_rm.archive.iter().find(|f| f.ends_with(".bundle")).unwrap();
        let lt_rest = t.path().join("rest-local-tag");
        std::fs::create_dir_all(&lt_rest).unwrap();
        git(&lt_rest, &["init", "-q"]);
        git(&lt_rest, &["fetch", "-q", lt_bundle, "refs/tags/v-local-only:refs/tags/v-local-only"]);
        assert_eq!(git_out_ok(&lt_rest, &["rev-parse", "refs/tags/v-local-only"]), lt_tag_sha);
        assert_eq!(git_out_ok(&lt_rest, &["show", "refs/tags/v-local-only:tag.txt"]), "local-only tagged commit");
    }

    #[test]
    fn test_item1362_r4_submodule_vs_clone_tags_and_external_worktree_guard() {
        let _serial = one_at_a_time();
        let (t, ws, conn) = scratch_ws(false);
        let git_ok = |dir: &Path, args: &[&str]| -> String {
            let o = Command::new("git")
                .arg("-C")
                .arg(dir)
                .args(["-c", "user.name=t", "-c", "user.email=t@t", "-c", "protocol.file.allow=always"])
                .args(args)
                .output()
                .unwrap();
            assert!(o.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&o.stderr));
            String::from_utf8_lossy(&o.stdout).trim().to_string()
        };

        // --- Blocker 1: submodule upstream tags produce 0 bundles, while standalone clones with a
        //     network remote DO report, bundle, and restore local-only tags (e.g. duel12-fable-wip-tip).
        let sub_upstream = t.path().join("sub-upstream");
        std::fs::create_dir_all(&sub_upstream).unwrap();
        git_ok(&sub_upstream, &["init", "-q", "-b", "main"]);
        std::fs::write(sub_upstream.join("s.txt"), "v1\n").unwrap();
        git_ok(&sub_upstream, &["add", "s.txt"]);
        git_ok(&sub_upstream, &["commit", "-q", "-m", "v1"]);
        let sub_base = git_ok(&sub_upstream, &["rev-parse", "HEAD"]);
        // Off-branch upstream release tag (like transformers/xgrammar).
        git_ok(&sub_upstream, &["checkout", "-q", "--detach", &sub_base]);
        std::fs::write(sub_upstream.join("rel.txt"), "release tag\n").unwrap();
        git_ok(&sub_upstream, &["add", "rel.txt"]);
        git_ok(&sub_upstream, &["commit", "-q", "-m", "release tag"]);
        git_ok(&sub_upstream, &["tag", "v-upstream-release"]);
        git_ok(&sub_upstream, &["checkout", "-q", "main"]);

        // Superproject with submodule `third_party/sub`, both backed by network remote URLs.
        let super_bare = t.path().join("super.git");
        std::fs::create_dir_all(&super_bare).unwrap();
        git_ok(&super_bare, &["init", "--bare", "-q", "-b", "dev"]);
        git_ok(&ws.repo_root, &["init", "-q", "-b", "dev"]);
        std::fs::write(ws.repo_root.join(".gitignore"), "peerswarm.state/\n").unwrap();
        git_ok(&ws.repo_root, &["submodule", "add", "-q", sub_upstream.to_str().unwrap(), "third_party/sub"]);
        git_ok(&ws.repo_root, &["add", ".gitignore"]);
        git_ok(&ws.repo_root, &["commit", "-q", "-m", "add sub"]);
        git_ok(&ws.repo_root, &["remote", "add", "origin", super_bare.to_str().unwrap()]);
        git_ok(&ws.repo_root, &["push", "-q", "origin", "dev"]);
        git_ok(&ws.repo_root, &["remote", "set-url", "origin", "https://example.invalid/super.git"]);

        // Linked worktree with initialized submodule containing the upstream tag.
        let sub_wt = ws.peers_dir.join("agy/tasks/wt-with-sub-tag");
        std::fs::create_dir_all(sub_wt.parent().unwrap()).unwrap();
        git_ok(&ws.repo_root, &["worktree", "add", "-q", "--detach", sub_wt.to_str().unwrap()]);
        git_ok(&sub_wt, &["submodule", "update", "--init", "-q"]);
        let wt_sub = sub_wt.join("third_party/sub");
        git_ok(&wt_sub, &["fetch", "-q", "--tags", sub_upstream.to_str().unwrap()]);
        git_ok(&wt_sub, &["remote", "set-url", "origin", "https://example.invalid/sub.git"]);
        age_tree_days(&sub_wt, 5);

        // Standalone clone with GitHub remote URL + off-branch local tag on an unpushed commit.
        let clone_tag_build = ws.caches_dir.join("builds/clone-with-local-tag");
        let clone_tag_repo = clone_tag_build.join("source");
        std::fs::create_dir_all(clone_tag_repo.parent().unwrap()).unwrap();
        git_ok(t.path(), &["clone", "-q", super_bare.to_str().unwrap(), clone_tag_repo.to_str().unwrap()]);
        git_ok(&clone_tag_repo, &["remote", "set-url", "origin", "https://github.com/org/repo.git"]);
        let clone_base = git_ok(&clone_tag_repo, &["rev-parse", "HEAD"]);
        git_ok(&clone_tag_repo, &["checkout", "-q", "--detach", &clone_base]);
        std::fs::write(clone_tag_repo.join("wip.txt"), "local tagged wip commits\n").unwrap();
        git_ok(&clone_tag_repo, &["add", "wip.txt"]);
        git_ok(&clone_tag_repo, &["commit", "-q", "-m", "local tagged wip"]);
        let wip_tag_sha = git_ok(&clone_tag_repo, &["rev-parse", "HEAD"]);
        git_ok(&clone_tag_repo, &["tag", "duel12-fable-wip-tip"]);
        git_ok(&clone_tag_repo, &["checkout", "-q", "dev"]);
        age_tree_days(&clone_tag_build, 5);

        // --- Blocker 2: clone owning a live external detached-HEAD worktree with its own commit ---
        let ext_owner_build = ws.caches_dir.join("builds/clone-with-ext-wt");
        let ext_owner_repo = ext_owner_build.join("repo");
        std::fs::create_dir_all(&ext_owner_repo).unwrap();
        git_ok(&ext_owner_repo, &["init", "-q", "-b", "main"]);
        std::fs::write(ext_owner_repo.join("a.txt"), "base\n").unwrap();
        git_ok(&ext_owner_repo, &["add", "a.txt"]);
        git_ok(&ext_owner_repo, &["commit", "-q", "-m", "base"]);
        let external_wt = t.path().join("external-detached-wt");
        git_ok(&ext_owner_repo, &["worktree", "add", "-q", "--detach", external_wt.to_str().unwrap()]);
        std::fs::write(external_wt.join("detached.txt"), "detached commit only in owner\n").unwrap();
        git_ok(&external_wt, &["add", "detached.txt"]);
        git_ok(&external_wt, &["commit", "-q", "-m", "detached commit"]);
        let detached_sha = git_ok(&external_wt, &["rev-parse", "HEAD"]);
        age_tree_days(&ext_owner_build, 5);

        let preview = plan(&ws, &conn, "h", &["worktrees", "builds"], 24, &quiet()).unwrap();
        let find = |kind: &str, suffix: &str| {
            preview.categories[kind].iter().find(|c| c.path.ends_with(suffix)).unwrap()
        };

        // Submodule upstream tag must NOT report unpushed commits.
        let sub_wt_c = find("worktrees", "wt-with-sub-tag");
        assert!(!sub_wt_c.live && !sub_wt_c.notes.iter().any(|n| n.contains("third_party/sub") && n.contains("unpushed")), "{sub_wt_c:?}");

        // Standalone clone with network remote + local tag MUST report unpushed commits.
        let clone_tag_c = find("builds", "clone-with-local-tag");
        assert!(!clone_tag_c.live && clone_tag_c.notes.iter().any(|n| n.contains("unpushed commits")), "{clone_tag_c:?}");

        // Clone owning live external worktree MUST be kept fail-closed!
        let ext_c = find("builds", "clone-with-ext-wt");
        assert!(
            ext_c.live
                && ext_c.live_reasons.iter().any(|r| r.contains("repo owns live external git worktree")
                    && r.contains("external-detached-wt")),
            "{ext_c:?}"
        );

        let actor = Actor::new(&ws, "agy", None).unwrap();
        let rep = apply(&ws, &conn, "h", &["worktrees", "builds"], 24, &actor, &quiet()).unwrap();
        assert!(rep.failed.is_empty(), "{:?}", rep.failed);
        assert!(!sub_wt.exists() && !clone_tag_build.exists());
        assert!(ext_owner_build.is_dir(), "clone owning live external worktree must stay intact");
        assert_eq!(git_ok(&external_wt, &["rev-parse", "HEAD"]), detached_sha);

        // Submodule worktree produced 0 archive bundles!
        let sub_rm = rep.removed.iter().find(|r| r.path.ends_with("wt-with-sub-tag")).unwrap();
        assert!(sub_rm.archive.is_empty(), "submodule upstream tag must produce 0 bundles: {:?}", sub_rm.archive);

        // Standalone clone local tag bundled and restores cleanly on top of upstream!
        let ct_rm = rep.removed.iter().find(|r| r.path.ends_with("clone-with-local-tag")).unwrap();
        let ct_bundle = ct_rm.archive.iter().find(|f| f.ends_with(".bundle")).unwrap();
        let ct_rest = t.path().join("rest-clone-tag");
        git_ok(t.path(), &["clone", "-q", super_bare.to_str().unwrap(), ct_rest.to_str().unwrap()]);
        git_ok(&ct_rest, &["fetch", "-q", ct_bundle, "refs/tags/duel12-fable-wip-tip:refs/tags/duel12-fable-wip-tip"]);
        assert_eq!(git_ok(&ct_rest, &["rev-parse", "refs/tags/duel12-fable-wip-tip"]), wip_tag_sha);
        assert_eq!(git_ok(&ct_rest, &["show", "refs/tags/duel12-fable-wip-tip:wip.txt"]), "local tagged wip commits");

        // Once the external worktree is removed, `clone-with-ext-wt` becomes removable and archives cleanly.
        std::fs::remove_dir_all(&external_wt).unwrap();
        let rep2 = apply(&ws, &conn, "h", &["builds"], 24, &actor, &quiet()).unwrap();
        assert!(rep2.failed.is_empty(), "{:?}", rep2.failed);
        assert!(!ext_owner_build.exists(), "clone should be removable once external worktree is gone");
    }

    #[test]
    fn test_item1683_exited_and_dead_docker_ghost_containers_do_not_wedge_gc_or_worktree_remove() {
        let _serial = one_at_a_time();
        let (t, ws, conn) = scratch_ws(false);
        git(&ws.repo_root, &["init", "-q", "-b", "dev"]);
        std::fs::write(ws.repo_root.join(".gitignore"), "peerswarm.state/\n").unwrap();
        git(&ws.repo_root, &["add", ".gitignore"]);
        git(&ws.repo_root, &["commit", "-q", "-m", "init"]);

        let agy_tasks = ws.peers_dir.join("agy/tasks");
        let wt_live = make_aged_worktree(&ws.repo_root, &agy_tasks.join("wt-live-1683"), None, 10);
        let wt_stopped = make_aged_worktree(&ws.repo_root, &agy_tasks.join("wt-stopped-1683"), None, 10);
        let wt_free = make_aged_worktree(&ws.repo_root, &agy_tasks.join("wt-free-1683"), None, 10);

        let make_old = |base: &Path, name: &str| {
            let d = base.join(name);
            std::fs::create_dir_all(&d).unwrap();
            std::fs::write(d.join("f"), "old").unwrap();
            age_tree_days(&d, 10);
            d.canonicalize().unwrap()
        };
        let build_free = make_old(&ws.caches_dir.join("builds"), "build-free-1683");
        let tmp_a = make_old(&ws.work_dir.join("scratch"), "tmp-a-1683");
        let tmp_b = make_old(&ws.work_dir.join("scratch"), "tmp-b-1683");
        let tmp_c = make_old(&ws.work_dir.join("scratch"), "tmp-c-1683");

        let bin = t.path().join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        let inspect_calls = t.path().join("inspect.calls");
        let ps_calls = t.path().join("ps.calls");

        let cid_live = "1111111111111111111111111111111111111111111111111111111111111111";
        let cid_stopped = "2222222222222222222222222222222222222222222222222222222222222222";
        let cid_ghost_exited = "3eb29170e1821328b2c315f2f84ac1ebf6561e63ec16719a2d1cdec41e11764e";
        let cid_ghost_dead = "4444444444444444444444444444444444444444444444444444444444444444";

        let live_obj = serde_json::json!({
            "Id": cid_live,
            "Name": "/c-live-1683",
            "State": {"Status": "running", "Running": true},
            "Mounts": [{"Type": "bind", "Source": wt_live.display().to_string(), "Destination": "/work"}],
        })
        .to_string();
        let stopped_obj = serde_json::json!({
            "Id": cid_stopped,
            "Name": "/c-stopped-1683",
            "State": {"Status": "exited", "Running": false},
            "Mounts": [{"Type": "bind", "Source": wt_stopped.display().to_string(), "Destination": "/work"}],
        })
        .to_string();
        let live_json = bin.join("live.json");
        let stopped_json = bin.join("stopped.json");
        std::fs::write(&live_json, &live_obj).unwrap();
        std::fs::write(&stopped_json, &stopped_obj).unwrap();

        // Mimic real Docker CLI: on mixed batches with a missing ID, print partial JSON to stdout
        // AND error message(s) to stderr, exiting 1.
        let ghost_docker = fake(
            &bin,
            "docker-ghost-1683",
            &format!(
                r#"case "$1" in
  ps)
    echo 1 >> '{ps_calls}'
    printf '%s running\n%s exited\n%s exited\n%s dead\n' '{cid_live}' '{cid_stopped}' '{cid_ghost_exited}' '{cid_ghost_dead}'
    ;;
  inspect)
    echo "$*" >> '{ins_calls}'
    shift
    rc=0
    first=1
    printf '['
    for id in "$@"; do
      case "$id" in
        '{cid_live}')
          [ "$first" = 0 ] && printf ','
          cat '{live_json}'
          first=0
          ;;
        '{cid_stopped}')
          [ "$first" = 0 ] && printf ','
          cat '{stopped_json}'
          first=0
          ;;
        '{cid_ghost_exited}')
          printf 'error: no such object: %s\n' "$id" >&2
          rc=1
          ;;
        '{cid_ghost_dead}')
          printf 'Error response from daemon: No such container: %s\n' "$id" >&2
          rc=1
          ;;
        *)
          printf 'error: no such object: %s\n' "$id" >&2
          rc=1
          ;;
      esac
    done
    printf ']\n'
    exit "$rc"
    ;;
esac"#,
                ps_calls = ps_calls.display(),
                ins_calls = inspect_calls.display(),
                live_json = live_json.display(),
                stopped_json = stopped_json.display(),
            ),
        );
        let probes = Probes { docker: ghost_docker, ..quiet() };

        // 1. Plan: mounted live + stopped worktrees remain protected; unrelated worktree & build are clean candidates!
        let preview = plan(&ws, &conn, "h", &["worktrees", "builds", "tmp"], 24, &probes).unwrap();
        let find = |kind: &str, p: &Path| {
            preview.categories[kind]
                .iter()
                .find(|c| Path::new(&c.path) == p)
                .unwrap_or_else(|| panic!("missing {kind} {}", p.display()))
        };
        let c_live = find("worktrees", &wt_live);
        assert!(
            c_live.live && c_live.live_reasons.iter().any(|r| r.contains("c-live-1683")),
            "c-live mount must stay protected: {:?}",
            c_live.live_reasons
        );
        let c_stopped = find("worktrees", &wt_stopped);
        assert!(
            c_stopped.live && c_stopped.live_reasons.iter().any(|r| r.contains("c-stopped-1683")),
            "c-stopped mount must stay protected: {:?}",
            c_stopped.live_reasons
        );
        let c_free = find("worktrees", &wt_free);
        assert!(
            !c_free.live && c_free.live_reasons.is_empty(),
            "exited/dead ghost must not block unrelated worktree: {:?}",
            c_free.live_reasons
        );
        let c_build = find("builds", &build_free);
        assert!(
            !c_build.live && c_build.live_reasons.is_empty(),
            "exited/dead ghost must not block unrelated build: {:?}",
            c_build.live_reasons
        );

        // 2. Explicit `worktree remove` succeeds on unrelated worktree and refuses live-mounted worktree for its mount.
        let actor = Actor::new(&ws, "agy", None).unwrap();
        let err_live = remove_worktree(&ws, &conn, &wt_live.display().to_string(), false, &actor, &probes).unwrap_err();
        let err_live_s = format!("{err_live:#}");
        assert!(
            err_live_s.contains("c-live-1683") && !err_live_s.contains("fail closed"),
            "live worktree should be refused for container mount, not fail-closed: {err_live_s}"
        );
        remove_worktree(&ws, &conn, &wt_free.display().to_string(), false, &actor, &probes).unwrap();
        assert!(!wt_free.exists(), "unrelated worktree should be removed cleanly despite exited/dead ghost");

        // 3. `plan_then_apply` caches `docker_snapshot = Some(rows)` across multiple candidates when
        // the exited ghost persists unchanged in `docker ps -a`, so `docker inspect` is NOT re-run per item!
        let _ = std::fs::remove_file(&inspect_calls);
        let _ = std::fs::remove_file(&ps_calls);
        let plan_file = t.path().join("plan1683.json");
        let rep = plan_then_apply(&ws, &conn, "h", &["builds", "tmp"], 24, &actor, &probes, &plan_file).unwrap();
        assert!(rep.failed.is_empty(), "{:?}", rep.failed);
        assert_eq!(rep.removed.len(), 4, "expected build + 3 tmp dirs removed; skipped={:?}", rep.skipped);
        assert!(!build_free.exists() && !tmp_a.exists() && !tmp_b.exists() && !tmp_c.exists());
        let ps_count = std::fs::read_to_string(&ps_calls).unwrap().lines().count();
        let ins_lines: Vec<String> = std::fs::read_to_string(&inspect_calls)
            .unwrap()
            .lines()
            .map(str::to_string)
            .collect();
        assert_eq!(ps_count, 5, "expected 1 initial + 4 per-item docker ps checks");
        // Initial load bisects 4 items `[live, stopped, ghost_exited, ghost_dead]`:
        // 1 batch(4) + 1 half([live, stopped] OK!) + 1 half([ghost_exited, ghost_dead]) + 2 leaves = 5 calls total,
        // and ZERO additional inspect calls during the 4 per-item refreshes!
        assert_eq!(
            ins_lines.len(),
            5,
            "unchanged snapshot with persistent exited/dead ghosts must not re-run inspect per item: {ins_lines:?}"
        );

        // 4. Solo exited ghost and solo dead ghost succeed cleanly in a single `docker inspect` call.
        for state in ["exited", "dead"] {
            let solo_calls = t.path().join(format!("solo-{state}.calls"));
            let solo_docker = fake(
                &bin,
                &format!("docker-solo-{state}"),
                &format!(
                    "case \"$1\" in\n\
                       ps) echo '{cid_ghost_exited} {state}';;\n\
                       inspect) echo 1 >> '{calls}'; echo 'error: no such object: {cid_ghost_exited}' >&2; exit 1;;\n\
                     esac",
                    calls = solo_calls.display(),
                ),
            );
            let (st, snap) = live_docker_containers(&solo_docker);
            match st {
                DockerMountState::Containers(cs) => assert!(cs.is_empty()),
                DockerMountState::Unavailable(e) => panic!("solo {state} ghost should be tolerated, got: {e}"),
            }
            assert!(snap.is_some(), "solo {state} ghost must still cache docker_snapshot");
            assert_eq!(
                std::fs::read_to_string(&solo_calls).unwrap().lines().count(),
                1,
                "solo {state} ghost must not re-run docker inspect a second time"
            );
        }

        // 5. Large snapshot (63 healthy + 1 exited ghost) preserves all 63 healthy containers in O(log N) inspect calls.
        let large_calls = t.path().join("large.calls");
        let large_ps = t.path().join("large.ps");
        let mut ps_buf = String::new();
        for i in 0..63 {
            ps_buf.push_str(&format!("{i:064x} running\n"));
        }
        ps_buf.push_str(&format!("{cid_ghost_exited} exited\n"));
        std::fs::write(&large_ps, &ps_buf).unwrap();
        let large_docker = fake(
            &bin,
            "docker-large-1683",
            &format!(
                r#"case "$1" in
  ps) cat '{large_ps}' ;;
  inspect)
    echo 1 >> '{large_calls}'
    shift
    rc=0
    first=1
    printf '['
    for id in "$@"; do
      if [ "$id" = '{cid_ghost_exited}' ]; then
        printf 'error: no such object: %s\n' "$id" >&2
        rc=1
      else
        [ "$first" = 0 ] && printf ','
        printf '{{"Id":"%s","Name":"/c-%s","State":{{"Status":"running","Running":true}},"Mounts":[]}}' "$id" "$id"
        first=0
      fi
    done
    printf ']\n'
    exit "$rc"
    ;;
esac"#,
                large_ps = large_ps.display(),
                large_calls = large_calls.display(),
            ),
        );
        let (st_large, snap_large) = live_docker_containers(&large_docker);
        match st_large {
            DockerMountState::Containers(cs) => assert_eq!(cs.len(), 63, "all 63 healthy containers must be preserved"),
            DockerMountState::Unavailable(e) => panic!("large snapshot with 1 exited ghost failed closed: {e}"),
        }
        assert!(snap_large.is_some());
        let large_n = std::fs::read_to_string(&large_calls).unwrap().lines().count();
        assert!(
            large_n <= 15,
            "bisect fallback over 64 containers with 1 ghost should be O(log N) <= 15 calls, got {large_n}"
        );
    }

    #[test]
    fn test_item1683_docker_inspect_missing_object_and_errors_still_fail_closed() {
        let _serial = one_at_a_time();
        let (t, ws, conn) = scratch_ws(false);
        git(&ws.repo_root, &["init", "-q", "-b", "dev"]);
        std::fs::write(ws.repo_root.join(".gitignore"), "peerswarm.state/\n").unwrap();
        git(&ws.repo_root, &["add", ".gitignore"]);
        git(&ws.repo_root, &["commit", "-q", "-m", "init"]);

        let wt_free = make_aged_worktree(&ws.repo_root, &ws.peers_dir.join("agy/tasks/wt-fc-1683"), None, 10);
        let bin = t.path().join("bin");
        std::fs::create_dir_all(&bin).unwrap();

        let assert_fail_closed = |label: &str, docker: String, extra_needle: Option<&str>| {
            let probes = Probes { docker, ..quiet() };
            let preview = plan(&ws, &conn, "h", &["worktrees"], 24, &probes).unwrap();
            let c = preview.categories["worktrees"]
                .iter()
                .find(|c| Path::new(&c.path) == wt_free)
                .unwrap();
            assert!(
                c.live && c.live_reasons.iter().any(|r| r.contains("container check failed (fail closed)")),
                "{label}: expected fail-closed container check, got: {:?}",
                c.live_reasons
            );
            if let Some(needle) = extra_needle {
                assert!(
                    c.live_reasons.iter().any(|r| r.contains(needle)),
                    "{label}: expected reason containing {needle:?}, got: {:?}",
                    c.live_reasons
                );
            }
        };

        // 1. ANY non-exited / non-dead state returning `no such object` MUST fail closed —
        // both solo AND alongside a genuine exited ghost (which forces bisect fallback).
        for (tag, state) in [
            ("running", "running"),
            ("paused", "paused"),
            ("restarting", "restarting"),
            ("created", "created"),
            ("removing", "removing"),
            ("empty", ""),
            ("unknown", "bogus"),
        ] {
            let ps_line = if state.is_empty() {
                "cccc".to_string()
            } else {
                format!("cccc {state}")
            };
            let solo = fake(
                &bin,
                &format!("dk-solo-nonexited-{tag}"),
                &format!(
                    "case \"$1\" in ps) echo '{ps_line}';; inspect) echo 'error: no such object: cccc' >&2; exit 1;; esac"
                ),
            );
            assert_fail_closed(&format!("solo-{tag}"), solo, Some("no such object"));

            let mixed = fake(
                &bin,
                &format!("dk-mixed-nonexited-{tag}"),
                &format!(
                    r#"case "$1" in
  ps) printf '%s\n%s\n' '{ps_line}' 'dddd exited' ;;
  inspect)
    shift
    rc=0
    printf '[]\n'
    for id in "$@"; do
      echo "error: no such object: $id" >&2
      rc=1
    done
    exit "$rc"
    ;;
esac"#
                ),
            );
            assert_fail_closed(&format!("mixed-{tag}"), mixed, Some("no such object"));
        }

        // 2. Duplicate ID in `docker ps` with conflicting states (`exited` + `running`) MUST fail closed.
        let dup_state = fake(
            &bin,
            "dk-dup-state",
            "case \"$1\" in ps) printf 'dup1 exited\\ndup1 running\\n';; inspect) echo 'error: no such object: dup1' >&2; exit 1;; esac",
        );
        assert_fail_closed("dup-exited-and-running", dup_state, Some("no such object"));

        // 3. Exited/dead container returning a non-missing error MUST fail closed (solo AND mixed with an exited ghost).
        for (tag, err_cmd) in [
            ("perm-denied", "echo 'permission denied while trying to connect to the Docker daemon socket' >&2; exit 1"),
            ("daemon-down", "echo 'Cannot connect to the Docker daemon at unix:///var/run/docker.sock' >&2; exit 1"),
            ("empty-stderr", "exit 1"),
            ("sigkill", "kill -9 $$"),
        ] {
            let solo_err = fake(
                &bin,
                &format!("dk-exited-err-{tag}"),
                &format!("case \"$1\" in ps) echo 'eeee exited';; inspect) {err_cmd};; esac"),
            );
            assert_fail_closed(&format!("exited-solo-{tag}"), solo_err, None);

            // Mixed batch: `ghost1` is missing (`no such object`) while `bad2` hits the non-missing error.
            let mixed_err = fake(
                &bin,
                &format!("dk-mixed-err-{tag}"),
                &format!(
                    r#"case "$1" in
  ps) printf 'ghost1 exited\nbad2 exited\n' ;;
  inspect)
    shift
    has_ghost=0
    has_bad=0
    for id in "$@"; do
      [ "$id" = ghost1 ] && has_ghost=1
      [ "$id" = bad2 ] && has_bad=1
    done
    [ "$has_ghost" = 1 ] && echo 'error: no such object: ghost1' >&2
    if [ "$has_bad" = 1 ]; then
      {err_cmd}
    fi
    exit 1
    ;;
esac"#
                ),
            );
            assert_fail_closed(&format!("exited-mixed-{tag}"), mixed_err, None);
        }

        // 4. Malformed JSON on a healthy container during fallback MUST fail closed.
        let bad_json_fallback = fake(
            &bin,
            "dk-bad-json-fallback",
            r#"case "$1" in
  ps) printf 'c-live running\nc-ghost exited\n' ;;
  inspect)
    shift
    if [ "$#" -gt 1 ]; then
      echo 'error: no such object: c-ghost' >&2
      exit 1
    fi
    case "$1" in
      c-live) echo '/not/json'; exit 0 ;;
      c-ghost) echo 'error: no such object: c-ghost' >&2; exit 1 ;;
    esac
    ;;
esac"#,
        );
        assert_fail_closed("malformed-json-fallback", bad_json_fallback, Some("docker inspect output unreadable"));

        // 5. Docker binary vanishing between `ps` and `inspect` (`Ok(None)`) MUST fail closed.
        let vanished = inspect_docker_containers(
            "/nonexistent/docker-binary-1683",
            &[("aaaa".to_string(), "exited".to_string())],
        );
        match vanished {
            DockerMountState::Unavailable(e) => {
                assert!(e.contains("binary not found during inspect"), "unexpected msg: {e}");
            }
            DockerMountState::Containers(_) => panic!("missing docker binary during inspect must fail closed"),
        }

        // 6. Direct parser edge-case checks on `is_docker_missing_object_error`.
        assert!(is_docker_missing_object_error("docker", "docker exited Some(1): error: no such object: 3eb29170"));
        assert!(is_docker_missing_object_error("docker", "docker exited Some(1): Error: No such container: aaaa"));
        assert!(!is_docker_missing_object_error(
            "/tmp/no such object/docker",
            "/tmp/no such object/docker exited Some(1): permission denied"
        ));
        assert!(!is_docker_missing_object_error("docker", "docker exited None: error: no such object: aaaa"));
        assert!(!is_docker_missing_object_error("docker", "docker: no such object"));
    }
}
