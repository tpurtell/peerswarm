use crate::config::Workspace;
use crate::proc_util::pids_using_path;
use crate::state::{list_worktrees, WorktreeStatus};
use anyhow::{bail, Result};
use rusqlite::Connection;
use serde::Serialize;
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

#[derive(Debug, Clone, Default)]
pub struct GcOptions {
    pub apply: bool,
    pub clean_targets: bool,
    pub clean_merged_worktrees: bool,
    pub stale_builds_days: Option<u64>,
    pub include_remotes: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct GcAction {
    pub kind: String,
    pub target: String,
    pub bytes: u64,
    pub applied: bool,
    pub skipped_reason: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct GcReport {
    pub dry_run: bool,
    pub actions: Vec<GcAction>,
    pub total_reclaimable_bytes: u64,
    pub total_reclaimed_bytes: u64,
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

/// Safe-stop (Item #57 / Review #157 / Review #167): refuse ALL destructive `gc --apply` paths
/// (local and remote targets, merged worktrees, and stale builds) BEFORE opening `peerswarm.db`,
/// touching the filesystem, querying Docker, or invoking SSH, until the fail-closed tracked-GC
/// redesign lands.
pub fn check_apply_refusal(opts: &GcOptions) -> Result<()> {
    if !opts.apply {
        return Ok(());
    }
    let mut requested = Vec::new();
    if opts.clean_targets {
        requested.push("--targets");
    }
    if opts.clean_merged_worktrees {
        requested.push("--merged-worktrees");
    }
    if opts.stale_builds_days.is_some() {
        requested.push("--stale-builds-days");
    }
    if opts.include_remotes {
        requested.push("--remotes");
    }
    let scope = if requested.is_empty() {
        "default GC scope".to_string()
    } else {
        requested.join(" ")
    };
    bail!(
        "refusing `peerswarm gc --apply` ({scope}): destructive local and remote GC is disabled \
         pending the fail-closed tracked-GC redesign (Item #57 / Review #157). \
         No files were deleted, no database was opened by this check, and no Docker or SSH commands were executed. \
         Re-run without `--apply` for a read-only dry-run candidate preview."
    );
}

pub fn run_gc(ws: &Workspace, conn: &Connection, opts: &GcOptions) -> Result<GcReport> {
    check_apply_refusal(opts)?;

    let mut actions = Vec::new();
    let needs_local_checks =
        opts.clean_targets || opts.clean_merged_worktrees || opts.stale_builds_days.is_some();
    let docker_mounts = if needs_local_checks {
        live_docker_bind_sources()
    } else {
        DockerMountState::Mounts(Vec::new())
    };

    // Active work items referencing worktree paths (and any subdirectories beneath them) must
    // never be candidates for deletion.
    let mut active_item_paths: Vec<PathBuf> = Vec::new();
    if let Ok(mut stmt) = conn.prepare(
        "SELECT worktree_path FROM items WHERE worktree_path IS NOT NULL AND status NOT IN ('done', 'cancelled')",
    ) {
        if let Ok(rows) = stmt.query_map([], |r| r.get::<_, String>(0)) {
            for p in rows.flatten() {
                let pb = PathBuf::from(&p);
                let canon = pb.canonicalize().unwrap_or(pb);
                active_item_paths.push(canon);
            }
        }
    }

    // 1. List-only preview of Rust target directories (inside peerswarm.state/ and configured extra roots)
    if opts.clean_targets {
        let mut roots = vec![ws.state_dir.clone()];
        for extra in &ws.config.worktrees.extra_roots {
            roots.push(expand_path(&ws.repo_root, extra));
        }
        for entry in find_rust_target_dirs(&roots) {
            let path = PathBuf::from(&entry.path);
            let skipped_reason = safety_block_reason(&path, &docker_mounts, &active_item_paths);
            actions.push(GcAction {
                kind: "rust_target".to_string(),
                target: entry.path,
                bytes: entry.bytes,
                applied: false,
                skipped_reason,
            });
        }
    }

    // 2. List-only preview of merged task worktrees (never includes main repo root or peers/<id>/main)
    if opts.clean_merged_worktrees {
        let protected_mains: HashSet<PathBuf> = ws
            .config
            .peers
            .keys()
            .map(|id| ws.peer_main_worktree(id))
            .collect();
        for wt in list_worktrees(ws, conn, None)? {
            let p = PathBuf::from(&wt.path);
            if p == ws.repo_root || protected_mains.contains(&p) {
                continue;
            }
            if !wt.merged_into_base {
                continue;
            }
            let bytes = dir_size_bytes(&p);
            let skipped_reason = if wt.dirty {
                Some("worktree has uncommitted changes".to_string())
            } else {
                safety_block_reason(&p, &docker_mounts, &active_item_paths)
            };
            actions.push(GcAction {
                kind: "merged_worktree".to_string(),
                target: wt.path,
                bytes,
                applied: false,
                skipped_reason,
            });
        }
    }

    // 3. List-only preview of stale build directories under peerswarm.state/caches/builds older than N days
    if let Some(days) = opts.stale_builds_days {
        let builds_dir = ws.caches_dir.join("builds");
        let cutoff = SystemTime::now()
            .checked_sub(Duration::from_secs(days * 86400))
            .unwrap_or(SystemTime::UNIX_EPOCH);
        if let Ok(entries) = std::fs::read_dir(&builds_dir) {
            for e in entries.flatten() {
                let p = e.path();
                if !p.is_dir() {
                    continue;
                }
                let mtime = e
                    .metadata()
                    .and_then(|m| m.modified())
                    .unwrap_or(SystemTime::now());
                if mtime > cutoff {
                    continue;
                }
                let bytes = dir_size_bytes(&p);
                let skipped_reason = safety_block_reason(&p, &docker_mounts, &active_item_paths);
                actions.push(GcAction {
                    kind: "stale_build".to_string(),
                    target: p.display().to_string(),
                    bytes,
                    applied: false,
                    skipped_reason,
                });
            }
        }
    }

    // 4. Remote watch paths: list-only notice (no SSH executed; never falsely claims remote is empty)
    if opts.include_remotes {
        for r in &ws.config.remote_hosts {
            if r.watch_paths.is_empty() {
                continue;
            }
            for wp in &r.watch_paths {
                let label = format!("{}:{wp}", r.host);
                actions.push(GcAction {
                    kind: "remote_scan".to_string(),
                    target: label,
                    bytes: 0,
                    applied: false,
                    skipped_reason: Some(
                        "remote GC disabled (safe-stop pending tracked-GC redesign; remote not scanned, no SSH executed)"
                            .to_string(),
                    ),
                });
            }
        }
    }

    let total_reclaimable_bytes: u64 = actions
        .iter()
        .filter(|a| a.skipped_reason.is_none())
        .map(|a| a.bytes)
        .sum();

    Ok(GcReport {
        dry_run: true,
        actions,
        total_reclaimable_bytes,
        total_reclaimed_bytes: 0,
    })
}

enum DockerMountState {
    Mounts(Vec<PathBuf>),
    Unavailable(String),
}

fn safety_block_reason(
    path: &Path,
    docker_mounts: &DockerMountState,
    active_item_paths: &[PathBuf],
) -> Option<String> {
    let Ok(canon) = path.canonicalize() else {
        return Some("path cannot be canonicalized (fail-closed)".to_string());
    };
    let active_pids = pids_using_path(&canon);
    if !active_pids.is_empty() {
        return Some(format!("in use by live PIDs: {:?}", active_pids));
    }
    match docker_mounts {
        DockerMountState::Mounts(mounts) => {
            for m in mounts {
                if m.starts_with(&canon) || canon.starts_with(m) {
                    return Some(format!("mounted by Docker container ({})", m.display()));
                }
            }
        }
        DockerMountState::Unavailable(reason) => {
            return Some(format!("docker mount check unavailable (fail-closed: {reason})"));
        }
    }
    for active in active_item_paths {
        if canon == *active || canon.starts_with(active) || active.starts_with(&canon) {
            return Some(format!(
                "overlaps active peerswarm work item ({})",
                active.display()
            ));
        }
    }
    None
}

fn live_docker_bind_sources() -> DockerMountState {
    let out = match Command::new("docker").args(["ps", "-aq"]).output() {
        Ok(o) => o,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return DockerMountState::Mounts(Vec::new());
        }
        Err(e) => {
            return DockerMountState::Unavailable(format!("docker ps spawn error: {e}"));
        }
    };
    if !out.status.success() {
        return DockerMountState::Unavailable(format!(
            "docker ps exited {:?}: {}",
            out.status.code(),
            String::from_utf8_lossy(&out.stderr).trim()
        ));
    }
    let ids: Vec<&str> = std::str::from_utf8(&out.stdout)
        .unwrap_or("")
        .split_whitespace()
        .collect();
    if ids.is_empty() {
        return DockerMountState::Mounts(Vec::new());
    }
    let insp = match Command::new("docker")
        .arg("inspect")
        .args(["--format", "{{range .Mounts}}{{.Source}}\n{{end}}"])
        .args(&ids)
        .output()
    {
        Ok(o) => o,
        Err(e) => {
            return DockerMountState::Unavailable(format!("docker inspect spawn error: {e}"));
        }
    };
    if !insp.status.success() {
        return DockerMountState::Unavailable(format!(
            "docker inspect exited {:?}: {}",
            insp.status.code(),
            String::from_utf8_lossy(&insp.stderr).trim()
        ));
    }
    let mounts = String::from_utf8_lossy(&insp.stdout)
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .map(|l| {
            let p = PathBuf::from(l);
            p.canonicalize().unwrap_or(p)
        })
        .collect();
    DockerMountState::Mounts(mounts)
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

fn shell_quote_remote_path(raw: &str) -> String {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_build_remote_disk_cmd_quotes_watch_paths() {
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

    #[test]
    fn test_safety_block_reason_protects_subdirs_of_active_items_and_fail_closed_docker() {
        let tmp = tempfile::TempDir::new().unwrap();
        let wt = tmp.path().join("wt-active");
        let nested_target = wt.join("target");
        std::fs::create_dir_all(&nested_target).unwrap();
        let active_canon = wt.canonicalize().unwrap();

        let reason = safety_block_reason(
            &nested_target,
            &DockerMountState::Mounts(Vec::new()),
            &[active_canon],
        );
        assert!(
            reason
                .as_deref()
                .map(|r| r.contains("overlaps active peerswarm work item"))
                .unwrap_or(false),
            "expected active-item overlap refusal for nested target, got: {reason:?}"
        );

        let docker_reason = safety_block_reason(
            &nested_target,
            &DockerMountState::Unavailable("docker ps exited Some(1)".to_string()),
            &[],
        );
        assert!(
            docker_reason
                .as_deref()
                .map(|r| r.contains("docker mount check unavailable"))
                .unwrap_or(false),
            "expected fail-closed docker refusal, got: {docker_reason:?}"
        );
    }
}
