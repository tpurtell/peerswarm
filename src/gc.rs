use crate::config::Workspace;
use crate::db::log_event;
use crate::proc_util::pids_using_path;
use crate::state::{list_worktrees, remove_worktree, WorktreeStatus};
use anyhow::Result;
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

pub fn run_gc(ws: &Workspace, conn: &Connection, opts: &GcOptions) -> Result<GcReport> {
    let mut actions = Vec::new();
    let docker_mounts = live_docker_bind_sources();

    // Active work items referencing worktree paths must never be removed
    let mut active_item_paths: HashSet<String> = HashSet::new();
    if let Ok(mut stmt) = conn.prepare(
        "SELECT worktree_path FROM items WHERE worktree_path IS NOT NULL AND status NOT IN ('done', 'cancelled')",
    ) {
        if let Ok(rows) = stmt.query_map([], |r| r.get::<_, String>(0)) {
            for p in rows.flatten() {
                active_item_paths.insert(p);
            }
        }
    }

    // 1. Clean Rust target directories (inside peerswarm.state/ and configured extra roots)
    if opts.clean_targets {
        let mut roots = vec![ws.state_dir.clone()];
        for extra in &ws.config.worktrees.extra_roots {
            roots.push(expand_path(&ws.repo_root, extra));
        }
        for entry in find_rust_target_dirs(&roots) {
            let path = PathBuf::from(&entry.path);
            if let Some(reason) = safety_block_reason(&path, &docker_mounts, &active_item_paths) {
                actions.push(GcAction {
                    kind: "rust_target".to_string(),
                    target: entry.path,
                    bytes: entry.bytes,
                    applied: false,
                    skipped_reason: Some(reason),
                });
                continue;
            }
            let applied = if opts.apply {
                std::fs::remove_dir_all(&path).is_ok()
            } else {
                false
            };
            actions.push(GcAction {
                kind: "rust_target".to_string(),
                target: entry.path,
                bytes: entry.bytes,
                applied,
                skipped_reason: None,
            });
        }
    }

    // 2. Clean merged task worktrees (never removes main repo root or peers/<id>/main)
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
            if wt.dirty {
                actions.push(GcAction {
                    kind: "merged_worktree".to_string(),
                    target: wt.path,
                    bytes,
                    applied: false,
                    skipped_reason: Some("worktree has uncommitted changes".to_string()),
                });
                continue;
            }
            if let Some(reason) = safety_block_reason(&p, &docker_mounts, &active_item_paths) {
                actions.push(GcAction {
                    kind: "merged_worktree".to_string(),
                    target: wt.path,
                    bytes,
                    applied: false,
                    skipped_reason: Some(reason),
                });
                continue;
            }
            let applied = if opts.apply {
                remove_worktree(ws, conn, &wt.path, false).is_ok()
            } else {
                false
            };
            actions.push(GcAction {
                kind: "merged_worktree".to_string(),
                target: wt.path,
                bytes,
                applied,
                skipped_reason: None,
            });
        }
    }

    // 3. Clean stale build directories under peerswarm.state/caches/builds older than N days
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
                if let Some(reason) = safety_block_reason(&p, &docker_mounts, &active_item_paths) {
                    actions.push(GcAction {
                        kind: "stale_build".to_string(),
                        target: p.display().to_string(),
                        bytes,
                        applied: false,
                        skipped_reason: Some(reason),
                    });
                    continue;
                }
                let applied = if opts.apply {
                    std::fs::remove_dir_all(&p).is_ok()
                } else {
                    false
                };
                actions.push(GcAction {
                    kind: "stale_build".to_string(),
                    target: p.display().to_string(),
                    bytes,
                    applied,
                    skipped_reason: None,
                });
            }
        }
    }

    // 4. Optional remote host inspection/cleanup of target* dirs
    if opts.include_remotes {
        for r in &ws.config.remote_hosts {
            if r.watch_paths.is_empty() {
                continue;
            }
            for wp in &r.watch_paths {
                let label = format!("{}:{wp}", r.host);
                if !opts.apply {
                    actions.push(GcAction {
                        kind: "remote_scan".to_string(),
                        target: label,
                        bytes: 0,
                        applied: false,
                        skipped_reason: Some("pass --apply with --targets to prune idle target dirs on remote".to_string()),
                    });
                } else if opts.clean_targets {
                    // Only remove target dirs under watch_path that have no open files (lsof/fuser check)
                    let remote_cmd = format!(
                        "find {wp} -maxdepth 4 -type d -name 'target' -exec sh -c 'fuser -s \"$1\" 2>/dev/null || rm -rf \"$1\"' _ {{}} \\;",
                    );
                    let ok = Command::new("ssh")
                        .args(["-o", "BatchMode=yes", "-o", "ConnectTimeout=5", &r.host, &remote_cmd])
                        .status()
                        .map(|s| s.success())
                        .unwrap_or(false);
                    actions.push(GcAction {
                        kind: "remote_targets".to_string(),
                        target: label,
                        bytes: 0,
                        applied: ok,
                        skipped_reason: (!ok).then(|| "ssh cleanup failed".to_string()),
                    });
                }
            }
        }
    }

    let total_reclaimable_bytes: u64 = actions
        .iter()
        .filter(|a| a.skipped_reason.is_none())
        .map(|a| a.bytes)
        .sum();
    let total_reclaimed_bytes: u64 = actions
        .iter()
        .filter(|a| a.applied)
        .map(|a| a.bytes)
        .sum();

    if opts.apply {
        let _ = log_event(
            conn,
            "gc.apply",
            "operator",
            &format!(
                "GC reclaimed {} ({} actions)",
                human_bytes(total_reclaimed_bytes),
                actions.iter().filter(|a| a.applied).count()
            ),
            None,
        );
    }

    Ok(GcReport {
        dry_run: !opts.apply,
        actions,
        total_reclaimable_bytes,
        total_reclaimed_bytes,
    })
}

fn safety_block_reason(
    path: &Path,
    docker_mounts: &[PathBuf],
    active_item_paths: &HashSet<String>,
) -> Option<String> {
    let canon = path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
    let active_pids = pids_using_path(&canon);
    if !active_pids.is_empty() {
        return Some(format!("in use by live PIDs: {:?}", active_pids));
    }
    for m in docker_mounts {
        if m.starts_with(&canon) || canon.starts_with(m) {
            return Some(format!("mounted by running Docker container ({})", m.display()));
        }
    }
    let s = canon.display().to_string();
    if active_item_paths.contains(&s) {
        return Some("referenced by active peerswarm work item".to_string());
    }
    None
}

fn live_docker_bind_sources() -> Vec<PathBuf> {
    let Ok(out) = Command::new("docker")
        .args(["ps", "-q"])
        .output()
    else {
        return Vec::new();
    };
    if !out.status.success() {
        return Vec::new();
    }
    let ids: Vec<&str> = std::str::from_utf8(&out.stdout)
        .unwrap_or("")
        .split_whitespace()
        .collect();
    if ids.is_empty() {
        return Vec::new();
    }
    let Ok(insp) = Command::new("docker")
        .arg("inspect")
        .args(["--format", "{{range .Mounts}}{{.Source}}\n{{end}}"])
        .args(&ids)
        .output()
    else {
        return Vec::new();
    };
    if !insp.status.success() {
        return Vec::new();
    }
    String::from_utf8_lossy(&insp.stdout)
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .map(PathBuf::from)
        .collect()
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

fn probe_remote_disks(ws: &Workspace) -> Vec<RemoteDiskEntry> {
    let mut out = Vec::new();
    for r in &ws.config.remote_hosts {
        let paths_expr = if r.watch_paths.is_empty() {
            "df -h /".to_string()
        } else {
            let quoted = r.watch_paths.join(" ");
            format!("df -h /; du -sh {quoted} 2>/dev/null || true")
        };
        let res = Command::new("ssh")
            .args([
                "-o",
                "BatchMode=yes",
                "-o",
                "ConnectTimeout=5",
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
