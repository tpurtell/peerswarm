use crate::config::Workspace;
use crate::db::log_event;
use crate::proc_util::pids_using_path;
use crate::state::{list_worktrees, remove_worktree, WorktreeStatus};
use anyhow::Result;
use rusqlite::Connection;
use serde::Serialize;
use std::collections::HashSet;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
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

    // 4. Optional remote host inspection/cleanup of target* dirs (strictly fail-closed)
    if opts.include_remotes {
        for r in &ws.config.remote_hosts {
            if r.watch_paths.is_empty() {
                continue;
            }
            for wp in &r.watch_paths {
                let label = format!("{}:{wp}", r.host);
                if is_inside_peerswarm_state_str(wp) {
                    actions.push(GcAction {
                        kind: "remote_targets".to_string(),
                        target: label,
                        bytes: 0,
                        applied: false,
                        skipped_reason: Some(
                            "inside_peerswarm_state: refusing remote target GC inside peerswarm.state"
                                .to_string(),
                        ),
                    });
                    continue;
                }
                if !opts.apply {
                    actions.push(GcAction {
                        kind: "remote_scan".to_string(),
                        target: label,
                        bytes: 0,
                        applied: false,
                        skipped_reason: Some(
                            "pass --apply with --targets to prune idle target dirs on remote"
                                .to_string(),
                        ),
                    });
                } else if opts.clean_targets {
                    let script = build_remote_target_gc_script(wp);
                    let child_res = Command::new("ssh")
                        .args([
                            "-o",
                            "BatchMode=yes",
                            "-o",
                            "ConnectTimeout=5",
                            &r.host,
                            "sh",
                            "-s",
                        ])
                        .stdin(Stdio::piped())
                        .stdout(Stdio::piped())
                        .stderr(Stdio::piped())
                        .spawn();
                    match child_res {
                        Ok(mut child) => {
                            if let Some(mut stdin) = child.stdin.take() {
                                let _ = stdin.write_all(script.as_bytes());
                            }
                            match child.wait_with_output() {
                                Ok(out) => {
                                    let stdout = String::from_utf8_lossy(&out.stdout);
                                    let stderr = String::from_utf8_lossy(&out.stderr);
                                    actions.extend(parse_remote_target_gc_output(
                                        &r.host,
                                        wp,
                                        &stdout,
                                        &stderr,
                                        out.status.success(),
                                    ));
                                }
                                Err(e) => {
                                    actions.push(GcAction {
                                        kind: "remote_targets".to_string(),
                                        target: label,
                                        bytes: 0,
                                        applied: false,
                                        skipped_reason: Some(format!("ssh wait failed: {e}")),
                                    });
                                }
                            }
                        }
                        Err(e) => {
                            actions.push(GcAction {
                                kind: "remote_targets".to_string(),
                                target: label,
                                bytes: 0,
                                applied: false,
                                skipped_reason: Some(format!("ssh spawn failed: {e}")),
                            });
                        }
                    }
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

fn sh_single_quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "'\"'\"'"))
}

fn sh_expand_watch_path_expr(watch_path: &str) -> String {
    if watch_path == "~" {
        "\"$HOME\"".to_string()
    } else if let Some(rest) = watch_path.strip_prefix("~/") {
        format!("\"$HOME/\"{}", sh_single_quote(rest))
    } else {
        sh_single_quote(watch_path)
    }
}

fn is_inside_peerswarm_state_str(path: &str) -> bool {
    path.split('/').any(|seg| seg == "peerswarm.state")
}

/// Build a strictly fail-closed POSIX `sh` script for pruning genuinely idle Rust Cargo `target*`
/// directories under `watch_path` on a remote host.
///
/// Safety invariants (all fail-closed — on ANY missing tool, error, non-empty `lsof` output,
/// unreadable subdir, mount overlap, Docker bind-mount overlap, `/proc` fd/cwd match, or
/// `peerswarm.state` ancestry, the directory is SKIPPED and NEVER deleted):
/// 1. Refuses any path inside `peerswarm.state/`.
/// 2. Requires `lsof` to be installed; otherwise skips everything without deleting.
/// 3. Requires genuine Cargo target markers (`CACHEDIR.TAG`, `debug/`, or `release/`).
/// 4. Requires all subdirectories to be readable so `lsof +D` cannot silently miss nested handles.
/// 5. Checks `/proc/self/mountinfo` and running `docker inspect` bind mounts for overlap.
/// 6. Runs `lsof -w +D "$canon" 2>&1` over the ENTIRE subtree and requires BOTH exit code `1`
///    AND completely empty stdout+stderr (zero open files, zero errors).
/// 7. Performs a secondary `/proc/[0-9]*/{cwd,fd/*}` prefix check before `rm -rf`.
pub fn build_remote_target_gc_script(watch_path: &str) -> String {
    let wp_expr = sh_expand_watch_path_expr(watch_path);
    format!(
        r#"set -u
WP={wp_expr}
if ! command -v lsof >/dev/null 2>&1; then
  printf 'SKIPPED missing_lsof %s\n' "$WP"
  exit 0
fi
if [ ! -d "$WP" ]; then
  printf 'SKIPPED missing_watch_path %s\n' "$WP"
  exit 0
fi
case "$WP" in
  */peerswarm.state|*/peerswarm.state/*|peerswarm.state|peerswarm.state/*)
    printf 'SKIPPED inside_peerswarm_state %s\n' "$WP"
    exit 0
    ;;
esac
DOCKER_MOUNTS=""
if command -v docker >/dev/null 2>&1; then
  if DIDS=$(docker ps -q 2>/dev/null); then
    if [ -n "$DIDS" ]; then
      if ! DOCKER_MOUNTS=$(docker inspect --format '{{{{range .Mounts}}}}{{{{.Source}}}}
{{{{end}}}}' $DIDS 2>/dev/null); then
        printf 'SKIPPED docker_inspect_failed %s\n' "$WP"
        exit 0
      fi
    fi
  fi
fi
find "$WP" -maxdepth 4 \( -name 'peerswarm.state' -o -name '.git' -o -name 'node_modules' \) -prune -o -type d \( -name 'target' -o -name 'target-*' \) -print | while IFS= read -r d; do
  [ -n "$d" ] || continue
  case "$d" in
    */peerswarm.state|*/peerswarm.state/*|peerswarm.state|peerswarm.state/*)
      printf 'SKIPPED inside_peerswarm_state %s\n' "$d"
      continue
      ;;
  esac
  if [ ! -f "$d/CACHEDIR.TAG" ] && [ ! -d "$d/debug" ] && [ ! -d "$d/release" ]; then
    printf 'SKIPPED not_cargo_target %s\n' "$d"
    continue
  fi
  canon=$(readlink -f -- "$d" 2>/dev/null || true)
  if [ -z "$canon" ] || [ "$canon" = "/" ]; then
    printf 'SKIPPED canonicalize_failed %s\n' "$d"
    continue
  fi
  case "$canon" in
    */peerswarm.state|*/peerswarm.state/*)
      printf 'SKIPPED inside_peerswarm_state %s\n' "$canon"
      continue
      ;;
  esac
  unreadable=$(find "$canon" -type d ! -readable -print 2>&1 || printf 'FIND_ERR')
  if [ -n "$unreadable" ]; then
    printf 'SKIPPED unreadable_subtree %s\n' "$canon"
    continue
  fi
  if [ -r /proc/self/mountinfo ]; then
    mnt_hit=$(awk -v p="$canon" '
      {{
        mp=$5;
        if (mp == p || index(mp, p "/") == 1) {{ print mp; exit 0 }}
      }}
    ' /proc/self/mountinfo 2>/dev/null || printf 'MOUNT_ERR')
    if [ -n "$mnt_hit" ]; then
      printf 'SKIPPED active_mount %s\n' "$canon"
      continue
    fi
  fi
  if [ -n "$DOCKER_MOUNTS" ]; then
    dm_hit=$(printf '%s\n' "$DOCKER_MOUNTS" | awk -v p="$canon" '
      NF {{
        m=$0;
        if (m == p || index(m, p "/") == 1 || index(p, m "/") == 1) {{ print m; exit 0 }}
      }}
    ')
    if [ -n "$dm_hit" ]; then
      printf 'SKIPPED docker_mount %s\n' "$canon"
      continue
    fi
  fi
  lsof_out=$(lsof -w +D "$canon" 2>&1)
  lsof_rc=$?
  if [ "$lsof_rc" -ne 1 ] || [ -n "$lsof_out" ]; then
    if [ "$lsof_rc" -eq 0 ] || [ -n "$lsof_out" ]; then
      printf 'SKIPPED open_files_or_lsof_error %s\n' "$canon"
    else
      printf 'SKIPPED lsof_rc_%s %s\n' "$lsof_rc" "$canon"
    fi
    continue
  fi
  proc_hit=""
  if [ -d /proc ]; then
    for pdir in /proc/[0-9]*; do
      [ -d "$pdir" ] || continue
      cwd_t=$(readlink -- "$pdir/cwd" 2>/dev/null || true)
      case "$cwd_t" in
        "$canon"|"$canon"/*) proc_hit="$pdir/cwd"; break ;;
      esac
      for fd in "$pdir"/fd/*; do
        [ -L "$fd" ] || continue
        fd_t=$(readlink -- "$fd" 2>/dev/null || true)
        case "$fd_t" in
          "$canon"|"$canon"/*) proc_hit="$fd"; break 2 ;;
        esac
      done
    done
  fi
  if [ -n "$proc_hit" ]; then
    printf 'SKIPPED proc_in_use %s\n' "$canon"
    continue
  fi
  if rm -rf -- "$canon"; then
    printf 'REMOVED %s\n' "$canon"
  else
    printf 'SKIPPED rm_failed %s\n' "$canon"
  fi
done
"#
    )
}

/// Parse structured stdout from `build_remote_target_gc_script` into per-target `GcAction` entries.
pub fn parse_remote_target_gc_output(
    host: &str,
    watch_path: &str,
    stdout: &str,
    stderr: &str,
    success: bool,
) -> Vec<GcAction> {
    let mut out = Vec::new();
    for line in stdout.lines().map(str::trim).filter(|l| !l.is_empty()) {
        if let Some(path) = line.strip_prefix("REMOVED ") {
            out.push(GcAction {
                kind: "remote_targets".to_string(),
                target: format!("{host}:{path}"),
                bytes: 0,
                applied: true,
                skipped_reason: None,
            });
        } else if let Some(rest) = line.strip_prefix("SKIPPED ") {
            let mut parts = rest.splitn(2, ' ');
            let reason = parts.next().unwrap_or("skipped");
            let path = parts.next().unwrap_or(watch_path);
            out.push(GcAction {
                kind: "remote_targets".to_string(),
                target: format!("{host}:{path}"),
                bytes: 0,
                applied: false,
                skipped_reason: Some(reason.to_string()),
            });
        }
    }
    if !success {
        let err_detail = stderr.trim();
        out.push(GcAction {
            kind: "remote_targets".to_string(),
            target: format!("{host}:{watch_path}"),
            bytes: 0,
            applied: false,
            skipped_reason: Some(if err_detail.is_empty() {
                "ssh cleanup failed".to_string()
            } else {
                format!("ssh cleanup failed: {err_detail}")
            }),
        });
    } else if out.is_empty() {
        out.push(GcAction {
            kind: "remote_targets".to_string(),
            target: format!("{host}:{watch_path}"),
            bytes: 0,
            applied: false,
            skipped_reason: Some("no idle cargo target dirs found".to_string()),
        });
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::{self, File};
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn test_remote_target_gc_skips_nested_open_file_peerswarm_state_and_removes_idle() {
        let tmp = tempfile::tempdir().unwrap();
        let watch = tmp.path().join("workspace");

        // 1. Active target with a deeply nested file held open by a live child process
        let active_target = watch.join("proj-active/target");
        let deep_dir = active_target.join("sub/deep");
        fs::create_dir_all(&deep_dir).unwrap();
        fs::write(active_target.join("CACHEDIR.TAG"), "Signature: 8a477f597d28d172789f06886806bc55\n").unwrap();
        let lock_file = deep_dir.join("file.lock");
        fs::write(&lock_file, "held").unwrap();

        // Spawn a live child holding `target/sub/deep/file.lock` open
        let mut holder = Command::new("sh")
            .args([
                "-c",
                "exec 3<\"$1\"; sleep 30",
                "_",
                lock_file.to_str().unwrap(),
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        // Give child a moment to open fd 3
        std::thread::sleep(Duration::from_millis(150));

        // 2. Target inside `peerswarm.state/` (MUST NEVER be deleted even if idle!)
        let ps_target = watch.join("peerswarm.state/caches/proj/target");
        fs::create_dir_all(ps_target.join("debug")).unwrap();
        fs::write(ps_target.join("CACHEDIR.TAG"), "tag").unwrap();

        // 3. Genuinely idle Cargo target dir (should be cleanly removed)
        let idle_target = watch.join("proj-idle/target");
        fs::create_dir_all(idle_target.join("debug")).unwrap();
        fs::write(idle_target.join("CACHEDIR.TAG"), "tag").unwrap();
        fs::write(idle_target.join("debug/artifact.o"), "unused").unwrap();

        let script = build_remote_target_gc_script(watch.to_str().unwrap());
        let out = Command::new("sh").arg("-c").arg(&script).output().unwrap();
        let _ = holder.kill();
        let _ = holder.wait();

        let stdout = String::from_utf8_lossy(&out.stdout);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(out.status.success(), "script failed: stderr={stderr}\nstdout={stdout}");

        assert!(
            active_target.exists() && lock_file.exists(),
            "active target with nested open file MUST NOT be deleted! stdout:\n{stdout}"
        );
        assert!(
            ps_target.exists(),
            "target inside peerswarm.state MUST NOT be deleted! stdout:\n{stdout}"
        );
        assert!(
            !idle_target.exists(),
            "genuinely idle Cargo target should be removed! stdout:\n{stdout}"
        );

        let actions = parse_remote_target_gc_output("testhost", watch.to_str().unwrap(), &stdout, &stderr, true);
        assert!(
            actions.iter().any(|a| a.applied && a.target.contains("proj-idle/target")),
            "expected REMOVED action for proj-idle/target: {actions:?}"
        );
        assert!(
            actions.iter().any(|a| !a.applied && a.target.contains("proj-active/target")),
            "expected SKIPPED action for proj-active/target: {actions:?}"
        );
    }

    #[test]
    fn test_remote_target_gc_fails_closed_when_lsof_missing_or_broken() {
        let tmp = tempfile::tempdir().unwrap();
        let watch = tmp.path().join("workspace");
        let idle_target = watch.join("proj-idle/target");
        fs::create_dir_all(idle_target.join("debug")).unwrap();
        fs::write(idle_target.join("CACHEDIR.TAG"), "tag").unwrap();

        let script = build_remote_target_gc_script(watch.to_str().unwrap());

        // 1. Missing `lsof` (empty PATH dir with only basic non-lsof tools) -> MUST SKIP!
        let empty_bin = tmp.path().join("bin-no-lsof");
        fs::create_dir_all(&empty_bin).unwrap();
        let out_missing = Command::new("/bin/sh")
            .arg("-c")
            .arg(&script)
            .env("PATH", &empty_bin)
            .output()
            .unwrap();
        let stdout_m = String::from_utf8_lossy(&out_missing.stdout);
        assert!(
            idle_target.exists(),
            "missing lsof MUST fail closed and NOT delete idle target! stdout:\n{stdout_m}"
        );
        assert!(stdout_m.contains("SKIPPED missing_lsof"), "stdout={stdout_m}");

        // 2. Broken `lsof` (exits 2 / prints error) -> MUST FAIL CLOSED and NOT delete!
        let broken_bin = tmp.path().join("bin-broken-lsof");
        fs::create_dir_all(&broken_bin).unwrap();
        let fake_lsof = broken_bin.join("lsof");
        fs::write(&fake_lsof, "#!/bin/sh\necho 'lsof: permission denied' >&2\nexit 1\n").unwrap();
        fs::set_permissions(&fake_lsof, fs::Permissions::from_mode(0o755)).unwrap();
        let path_with_broken = format!("{}:/usr/bin:/bin", broken_bin.display());
        let out_broken = Command::new("/bin/sh")
            .arg("-c")
            .arg(&script)
            .env("PATH", &path_with_broken)
            .output()
            .unwrap();
        let stdout_b = String::from_utf8_lossy(&out_broken.stdout);
        assert!(
            idle_target.exists(),
            "broken lsof returning rc=1 + stderr MUST fail closed and NOT delete! stdout:\n{stdout_b}"
        );
        assert!(
            stdout_b.contains("SKIPPED open_files_or_lsof_error"),
            "stdout={stdout_b}"
        );

        // 3. Broken `lsof` exiting 2 with empty output -> MUST FAIL CLOSED!
        fs::write(&fake_lsof, "#!/bin/sh\nexit 2\n").unwrap();
        let out_rc2 = Command::new("/bin/sh")
            .arg("-c")
            .arg(&script)
            .env("PATH", &path_with_broken)
            .output()
            .unwrap();
        let stdout_rc2 = String::from_utf8_lossy(&out_rc2.stdout);
        assert!(
            idle_target.exists(),
            "lsof exiting 2 MUST fail closed and NOT delete! stdout:\n{stdout_rc2}"
        );
        let _ = File::open(idle_target.join("CACHEDIR.TAG")).unwrap();
    }
}
