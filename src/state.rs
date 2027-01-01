use crate::config::Workspace;
use crate::db::{log_event, open_workspace_db};
use crate::models::{now_iso, WorktreeRecord};
use crate::proc_util::{pids_using_path, pids_using_paths};
use anyhow::{bail, Context, Result};
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use std::process::Command;

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct SessionsStore {
    pub peers: BTreeMap<String, String>,
}

impl SessionsStore {
    pub fn load(path: &Path) -> Self {
        std::fs::read_to_string(path)
            .ok()
            .and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or_default()
    }

    pub fn save(&self, path: &Path) -> Result<()> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let tmp = path.with_extension(format!("tmp.{}", std::process::id()));
        let text = serde_json::to_string_pretty(self)?;
        std::fs::write(&tmp, text)?;
        std::fs::rename(&tmp, path)?;
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct InitReport {
    pub repo_root: String,
    pub state_dir: String,
    pub db_path: String,
    pub caches_dir: String,
    pub data_dir: String,
    pub created_worktrees: Vec<String>,
    pub existing_worktrees: Vec<String>,
}

/// Initialize `peerswarm.state/` directory tree, SQLite DB, and per-peer main worktrees.
pub fn init_workspace(ws: &Workspace, skip_worktrees: bool) -> Result<InitReport> {
    std::fs::create_dir_all(&ws.state_dir)?;
    std::fs::create_dir_all(&ws.peers_dir)?;
    std::fs::create_dir_all(&ws.caches_dir)?;
    std::fs::create_dir_all(&ws.work_dir)?;
    std::fs::create_dir_all(&ws.data_dir)?;

    let conn = open_workspace_db(ws)?;
    let mut created_worktrees = Vec::new();
    let mut existing_worktrees = Vec::new();

    if !skip_worktrees && is_git_repo(&ws.repo_root) {
        let base_ref = resolve_base_ref(&ws.repo_root, &ws.config.project.integration_branch);
        for peer_id in ws.config.peers.keys() {
            let peer_main = ws.peer_main_worktree(peer_id);
            let peer_tasks = ws.peer_tasks_dir(peer_id);
            std::fs::create_dir_all(&peer_tasks)?;
            if peer_main.join(".git").exists() {
                existing_worktrees.push(peer_main.display().to_string());
                continue;
            }
            if let Some(parent) = peer_main.parent() {
                std::fs::create_dir_all(parent)?;
            }
            // Create detached worktree for the coordinator's workspace (never checks out `dev`
            // directly so multiple coordinators don't collide on the same branch name!).
            let status = Command::new("git")
                .arg("-C")
                .arg(&ws.repo_root)
                .args(["worktree", "add", "--detach"])
                .arg(&peer_main)
                .arg(&base_ref)
                .status()
                .context("failed invoking git worktree add")?;
            if !status.success() {
                bail!(
                    "git worktree add --detach {} {} failed",
                    peer_main.display(),
                    base_ref
                );
            }
            if let Some(hook) = &ws.config.worktrees.post_create_hook {
                run_post_create_hook(&peer_main, hook)?;
            }
            created_worktrees.push(peer_main.display().to_string());
        }
    }

    log_event(
        &conn,
        "init",
        "operator",
        &format!("Initialized peerswarm state at {}", ws.state_dir.display()),
        None,
    )?;

    Ok(InitReport {
        repo_root: ws.repo_root.display().to_string(),
        state_dir: ws.state_dir.display().to_string(),
        db_path: ws.db_path.display().to_string(),
        caches_dir: ws.caches_dir.display().to_string(),
        data_dir: ws.data_dir.display().to_string(),
        created_worktrees,
        existing_worktrees,
    })
}

#[allow(clippy::too_many_arguments)]
pub fn create_task_worktree(
    ws: &Workspace,
    conn: &Connection,
    peer_id: &str,
    task_slug: &str,
    base: Option<&str>,
    branch_override: Option<&str>,
    item_id: Option<i64>,
    run_hook: bool,
) -> Result<WorktreeRecord> {
    create_task_worktree_for_repo(
        ws,
        conn,
        peer_id,
        task_slug,
        base,
        branch_override,
        item_id,
        run_hook,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn create_task_worktree_for_repo(
    ws: &Workspace,
    conn: &Connection,
    peer_id: &str,
    task_slug: &str,
    base: Option<&str>,
    branch_override: Option<&str>,
    item_id: Option<i64>,
    run_hook: bool,
    repo_override: Option<&Path>,
) -> Result<WorktreeRecord> {
    if !ws.config.peers.contains_key(peer_id) {
        bail!("unknown peer '{}'", peer_id);
    }
    validate_slug(task_slug)?;
    let wt_path = ws.peer_tasks_dir(peer_id).join(task_slug);
    if wt_path.exists() {
        bail!("worktree path already exists: {}", wt_path.display());
    }
    if let Some(parent) = wt_path.parent() {
        std::fs::create_dir_all(parent)?;
    }

    let source_repo = match repo_override {
        Some(p) => {
            let expanded = if let Some(rest) = p.to_str().and_then(|s| s.strip_prefix("~/")) {
                std::env::var("HOME")
                    .map(|h| PathBuf::from(h).join(rest))
                    .unwrap_or_else(|_| p.to_path_buf())
            } else {
                p.to_path_buf()
            };
            let canon = expanded.canonicalize().unwrap_or(expanded);
            if !canon.exists() {
                bail!("external --repo path does not exist: {}", canon.display());
            }
            canon
        }
        None => ws.repo_root.clone(),
    };
    let is_external_repo = repo_override.is_some() && source_repo != ws.repo_root;

    let branch = branch_override
        .map(str::to_string)
        .unwrap_or_else(|| format!("work/{peer_id}/{task_slug}"));
    let base_ref = base.map(str::to_string).unwrap_or_else(|| {
        if is_external_repo {
            "HEAD".to_string()
        } else {
            resolve_base_ref(&source_repo, &ws.config.project.integration_branch)
        }
    });

    // Check if branch already exists locally; if so check it out, else create -b
    let branch_exists = Command::new("git")
        .arg("-C")
        .arg(&source_repo)
        .args(["show-ref", "--verify", "--quiet", &format!("refs/heads/{branch}")])
        .status()
        .map(|s| s.success())
        .unwrap_or(false);

    let mut cmd = Command::new("git");
    cmd.arg("-C").arg(&source_repo).args(["worktree", "add"]);
    if branch_exists {
        cmd.arg(&wt_path).arg(&branch);
    } else {
        cmd.arg("-b").arg(&branch).arg(&wt_path).arg(&base_ref);
    }
    let output = cmd.output().context("failed running git worktree add")?;
    if !output.status.success() {
        bail!(
            "git worktree add failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }

    if run_hook && !is_external_repo {
        if let Some(hook) = &ws.config.worktrees.post_create_hook {
            run_post_create_hook(&wt_path, hook)?;
        }
    }

    let rec = WorktreeRecord {
        path: wt_path.display().to_string(),
        peer_id: peer_id.to_string(),
        task_slug: task_slug.to_string(),
        branch: branch.clone(),
        item_id,
        created_at: now_iso(),
    };
    conn.execute(
        "INSERT OR REPLACE INTO worktrees (path, peer_id, task_slug, branch, item_id, created_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        params![
            rec.path,
            rec.peer_id,
            rec.task_slug,
            rec.branch,
            rec.item_id,
            rec.created_at
        ],
    )?;
    if let Some(id) = item_id {
        conn.execute(
            "UPDATE items SET branch = COALESCE(branch, ?1), worktree_path = ?2, updated_at = ?3 WHERE id = ?4",
            params![rec.branch, rec.path, now_iso(), id],
        )?;
    }
    log_event(
        conn,
        "worktree.create",
        peer_id,
        &format!("Created worktree {} on branch {}", rec.path, rec.branch),
        None,
    )?;
    Ok(rec)
}

#[derive(Debug, Clone, Serialize)]
pub struct WorktreeStatus {
    pub path: String,
    pub head: String,
    pub branch: Option<String>,
    pub peer_id: Option<String>,
    pub task_slug: Option<String>,
    pub item_id: Option<i64>,
    pub dirty: bool,
    pub merged_into_base: bool,
    pub active_pids: Vec<(i64, String)>,
}

pub fn list_worktrees(ws: &Workspace, conn: &Connection, peer_filter: Option<&str>) -> Result<Vec<WorktreeStatus>> {
    let mut db_map: BTreeMap<String, WorktreeRecord> = BTreeMap::new();
    let mut stmt = conn.prepare(
        "SELECT path, peer_id, task_slug, branch, item_id, created_at FROM worktrees",
    )?;
    for row in stmt.query_map([], |r| {
        Ok(WorktreeRecord {
            path: r.get(0)?,
            peer_id: r.get(1)?,
            task_slug: r.get(2)?,
            branch: r.get(3)?,
            item_id: r.get(4)?,
            created_at: r.get(5)?,
        })
    })? {
        let rec = row?;
        db_map.insert(rec.path.clone(), rec);
    }

    let git_wts = parse_git_worktrees(&ws.repo_root)?;
    let base_ref = resolve_base_ref(&ws.repo_root, &ws.config.project.integration_branch);
    let existing_paths: Vec<PathBuf> = git_wts
        .iter()
        .map(|g| PathBuf::from(&g.path))
        .filter(|p| p.exists())
        .map(|p| p.canonicalize().unwrap_or(p))
        .collect();
    let mut pid_map = pids_using_paths(&existing_paths);
    let mut seen_paths: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    let mut out = Vec::new();
    for g in git_wts {
        seen_paths.insert(g.path.clone());
        let db_rec = db_map.get(&g.path);
        let inferred_peer = db_rec
            .map(|r| r.peer_id.clone())
            .or_else(|| infer_peer_from_path(&ws.peers_dir, Path::new(&g.path)));
        if let Some(pf) = peer_filter {
            if inferred_peer.as_deref() != Some(pf) {
                continue;
            }
        }
        let path_buf = PathBuf::from(&g.path);
        let dirty = is_worktree_dirty(&path_buf);
        let merged_into_base = !g.head.is_empty() && is_ancestor(&ws.repo_root, &g.head, &base_ref);
        let canon = path_buf.canonicalize().unwrap_or_else(|_| path_buf.clone());
        let active_pids = pid_map.remove(&canon).unwrap_or_default();
        out.push(WorktreeStatus {
            path: g.path,
            head: g.head,
            branch: g.branch,
            peer_id: inferred_peer,
            task_slug: db_rec.map(|r| r.task_slug.clone()),
            item_id: db_rec.and_then(|r| r.item_id),
            dirty,
            merged_into_base,
            active_pids,
        });
    }
    // Also surface DB-tracked external-repo worktrees (e.g. fork worktrees created via `--repo`)
    for (p_str, rec) in &db_map {
        if seen_paths.contains(p_str) {
            continue;
        }
        if let Some(pf) = peer_filter {
            if rec.peer_id != pf {
                continue;
            }
        }
        let path_buf = PathBuf::from(p_str);
        if !path_buf.exists() {
            continue;
        }
        let head = Command::new("git")
            .arg("-C")
            .arg(&path_buf)
            .args(["--git-dir=.git", "rev-parse", "HEAD"])
            .output()
            .ok()
            .filter(|o| o.status.success())
            .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
            .unwrap_or_default();
        let dirty = is_worktree_dirty(&path_buf);
        let active_pids = pids_using_path(&path_buf);
        out.push(WorktreeStatus {
            path: p_str.clone(),
            head,
            branch: Some(rec.branch.clone()),
            peer_id: Some(rec.peer_id.clone()),
            task_slug: Some(rec.task_slug.clone()),
            item_id: rec.item_id,
            dirty,
            merged_into_base: false,
            active_pids,
        });
    }
    Ok(out)
}

/// Guard against removing arbitrary directories, `repo_root`, or `peers/<peer>/main`.
/// Only managed task worktrees directly under `peers/<peer>/tasks/<task_slug>` may be removed.
pub(crate) fn ensure_managed_task_worktree_path(ws: &Workspace, target: &Path) -> Result<PathBuf> {
    let meta = std::fs::symlink_metadata(target).with_context(|| {
        format!(
            "worktree path {} does not exist or cannot be inspected",
            target.display()
        )
    })?;
    if meta.file_type().is_symlink() || !meta.is_dir() {
        bail!(
            "refusing to remove non-directory or symlinked path {}",
            target.display()
        );
    }
    let canon_target = target.canonicalize().with_context(|| {
        format!(
            "failed canonicalizing worktree path {}",
            target.display()
        )
    })?;
    if let Ok(canon_root) = ws.repo_root.canonicalize() {
        if canon_target == canon_root {
            bail!(
                "refusing to remove main repository root {}",
                canon_target.display()
            );
        }
    }
    let canon_peers = ws.peers_dir.canonicalize().with_context(|| {
        format!(
            "failed canonicalizing managed peers directory {}",
            ws.peers_dir.display()
        )
    })?;
    let Ok(rel) = canon_target.strip_prefix(&canon_peers) else {
        bail!(
            "refusing to remove path {} outside managed worktrees directory {}/<peer>/tasks/",
            canon_target.display(),
            canon_peers.display()
        );
    };
    let comps: Vec<String> = rel
        .components()
        .filter_map(|c| match c {
            std::path::Component::Normal(s) => s.to_str().map(str::to_string),
            _ => None,
        })
        .collect();
    if comps.len() != 3 || comps[1] != "tasks" || comps[0].is_empty() || comps[2].is_empty() {
        bail!(
            "refusing to remove path {} (must be a managed task worktree directly under {}/<peer>/tasks/<task>)",
            canon_target.display(),
            canon_peers.display()
        );
    }
    Ok(canon_target)
}

fn run_git_readonly(dir: &Path, args: &[&str]) -> Result<std::process::Output> {
    let out = Command::new("git")
        .env("GIT_OPTIONAL_LOCKS", "0")
        .arg("-C")
        .arg(dir)
        .args(args)
        .output()
        .with_context(|| format!("failed running git {:?} in {}", args, dir.display()))?;
    if !out.status.success() {
        bail!(
            "git {:?} failed in {} (exit={:?}): {}",
            args,
            dir.display(),
            out.status.code(),
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    Ok(out)
}

/// Direct submodule descriptor discovered in a checkout (`rel_path`, optional `.gitmodules` name).
fn discover_direct_submodules(dir: &Path) -> Result<Vec<(String, Option<String>)>> {
    let mut subs: std::collections::BTreeMap<String, Option<String>> =
        std::collections::BTreeMap::new();

    // 1. Tracked gitlinks in the index (`160000 <sha> <stage>\t<path>\0`)
    let stage_out = run_git_readonly(dir, &["ls-files", "--stage", "-z"])?;
    for entry in stage_out.stdout.split(|&b| b == 0) {
        if entry.is_empty() {
            continue;
        }
        let Some(tab_pos) = entry.iter().position(|&b| b == b'\t') else {
            continue;
        };
        let meta_str = std::str::from_utf8(&entry[..tab_pos]).unwrap_or("");
        let mut parts = meta_str.split_whitespace();
        let mode = parts.next().unwrap_or("");
        if mode == "160000" {
            let rel = std::str::from_utf8(&entry[tab_pos + 1..])
                .with_context(|| format!("non-UTF8 submodule path in {}", dir.display()))?
                .trim_end_matches('/')
                .to_string();
            if !rel.is_empty() {
                subs.entry(rel).or_insert(None);
            }
        }
    }

    // 2. Also parse `.gitmodules` if present so any declared submodule path & exact module name
    //    is captured. Distinguish genuine absence (`NotFound`) from I/O errors or symlinks (I3).
    let gm_path = dir.join(".gitmodules");
    match std::fs::symlink_metadata(&gm_path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => {
            bail!(
                "failed inspecting .gitmodules in {}: {e}",
                dir.display()
            );
        }
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.is_file() {
                bail!(
                    "refusing removal: .gitmodules in {} is a symlink or non-regular file",
                    dir.display()
                );
            }
            let out = Command::new("git")
                .env("GIT_OPTIONAL_LOCKS", "0")
                .arg("-C")
                .arg(dir)
                .args([
                    "config",
                    "--file",
                    ".gitmodules",
                    "--null",
                    "--get-regexp",
                    r"^submodule\..*\.path$",
                ])
                .output()
                .with_context(|| format!("failed reading .gitmodules in {}", dir.display()))?;
            let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
            // Exit code 1 with empty stderr simply means `.gitmodules` has no matching path entries.
            if !out.status.success() && !(out.status.code() == Some(1) && stderr.is_empty()) {
                bail!(
                    "failed parsing .gitmodules in {} (exit={:?}): {stderr}",
                    dir.display(),
                    out.status.code()
                );
            }
            for rec in out.stdout.split(|&b| b == 0) {
                if rec.is_empty() {
                    continue;
                }
                if let Some(nl) = rec.iter().position(|&b| b == b'\n') {
                    let key = std::str::from_utf8(&rec[..nl]).unwrap_or("");
                    let mod_name = key
                        .strip_prefix("submodule.")
                        .and_then(|s| s.strip_suffix(".path"))
                        .map(str::to_string);
                    let rel = std::str::from_utf8(&rec[nl + 1..])
                        .with_context(|| format!("non-UTF8 .gitmodules path in {}", dir.display()))?
                        .trim()
                        .trim_end_matches('/')
                        .to_string();
                    if !rel.is_empty() {
                        subs.insert(rel, mod_name);
                    }
                }
            }
        }
    }

    Ok(subs.into_iter().collect())
}

const MAX_DISPOSABLE_CACHE_SCAN_DEPTH: usize = 16;
const MAX_DISPOSABLE_CACHE_SCAN_ENTRIES: usize = 10_000;

fn is_python_bytecode_filename(name: &str) -> bool {
    name.ends_with(".pyc") || name.ends_with(".pyo")
}

fn verify_disposable_bytecode_dir_recursive(
    dir_path: &Path,
    remaining_depth: usize,
    entries_seen: &mut usize,
    max_entries: usize,
) -> bool {
    if remaining_depth == 0 {
        return false;
    }
    let Ok(read_dir) = std::fs::read_dir(dir_path) else {
        return false;
    };
    for entry_res in read_dir {
        let Ok(entry) = entry_res else {
            return false;
        };
        *entries_seen += 1;
        if *entries_seen > max_entries {
            return false;
        }
        let fname = entry.file_name();
        let Some(name_str) = fname.to_str() else {
            return false;
        };
        if name_str == ".git" {
            return false;
        }
        let path = entry.path();
        let Ok(meta) = std::fs::symlink_metadata(&path) else {
            return false;
        };
        let ft = meta.file_type();
        if ft.is_symlink() {
            return false;
        }
        if ft.is_dir() {
            if !verify_disposable_bytecode_dir_recursive(
                &path,
                remaining_depth - 1,
                entries_seen,
                max_entries,
            ) {
                return false;
            }
        } else if ft.is_file() {
            if !is_python_bytecode_filename(name_str) {
                return false;
            }
        } else {
            return false;
        }
    }
    true
}

/// Return true ONLY when an ignored (`!! `) porcelain entry in a submodule is strictly
/// disposable Python bytecode: either a `__pycache__/` directory containing exclusively regular
/// non-symlink `*.pyc`/`*.pyo` files (and subdirectories containing only such files) or a
/// standalone regular non-symlink `*.pyc`/`*.pyo` file. Any regular-file namesake (`__pycache__`),
/// other ignored directory/file (including `.pytest_cache`/`.ruff_cache`/`.mypy_cache`), symlink,
/// nested `.git`, or scan error/cap overflow returns false (fail closed).
fn is_disposable_submodule_cache_entry(
    repo_dir: &Path,
    raw_rel: &str,
    entries_seen: &mut usize,
    max_entries: usize,
) -> bool {
    if raw_rel.is_empty() || raw_rel.starts_with('/') {
        return false;
    }
    let has_trailing_slash = raw_rel.ends_with('/');
    let rel_clean = raw_rel.trim_end_matches('/');
    if rel_clean.is_empty() {
        return false;
    }
    let parts: Vec<&str> = rel_clean.split('/').collect();
    if parts
        .iter()
        .any(|p| p.is_empty() || *p == "." || *p == ".." || *p == ".git")
    {
        return false;
    }

    *entries_seen += 1;
    if *entries_seen > max_entries {
        return false;
    }

    let mut cur = repo_dir.to_path_buf();
    for (idx, part) in parts.iter().enumerate() {
        cur.push(part);
        let Ok(meta) = std::fs::symlink_metadata(&cur) else {
            return false;
        };
        let ft = meta.file_type();
        if ft.is_symlink() {
            return false;
        }
        let is_leaf = idx + 1 == parts.len();
        if !is_leaf && !ft.is_dir() {
            return false;
        }
        if is_leaf {
            if ft.is_dir() {
                if *part == "__pycache__" {
                    return verify_disposable_bytecode_dir_recursive(
                        &cur,
                        MAX_DISPOSABLE_CACHE_SCAN_DEPTH,
                        entries_seen,
                        max_entries,
                    );
                }
                return false;
            }
            if ft.is_file() && !has_trailing_slash {
                return is_python_bytecode_filename(part);
            }
            return false;
        }
    }
    false
}

/// Filter strictly disposable ignored Python bytecode (`__pycache__/*.pyc|.pyo` and standalone
/// `*.pyc|.pyo`) out of `git status --porcelain=v1 -z` output for a submodule. Every modified,
/// staged, untracked (`??`), renamed/copied, malformed, or non-bytecode ignored entry is
/// preserved verbatim so removal fails closed.
fn filter_non_disposable_submodule_porcelain(repo_dir: &Path, stdout: &[u8]) -> Vec<u8> {
    filter_non_disposable_submodule_porcelain_with_cap(
        repo_dir,
        stdout,
        MAX_DISPOSABLE_CACHE_SCAN_ENTRIES,
    )
}

fn filter_non_disposable_submodule_porcelain_with_cap(
    repo_dir: &Path,
    stdout: &[u8],
    max_entries: usize,
) -> Vec<u8> {
    let mut blocking = Vec::new();
    let mut entries_seen = 0usize;
    let mut iter = stdout.split(|&b| b == 0);
    while let Some(entry) = iter.next() {
        if entry.is_empty() {
            continue;
        }
        if entry.len() < 3 {
            blocking.extend_from_slice(entry);
            blocking.push(0);
            continue;
        }
        let x = entry[0];
        let y = entry[1];
        if matches!(x, b'R' | b'C') || matches!(y, b'R' | b'C') {
            blocking.extend_from_slice(entry);
            blocking.push(0);
            if let Some(orig) = iter.next() {
                blocking.extend_from_slice(orig);
                blocking.push(0);
            }
            continue;
        }
        if &entry[..3] == b"!! " && entries_seen < max_entries {
            if let Ok(rel_str) = std::str::from_utf8(&entry[3..]) {
                if is_disposable_submodule_cache_entry(
                    repo_dir,
                    rel_str,
                    &mut entries_seen,
                    max_entries,
                ) {
                    continue;
                }
            }
        }
        blocking.extend_from_slice(entry);
        blocking.push(0);
    }
    blocking
}

fn summarize_porcelain_changes(stdout: &[u8]) -> String {
    let mut staged = 0usize;
    let mut modified = 0usize;
    let mut untracked = 0usize;
    let mut ignored = 0usize;
    let mut sample: Vec<String> = Vec::new();
    let mut iter = stdout.split(|&b| b == 0);
    while let Some(entry) = iter.next() {
        if entry.len() < 3 {
            continue;
        }
        let x = entry[0] as char;
        let y = entry[1] as char;
        if matches!(x, 'R' | 'C') || matches!(y, 'R' | 'C') {
            let _ = iter.next();
        }
        let path_part = String::from_utf8_lossy(&entry[3..]).to_string();
        if x == '?' && y == '?' {
            untracked += 1;
        } else if x == '!' && y == '!' {
            ignored += 1;
        } else {
            if x != ' ' && x != '?' && x != '!' {
                staged += 1;
            }
            if y != ' ' && y != '?' && y != '!' {
                modified += 1;
            }
        }
        if sample.len() < 4 {
            sample.push(format!("{x}{y} {path_part}"));
        }
    }
    let mut kinds = Vec::new();
    if staged > 0 {
        kinds.push(format!("{staged} staged"));
    }
    if modified > 0 {
        kinds.push(format!("{modified} modified"));
    }
    if untracked > 0 {
        kinds.push(format!("{untracked} untracked"));
    }
    if ignored > 0 {
        kinds.push(format!("{ignored} ignored"));
    }
    if kinds.is_empty() {
        kinds.push("uncommitted changes".to_string());
    }
    if sample.is_empty() {
        kinds.join(", ")
    } else {
        format!("{} ({})", kinds.join(", "), sample.join("; "))
    }
}

/// Read exact gitlink commit recorded in `HEAD` of `dir` for `sub_rel` using fail-closed
/// `git ls-tree -z HEAD -- <sub_rel>` (distinguishes genuine absence from git errors, Review #175 I3).
fn recorded_submodule_sha_in_head(dir: &Path, sub_rel: &str) -> Result<Option<String>> {
    let out = run_git_readonly(dir, &["ls-tree", "-z", "HEAD", "--", sub_rel])?;
    for entry in out.stdout.split(|&b| b == 0) {
        if entry.is_empty() {
            continue;
        }
        let Some(tab_pos) = entry.iter().position(|&b| b == b'\t') else {
            continue;
        };
        let path = std::str::from_utf8(&entry[tab_pos + 1..])
            .unwrap_or("")
            .trim_end_matches('/');
        if path != sub_rel {
            continue;
        }
        let meta = std::str::from_utf8(&entry[..tab_pos]).unwrap_or("");
        let mut parts = meta.split_whitespace();
        let mode = parts.next().unwrap_or("");
        let obj_type = parts.next().unwrap_or("");
        let sha = parts.next().unwrap_or("");
        if mode == "160000" && obj_type == "commit" && !sha.is_empty() {
            return Ok(Some(sha.to_string()));
        }
    }
    Ok(None)
}

/// Verify exact submodule checkout root (`--show-toplevel`) and exact gitdir identity
/// (`--absolute-git-dir`) inside the parent checkout / owning repo's module tree (Review #176 I2).
/// Returns the canonicalized submodule gitdir.
fn verify_submodule_confinement(
    parent_dir: &Path,
    sub_dir: &Path,
    owner_repo: &Path,
    sub_rel: &str,
    sub_mod_name: &str,
    full_rel: &str,
) -> Result<PathBuf> {
    if Path::new(sub_mod_name)
        .components()
        .any(|c| matches!(c, std::path::Component::ParentDir | std::path::Component::RootDir))
    {
        bail!(
            "refusing removal: submodule '{full_rel}' has unsafe module name '{sub_mod_name}'"
        );
    }
    let canon_parent = parent_dir.canonicalize().with_context(|| {
        format!(
            "failed canonicalizing parent '{}' for submodule '{full_rel}'",
            parent_dir.display()
        )
    })?;
    let canon_sub = sub_dir.canonicalize().with_context(|| {
        format!(
            "failed canonicalizing submodule '{full_rel}' at '{}'",
            sub_dir.display()
        )
    })?;
    if !canon_sub.starts_with(&canon_parent) || canon_sub == canon_parent {
        bail!(
            "refusing removal: submodule '{full_rel}' ({}) escapes outside parent worktree ({})",
            canon_sub.display(),
            canon_parent.display()
        );
    }

    // Exact checkout root check: `git rev-parse --show-toplevel` MUST equal `canon_sub` exactly!
    let top_out = run_git_readonly(&canon_sub, &["rev-parse", "--show-toplevel"])?;
    let top_raw = String::from_utf8_lossy(&top_out.stdout).trim().to_string();
    let canon_top = Path::new(&top_raw).canonicalize().with_context(|| {
        format!(
            "failed canonicalizing --show-toplevel '{}' for submodule '{full_rel}'",
            top_raw
        )
    })?;
    if canon_top != canon_sub {
        bail!(
            "refusing removal: submodule '{full_rel}' --show-toplevel ({}) does not match exact checkout path ({})",
            canon_top.display(),
            canon_sub.display()
        );
    }

    // Exact gitdir identity check: must be either embedded `<canon_sub>/.git`, or the exact
    // expected module dir `<parent_gitdir>/modules/<sub_mod_name>` (or `<sub_rel>`), or
    // `<owner_git>/modules/<full_rel>` (when git shares top-level modules).
    let parent_gitdir_out = run_git_readonly(&canon_parent, &["rev-parse", "--absolute-git-dir"])?;
    let canon_parent_gitdir = Path::new(String::from_utf8_lossy(&parent_gitdir_out.stdout).trim())
        .canonicalize()
        .with_context(|| {
            format!(
                "failed canonicalizing parent gitdir for submodule '{full_rel}'"
            )
        })?;

    let gitdir_out = run_git_readonly(&canon_sub, &["rev-parse", "--absolute-git-dir"])?;
    let gitdir_raw = String::from_utf8_lossy(&gitdir_out.stdout).trim().to_string();
    if gitdir_raw.is_empty() {
        bail!("refusing removal: submodule '{full_rel}' resolved an empty gitdir");
    }
    let canon_gitdir = Path::new(&gitdir_raw).canonicalize().with_context(|| {
        format!(
            "failed canonicalizing gitdir '{}' for submodule '{full_rel}'",
            gitdir_raw
        )
    })?;
    let canon_owner_git = owner_repo.join(".git").canonicalize().with_context(|| {
        format!(
            "failed canonicalizing owning repo .git dir for '{}'",
            owner_repo.display()
        )
    })?;

    let expected_embedded = canon_sub.join(".git");
    let expected_in_parent_by_name = canon_parent_gitdir.join("modules").join(sub_mod_name);
    let expected_in_parent_by_rel = canon_parent_gitdir.join("modules").join(sub_rel);
    let expected_in_owner_by_full = canon_owner_git.join("modules").join(full_rel);
    let expected_in_owner_by_name = canon_owner_git.join("modules").join(sub_mod_name);

    let exact_match = canon_gitdir == expected_embedded
        || canon_gitdir == expected_in_parent_by_name
        || canon_gitdir == expected_in_parent_by_rel
        || canon_gitdir == expected_in_owner_by_full
        || canon_gitdir == expected_in_owner_by_name;
    if !exact_match {
        bail!(
            "refusing removal: submodule '{full_rel}' gitdir ({}) does not match exact expected module gitdir (parent modules: {}, embedded: {})",
            canon_gitdir.display(),
            expected_in_parent_by_name.display(),
            expected_embedded.display()
        );
    }
    Ok(canon_gitdir)
}

/// Resolve and independently verify confinement of the external owning repo's submodule gitdir
/// candidate for offline durable-retention checks (Review #176 I2+I3, Review #179 I2).
///
/// Verifies EVERY path component of `<owner_repo>/.git/modules/<sub_mod_chain>` via
/// `symlink_metadata` (rejecting any symlink, non-directory, or non-`Normal` / `..` component)
/// BEFORE canonicalizing, proving independent module-store confinement prior to canonicalization!
fn resolve_external_owner_module_gitdir(
    owner_repo: &Path,
    sub_mod_chain: &[String],
    current_sub_gitdir: &Path,
) -> Option<PathBuf> {
    if sub_mod_chain.is_empty() {
        return None;
    }
    let owner_git = owner_repo.join(".git");
    let owner_git_meta = std::fs::symlink_metadata(&owner_git).ok()?;
    if owner_git_meta.file_type().is_symlink() || !owner_git_meta.is_dir() {
        return None;
    }
    let modules_root = owner_git.join("modules");
    let modules_meta = std::fs::symlink_metadata(&modules_root).ok()?;
    if modules_meta.file_type().is_symlink() || !modules_meta.is_dir() {
        return None;
    }

    // Walk every single component under `<owner_repo>/.git/modules` and prove it is a real,
    // non-symlink directory with zero `..`/root/curdir traversal BEFORE calling `canonicalize()`.
    let mut candidate = modules_root.clone();
    for (idx, seg) in sub_mod_chain.iter().enumerate() {
        if seg.is_empty() {
            return None;
        }
        if idx > 0 {
            candidate = candidate.join("modules");
            let m = std::fs::symlink_metadata(&candidate).ok()?;
            if m.file_type().is_symlink() || !m.is_dir() {
                return None;
            }
        }
        let mut saw_component = false;
        for comp in Path::new(seg).components() {
            match comp {
                std::path::Component::Normal(part) => {
                    saw_component = true;
                    candidate = candidate.join(part);
                    let m = std::fs::symlink_metadata(&candidate).ok()?;
                    if m.file_type().is_symlink() || !m.is_dir() {
                        return None;
                    }
                }
                _ => return None,
            }
        }
        if !saw_component {
            return None;
        }
    }

    let canon_modules_root = modules_root.canonicalize().ok()?;
    let canon_cand = candidate.canonicalize().ok()?;
    // Must stay strictly inside `<owner_repo>/.git/modules` AND be distinct from this worktree's
    // own submodule gitdir (otherwise it is NOT an external backup!).
    if !canon_cand.starts_with(&canon_modules_root)
        || canon_cand == canon_modules_root
        || canon_cand == current_sub_gitdir
    {
        return None;
    }
    Some(canon_cand)
}

fn verify_checkout_tree_recursive(
    dir: &Path,
    owner_repo: &Path,
    rel_prefix: Option<&str>,
    mod_chain: &[String],
    current_sub_gitdir: Option<&Path>,
    parent_recorded_sha: Option<&str>,
    found_submodules: &mut bool,
) -> Result<()> {
    let label = match rel_prefix {
        None => format!("worktree {}", dir.display()),
        Some(rel) => format!("submodule '{rel}'"),
    };

    // 1. Recurse into all direct submodules FIRST so any dirty/stash/local-commit inside a
    //    nested submodule reports the exact deepest submodule path!
    let direct_subs = discover_direct_submodules(dir)?;
    if !direct_subs.is_empty() {
        *found_submodules = true;
    }
    for (sub_rel, sub_mod_opt) in direct_subs {
        let sub_mod_name = sub_mod_opt.unwrap_or_else(|| sub_rel.clone());
        let full_rel = match rel_prefix {
            None => sub_rel.clone(),
            Some(p) => format!("{p}/{sub_rel}"),
        };
        let mut child_chain = mod_chain.to_vec();
        child_chain.push(sub_mod_name.clone());

        let sub_dir = dir.join(&sub_rel);
        // Distinguish genuine absence (`NotFound`) from I/O errors or symlinked submodule dirs (I3)
        let sub_meta = match std::fs::symlink_metadata(&sub_dir) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => {
                bail!(
                    "failed inspecting submodule directory '{full_rel}' ({}): {e}",
                    sub_dir.display()
                );
            }
            Ok(m) => m,
        };
        if sub_meta.file_type().is_symlink() {
            bail!(
                "refusing removal: submodule path '{full_rel}' ({}) is a symlink",
                sub_dir.display()
            );
        }
        if !sub_meta.is_dir() {
            bail!(
                "refusing removal: submodule path '{full_rel}' ({}) is not a directory",
                sub_dir.display()
            );
        }

        let sub_git = sub_dir.join(".git");
        match std::fs::symlink_metadata(&sub_git) {
            Ok(git_meta) => {
                if git_meta.file_type().is_symlink() {
                    bail!(
                        "refusing removal: submodule '{full_rel}' .git ({}) is a symlink",
                        sub_git.display()
                    );
                }
                let sub_canon_gitdir = verify_submodule_confinement(
                    dir,
                    &sub_dir,
                    owner_repo,
                    &sub_rel,
                    &sub_mod_name,
                    &full_rel,
                )?;
                let recorded_sha = recorded_submodule_sha_in_head(dir, &sub_rel)?;
                verify_checkout_tree_recursive(
                    &sub_dir,
                    owner_repo,
                    Some(&full_rel),
                    &child_chain,
                    Some(&sub_canon_gitdir),
                    recorded_sha.as_deref(),
                    found_submodules,
                )?;
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                // Uninitialized submodule dir must be empty; refuse if files exist inside it!
                let mut entries = std::fs::read_dir(&sub_dir).with_context(|| {
                    format!(
                        "failed inspecting uninitialized submodule directory '{}'",
                        sub_dir.display()
                    )
                })?;
                if entries.next().transpose()?.is_some() {
                    bail!(
                        "refusing removal: uninitialized submodule '{full_rel}' contains files in {} (pass --force to discard)",
                        sub_dir.display()
                    );
                }
            }
            Err(e) => {
                bail!(
                    "failed inspecting submodule .git for '{full_rel}' ({}): {e}",
                    sub_git.display()
                );
            }
        }
    }

    // The root checkout's own changes and commits are archived (bundle + patch) before removal (#73);
    // only submodule work, whose private gitdir is deleted with the worktree, is checked here.
    if rel_prefix.is_none() {
        return Ok(());
    }

    // 2. Check modified, staged, untracked, AND ignored untracked files (fail-closed; NEVER
    //    ignores submodules, and includes `--ignored=matching` per Review #175 I1 because
    //    `git worktree remove --force` deletes ignored untracked files too!).
    //    Strictly disposable ignored Python bytecode (`__pycache__/*.pyc|.pyo` and standalone
    //    `*.pyc`/`*.pyo`) is filtered out (#1777) while every modified, staged, untracked, or
    //    non-bytecode ignored file/directory still fails closed.
    let status_out = run_git_readonly(
        dir,
        &[
            "status",
            "--porcelain=v1",
            "-z",
            "--untracked-files=all",
            "--ignored=matching",
            "--ignore-submodules=none",
        ],
    )?;
    let blocking_status = filter_non_disposable_submodule_porcelain(dir, &status_out.stdout);
    if !blocking_status.is_empty() {
        let summary = summarize_porcelain_changes(&blocking_status);
        bail!(
            "refusing removal: {label} has uncommitted/untracked/ignored files: {summary} (commit/clean or pass --force)"
        );
    }

    // 3. Check stashes (`git stash list` non-empty). Note [N1]: linked superproject worktrees
    //    share the owning repo's `refs/stash`, whereas initialized submodules store worktree-private
    //    `refs/stash` entries that would be permanently deleted on worktree removal.
    let stash_out = run_git_readonly(dir, &["stash", "list"])?;
    let stash_count = String::from_utf8_lossy(&stash_out.stdout)
        .lines()
        .filter(|l| !l.trim().is_empty())
        .count();
    if stash_count > 0 {
        let scope_note = if rel_prefix.is_some() {
            "worktree-private submodule `refs/stash` entry(ies) that would be permanently lost"
        } else {
            "shared superproject `refs/stash` entry(ies)"
        };
        bail!(
            "refusing removal: {label} has {stash_count} {scope_note} (drop/apply stashes or pass --force)"
        );
    }

    // 4. Check local-only / externally-unretained commits & refs (Review #175 B1 + Review #176 I3)
    let head_sha = String::from_utf8_lossy(&run_git_readonly(dir, &["rev-parse", "HEAD"])?.stdout)
        .trim()
        .to_string();
    if head_sha.is_empty() {
        bail!("refusing removal: {label} has empty HEAD");
    }

    if rel_prefix.is_some() {
        // Submodule gitdir lives privately inside this worktree and is deleted on removal!
        if let Some(expected_sha) = parent_recorded_sha {
            if head_sha != expected_sha {
                bail!(
                    "refusing removal: {label} HEAD ({head_sha}) differs from parent recorded commit ({expected_sha}); local-only submodule commit would be lost (push/commit or pass --force)"
                );
            }
        }

        // Check EVERY local branch tip (`--branches`) AND `HEAD` against genuine external
        // retention (`--remotes`, or durable external ref reachability in the owning repo's
        // independent `.git/modules/...` store when offline).
        //
        // - Review #175 B1: NEVER put checkout-local `--tags` on the `--not` side — a private
        //   local tag MUST NOT count as external retention for an unpushed commit on HEAD or a
        //   local branch.
        // - Item #621: Do NOT put `--tags` on the positive side either. Git has no separate
        //   `refs/remotes/*/tags/*` namespace — fetched upstream tags land directly in
        //   `refs/tags/*`. Upstream tags pointing to off-branch release commits (e.g. annotated
        //   tag `v2.4.0` on a commit not reachable from `origin/main`), retagged upstream tags
        //   whose old local ref still points at an orphaned commit, or tags from deleted release
        //   branches are not reachable from `--remotes` and would otherwise make every clean
        //   worktree look live to `worktree remove` and `gc`. Tradeoff: a commit pointed to ONLY
        //   by a bare local tag (not on HEAD and not on any `refs/heads/*` branch) is not flagged
        //   because Git cannot distinguish bare local tags from upstream fetched/retagged/deleted
        //   tags offline.
        let remotes_out = run_git_readonly(dir, &["for-each-ref", "refs/remotes"])?;
        let has_remote_refs = !String::from_utf8_lossy(&remotes_out.stdout).trim().is_empty();
        if has_remote_refs {
            let unpushed_out = run_git_readonly(
                dir,
                &["rev-list", "--branches", "HEAD", "--not", "--remotes"],
            )?;
            let unpushed: Vec<String> = String::from_utf8_lossy(&unpushed_out.stdout)
                .lines()
                .map(str::trim)
                .filter(|l| !l.is_empty())
                .map(str::to_string)
                .collect();
            if !unpushed.is_empty() {
                bail!(
                    "refusing removal: {label} has {} local-only commit(s) (on HEAD or local branch) not reachable from any remote-tracking ref (e.g. {}) (push or pass --force)",
                    unpushed.len(),
                    unpushed[0]
                );
            }
        } else {
            // Review #176 (I3) + Item #621: Offline submodule with no remote-tracking refs. Mere
            // `cat-file -e` object existence does NOT prove durable retention (loose/unreachable
            // objects can be GC'd). Require every local commit (HEAD and local branches; skip
            // `refs/tags` for the same Item #621 upstream-tag reason as the online check) to be
            // durably REACHABLE from an external branch/remote/tag ref in the independent owning
            // module store!
            let cur_gitdir = current_sub_gitdir.ok_or_else(|| {
                anyhow::anyhow!("internal error: missing canonical gitdir for {label}")
            })?;
            let owner_mod = resolve_external_owner_module_gitdir(owner_repo, mod_chain, cur_gitdir)
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "refusing removal: {label} has no remote-tracking refs and no independent external module store in {} (pass --force to discard)",
                        owner_repo.join(".git/modules").display()
                    )
                })?;

            let refs_out = run_git_readonly(
                dir,
                &[
                    "for-each-ref",
                    "--format=%(objectname)^{commit} %(refname)",
                    "refs/heads",
                ],
            )?;
            let mut to_check: Vec<(String, String)> = vec![(head_sha.clone(), "HEAD".to_string())];
            for line in String::from_utf8_lossy(&refs_out.stdout).lines() {
                if let Some((obj_spec, refname)) = line.trim().split_once(' ') {
                    let resolved_commit = run_git_readonly(dir, &["rev-parse", "--verify", obj_spec])?;
                    let sha = String::from_utf8_lossy(&resolved_commit.stdout)
                        .trim()
                        .to_string();
                    if !sha.is_empty() {
                        to_check.push((sha, refname.to_string()));
                    }
                }
            }
            for (sha, refname) in to_check {
                // Verify `<sha>` is a commit in `owner_mod` AND is durably reachable from at least
                // one external branch/remote/tag ref in `owner_mod` (`rev-list --max-count=1 <sha>
                // --not --branches --remotes --tags` must succeed AND output 0 lines!).
                let reach_out = Command::new("git")
                    .env("GIT_OPTIONAL_LOCKS", "0")
                    .arg("--git-dir")
                    .arg(&owner_mod)
                    .args([
                        "rev-list",
                        "--max-count=1",
                        &sha,
                        "--not",
                        "--branches",
                        "--remotes",
                        "--tags",
                    ])
                    .output()
                    .with_context(|| {
                        format!(
                            "failed checking durable external reachability in {}",
                            owner_mod.display()
                        )
                    })?;
                let durably_retained = reach_out.status.success()
                    && String::from_utf8_lossy(&reach_out.stdout).trim().is_empty();
                if !durably_retained {
                    bail!(
                        "refusing removal: {label} ref '{refname}' ({sha}) has no remote-tracking refs and is not durably reachable from any external ref in {} (pass --force to discard)",
                        owner_mod.display()
                    );
                }
            }
        }
    }

    Ok(())
}

/// Refuses when a submodule holds work that removal would lose (changes, stashes, local-only commits).
pub(crate) fn verify_submodules(wt: &Path, owner_repo: &Path) -> Result<()> {
    let mut found = false;
    verify_checkout_tree_recursive(wt, owner_repo, None, &[], None, None, &mut found)
}

pub(crate) fn owning_repo_for_worktree(wt: &Path) -> Option<PathBuf> {
    let out = Command::new("git")
        .env("GIT_OPTIONAL_LOCKS", "0")
        .arg("-C")
        .arg(wt)
        .args(["--git-dir=.git", "rev-parse", "--git-common-dir"])
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let raw = String::from_utf8_lossy(&out.stdout).trim().to_string();
    let common = if Path::new(&raw).is_absolute() {
        PathBuf::from(raw)
    } else {
        wt.join(raw)
    };
    let canon = common.canonicalize().unwrap_or(common);
    canon.parent().map(Path::to_path_buf)
}

pub(crate) fn resolve_worktree_target(ws: &Workspace, conn: &Connection, target: &str) -> Result<PathBuf> {
    // Review #175 (I2): Return the RAW path (without canonicalizing!) and check `symlink_metadata`
    // so `ensure_managed_task_worktree_path` can inspect and reject direct symlink inputs!
    let direct = PathBuf::from(target);
    if std::fs::symlink_metadata(&direct).is_ok() {
        return Ok(direct);
    }
    let mut stmt = conn.prepare("SELECT path FROM worktrees WHERE task_slug = ?1 OR path = ?1")?;
    let matches: Vec<String> = stmt
        .query_map(params![target], |r| r.get(0))?
        .filter_map(|r| r.ok())
        .collect();
    if matches.len() == 1 {
        return Ok(PathBuf::from(&matches[0]));
    }
    if matches.len() > 1 {
        bail!("ambiguous worktree slug '{}': matches {:?}", target, matches);
    }
    // Check under peers/<peer>/tasks/<slug>
    for peer in ws.config.peers.keys() {
        let candidate = ws.peer_tasks_dir(peer).join(target);
        if std::fs::symlink_metadata(&candidate).is_ok() {
            return Ok(candidate);
        }
    }
    bail!("worktree '{}' not found", target);
}

#[derive(Debug, Clone)]
pub struct GitWorktreeInfo {
    pub path: String,
    pub head: String,
    pub branch: Option<String>,
}

pub fn parse_git_worktrees(repo_root: &Path) -> Result<Vec<GitWorktreeInfo>> {
    let out = Command::new("git")
        .env("GIT_OPTIONAL_LOCKS", "0")
        .arg("-C")
        .arg(repo_root)
        .args(["worktree", "list", "--porcelain"])
        .output()
        .context("failed running git worktree list")?;
    if !out.status.success() {
        return Ok(Vec::new());
    }
    let text = String::from_utf8_lossy(&out.stdout);
    let mut list = Vec::new();
    let mut cur: Option<GitWorktreeInfo> = None;
    for line in text.lines() {
        if let Some(path) = line.strip_prefix("worktree ") {
            if let Some(prev) = cur.take() {
                list.push(prev);
            }
            cur = Some(GitWorktreeInfo {
                path: path.trim().to_string(),
                head: String::new(),
                branch: None,
            });
        } else if let Some(head) = line.strip_prefix("HEAD ") {
            if let Some(ref mut c) = cur {
                c.head = head.trim().to_string();
            }
        } else if let Some(branch) = line.strip_prefix("branch ") {
            if let Some(ref mut c) = cur {
                let b = branch.trim();
                c.branch = Some(b.strip_prefix("refs/heads/").unwrap_or(b).to_string());
            }
        }
    }
    if let Some(last) = cur {
        list.push(last);
    }
    Ok(list)
}

fn infer_peer_from_path(peers_dir: &Path, path: &Path) -> Option<String> {
    let rel = path.strip_prefix(peers_dir).ok()?;
    rel.components()
        .next()
        .and_then(|c| c.as_os_str().to_str())
        .map(str::to_string)
}

pub fn is_git_repo(dir: &Path) -> bool {
    dir.join(".git").exists()
}

pub fn is_worktree_dirty(dir: &Path) -> bool {
    if !dir.exists() {
        return false;
    }
    Command::new("git")
        .env("GIT_OPTIONAL_LOCKS", "0")
        .arg("-C")
        .arg(dir)
        .args(["--git-dir=.git", "status", "--porcelain", "--ignore-submodules=none"])
        .output()
        .map(|o| !o.status.success() || !o.stdout.is_empty())
        .unwrap_or(true)
}

pub fn is_ancestor(repo_root: &Path, commit: &str, target: &str) -> bool {
    Command::new("git")
        .env("GIT_OPTIONAL_LOCKS", "0")
        .arg("-C")
        .arg(repo_root)
        .args(["merge-base", "--is-ancestor", commit, target])
        .status()
        .map(|s| s.success())
        .unwrap_or(false)
}

pub fn resolve_base_ref(repo_root: &Path, branch: &str) -> String {
    let head_has_config = ref_has_file(repo_root, "HEAD", "peerswarm.toml");
    for candidate in [
        format!("origin/{branch}"),
        branch.to_string(),
        "HEAD".to_string(),
    ] {
        let ok = Command::new("git")
            .arg("-C")
            .arg(repo_root)
            .args(["rev-parse", "--verify", "--quiet", &candidate])
            .output()
            .map(|o| o.status.success())
            .unwrap_or(false);
        if !ok {
            continue;
        }
        if head_has_config
            && candidate != "HEAD"
            && !ref_has_file(repo_root, &candidate, "peerswarm.toml")
        {
            continue;
        }
        return candidate;
    }
    "HEAD".to_string()
}

fn ref_has_file(repo_root: &Path, git_ref: &str, path: &str) -> bool {
    Command::new("git")
        .arg("-C")
        .arg(repo_root)
        .args(["cat-file", "-e", &format!("{git_ref}:{path}")])
        .output()
        .map(|o| o.status.success())
        .unwrap_or(false)
}

fn run_post_create_hook(worktree: &Path, hook: &str) -> Result<()> {
    let status = Command::new("bash")
        .arg("-lc")
        .arg(hook)
        .current_dir(worktree)
        .status()
        .with_context(|| format!("failed running post_create_hook '{hook}'"))?;
    if !status.success() {
        bail!(
            "post_create_hook '{}' exited with {} in {}",
            hook,
            status,
            worktree.display()
        );
    }
    Ok(())
}

#[derive(Debug, Clone, Serialize)]
pub struct PeerMainSyncOutcome {
    pub peer_id: String,
    pub updated: bool,
    pub from_sha: Option<String>,
    pub to_sha: Option<String>,
    pub hook_ok: bool,
    pub note: String,
}

fn git_rev_parse_commit(dir: &Path, rev: &str) -> Option<String> {
    let out = Command::new("git")
        .env("GIT_OPTIONAL_LOCKS", "0")
        .arg("-C")
        .arg(dir)
        .args(["rev-parse", "--verify", "--quiet", &format!("{rev}^{{commit}}")])
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let sha = String::from_utf8_lossy(&out.stdout).trim().to_string();
    if sha.is_empty() {
        None
    } else {
        Some(sha)
    }
}

fn is_detached_head(dir: &Path) -> bool {
    Command::new("git")
        .env("GIT_OPTIONAL_LOCKS", "0")
        .arg("-C")
        .arg(dir)
        .args(["symbolic-ref", "--quiet", "HEAD"])
        .output()
        .map(|o| !o.status.success())
        .unwrap_or(false)
}

fn has_dirty_tracked_or_submodules(dir: &Path) -> bool {
    Command::new("git")
        .env("GIT_OPTIONAL_LOCKS", "0")
        .arg("-C")
        .arg(dir)
        .args([
            "status",
            "--porcelain",
            "--untracked-files=no",
            "--ignore-submodules=none",
        ])
        .output()
        .map(|o| !o.status.success() || !o.stdout.is_empty())
        .unwrap_or(true)
}

/// Safely fast-forward clean, detached `peers/<id>/main` coordinator worktrees to the latest
/// `origin/<integration_branch>` (or `<integration_branch>`) commit so non-master coordinators
/// never drift onto stale `AGENTS.md` / `SKILL.md` rules across merges.
///
/// Fail-closed invariants:
/// - Skips peers in `skip_busy_peers` (only touches `idle`/`waiting` coordinators).
/// - Skips any worktree on a named branch (requires detached `HEAD`).
/// - Skips any worktree with modified/staged tracked files or dirty submodules (untracked files
///   are preserved, and `git checkout --detach` refuses if any untracked file would be overwritten).
/// - Fast-forward only (`merge-base --is-ancestor HEAD target`); never rewinds or switches sideways.
/// - Re-runs `worktrees.post_create_hook` (if configured) after checkout to keep submodules synced.
pub fn sync_peer_main_worktrees(
    ws: &Workspace,
    skip_busy_peers: &HashSet<String>,
) -> Vec<PeerMainSyncOutcome> {
    let mut outcomes = Vec::new();
    if !is_git_repo(&ws.repo_root) {
        return outcomes;
    }
    let base_ref = resolve_base_ref(&ws.repo_root, &ws.config.project.integration_branch);
    let Some(target_sha) = git_rev_parse_commit(&ws.repo_root, &base_ref) else {
        return outcomes;
    };

    for peer_id in ws.config.peers.keys() {
        let peer_main = ws.peer_main_worktree(peer_id);
        if !peer_main.join(".git").exists() {
            continue;
        }
        let Some(head_sha) = git_rev_parse_commit(&peer_main, "HEAD") else {
            continue;
        };
        if head_sha == target_sha {
            continue;
        }
        if skip_busy_peers.contains(peer_id) {
            outcomes.push(PeerMainSyncOutcome {
                peer_id: peer_id.clone(),
                updated: false,
                from_sha: Some(head_sha),
                to_sha: Some(target_sha.clone()),
                hook_ok: true,
                note: "skipped: peer currently busy".to_string(),
            });
            continue;
        }
        if !is_detached_head(&peer_main) {
            outcomes.push(PeerMainSyncOutcome {
                peer_id: peer_id.clone(),
                updated: false,
                from_sha: Some(head_sha),
                to_sha: Some(target_sha.clone()),
                hook_ok: true,
                note: "skipped: HEAD is on a named branch".to_string(),
            });
            continue;
        }
        if !is_ancestor(&ws.repo_root, &head_sha, &target_sha) {
            outcomes.push(PeerMainSyncOutcome {
                peer_id: peer_id.clone(),
                updated: false,
                from_sha: Some(head_sha),
                to_sha: Some(target_sha.clone()),
                hook_ok: true,
                note: format!("skipped: HEAD is not an ancestor of {base_ref}"),
            });
            continue;
        }
        if has_dirty_tracked_or_submodules(&peer_main) {
            outcomes.push(PeerMainSyncOutcome {
                peer_id: peer_id.clone(),
                updated: false,
                from_sha: Some(head_sha),
                to_sha: Some(target_sha.clone()),
                hook_ok: true,
                note: "skipped: dirty tracked files or submodules".to_string(),
            });
            continue;
        }

        let co = Command::new("git")
            .arg("-C")
            .arg(&peer_main)
            .args(["checkout", "--detach", "--quiet", &target_sha])
            .output();
        match co {
            Ok(o) if o.status.success() => {
                let mut hook_ok = true;
                let mut note = format!(
                    "fast-forwarded {} -> {} ({base_ref})",
                    &head_sha[..head_sha.len().min(10)],
                    &target_sha[..target_sha.len().min(10)]
                );
                if let Some(hook) = &ws.config.worktrees.post_create_hook {
                    if let Err(err) = run_post_create_hook(&peer_main, hook) {
                        hook_ok = false;
                        note.push_str(&format!("; post_create_hook warning: {err}"));
                    }
                }
                outcomes.push(PeerMainSyncOutcome {
                    peer_id: peer_id.clone(),
                    updated: true,
                    from_sha: Some(head_sha),
                    to_sha: Some(target_sha.clone()),
                    hook_ok,
                    note,
                });
            }
            Ok(o) => {
                let stderr = String::from_utf8_lossy(&o.stderr).trim().to_string();
                outcomes.push(PeerMainSyncOutcome {
                    peer_id: peer_id.clone(),
                    updated: false,
                    from_sha: Some(head_sha),
                    to_sha: Some(target_sha.clone()),
                    hook_ok: false,
                    note: format!("checkout failed: {stderr}"),
                });
            }
            Err(err) => {
                outcomes.push(PeerMainSyncOutcome {
                    peer_id: peer_id.clone(),
                    updated: false,
                    from_sha: Some(head_sha),
                    to_sha: Some(target_sha.clone()),
                    hook_ok: false,
                    note: format!("failed spawning git checkout: {err}"),
                });
            }
        }
    }

    outcomes
}

fn validate_slug(slug: &str) -> Result<()> {
    if slug.is_empty()
        || slug.len() > 80
        || !slug
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.')
        || slug.starts_with('.')
        || slug.contains("..")
    {
        bail!("invalid task slug '{}': use [A-Za-z0-9._-]", slug);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_resolve_external_owner_module_gitdir_rejects_intermediate_symlinks_and_dotdot() {
        let tmp = tempfile::tempdir().unwrap();
        let owner = tmp.path().join("owner");
        let real_nested = owner.join(".git/modules/sub-a/modules/inner");
        let other_sub = owner.join(".git/modules/other-sub");
        let current_gitdir = tmp.path().join("wt-gitdir");
        std::fs::create_dir_all(&real_nested).unwrap();
        std::fs::create_dir_all(&other_sub).unwrap();
        std::fs::create_dir_all(&current_gitdir).unwrap();

        // 1. Valid real non-symlink nested module path -> accepted!
        let ok = resolve_external_owner_module_gitdir(
            &owner,
            &["sub-a".to_string(), "inner".to_string()],
            &current_gitdir,
        );
        assert_eq!(ok, Some(real_nested.canonicalize().unwrap()));

        // 2. `..` or absolute segment -> rejected before canonicalize!
        assert!(resolve_external_owner_module_gitdir(
            &owner,
            &["../other-sub".to_string()],
            &current_gitdir,
        )
        .is_none());
        assert!(resolve_external_owner_module_gitdir(
            &owner,
            &["/tmp".to_string()],
            &current_gitdir,
        )
        .is_none());

        // 3. Intermediate symlink inside `.git/modules` (even pointing inside `.git/modules`!) -> rejected!
        #[cfg(unix)]
        {
            let sym_parent = owner.join(".git/modules/sym-a");
            std::os::unix::fs::symlink(owner.join(".git/modules/sub-a"), &sym_parent).unwrap();
            assert!(
                resolve_external_owner_module_gitdir(
                    &owner,
                    &["sym-a".to_string(), "inner".to_string()],
                    &current_gitdir,
                )
                .is_none(),
                "intermediate symlink inside .git/modules must be rejected before canonicalize"
            );

            // Symlinked intermediate `modules` dir -> rejected!
            let sub_b = owner.join(".git/modules/sub-b");
            std::fs::create_dir_all(&sub_b).unwrap();
            std::os::unix::fs::symlink(owner.join(".git/modules/sub-a/modules"), sub_b.join("modules")).unwrap();
            assert!(
                resolve_external_owner_module_gitdir(
                    &owner,
                    &["sub-b".to_string(), "inner".to_string()],
                    &current_gitdir,
                )
                .is_none(),
                "symlinked intermediate `modules` dir must be rejected before canonicalize"
            );
        }
    }

    #[test]
    fn test_sync_peer_main_worktrees_fast_forwards_clean_detached_and_skips_dirty_busy_or_branch() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        std::fs::create_dir_all(&repo).unwrap();

        let git = |dir: &Path, args: &[&str]| {
            let out = Command::new("git")
                .arg("-C")
                .arg(dir)
                .env("GIT_AUTHOR_NAME", "Test")
                .env("GIT_AUTHOR_EMAIL", "test@example.com")
                .env("GIT_COMMITTER_NAME", "Test")
                .env("GIT_COMMITTER_EMAIL", "test@example.com")
                .args(args)
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "git {:?} in {} failed: {}",
                args,
                dir.display(),
                String::from_utf8_lossy(&out.stderr)
            );
            String::from_utf8_lossy(&out.stdout).trim().to_string()
        };

        git(&repo, &["init", "-b", "dev"]);
        std::fs::write(
            repo.join("peerswarm.toml"),
            "[project]\nname = \"sync-test\"\nintegration_branch = \"dev\"\nmaster = \"agy\"\n\n\
             [peers.agy]\ncli = \"agy\"\nvendor = \"google\"\nmodel = \"m\"\n\n\
             [peers.claude]\ncli = \"claude\"\nvendor = \"anthropic\"\nmodel = \"m\"\n\n\
             [peers.codex]\ncli = \"codex\"\nvendor = \"openai\"\nmodel = \"m\"\n\n\
             [peers.busy]\ncli = \"codex\"\nvendor = \"openai\"\nmodel = \"m\"\n",
        )
        .unwrap();
        std::fs::write(repo.join("AGENTS.md"), "v1 rules\n").unwrap();
        git(&repo, &["add", "."]);
        git(&repo, &["commit", "-m", "v1"]);
        let sha1 = git(&repo, &["rev-parse", "HEAD"]);

        let ws = Workspace::load_from_root(repo.clone()).unwrap();
        init_workspace(&ws, false).unwrap();

        // Advance `dev` to v2 in root repo.
        std::fs::write(repo.join("AGENTS.md"), "v2 rules with peerswarm ask\n").unwrap();
        git(&repo, &["add", "AGENTS.md"]);
        git(&repo, &["commit", "-m", "v2"]);
        let sha2 = git(&repo, &["rev-parse", "HEAD"]);

        // codex/main: clean detached + non-conflicting untracked note -> MUST fast-forward and keep note!
        std::fs::write(ws.peer_main_worktree("codex").join("local-note.md"), "keep me\n").unwrap();
        // claude/main: dirty tracked file -> MUST skip!
        std::fs::write(ws.peer_main_worktree("claude").join("AGENTS.md"), "local edit\n").unwrap();
        // agy/main: checked out on a named branch -> MUST skip!
        git(&ws.peer_main_worktree("agy"), &["checkout", "-b", "local-work"]);

        let mut busy = HashSet::new();
        busy.insert("busy".to_string());

        let outcomes = sync_peer_main_worktrees(&ws, &busy);
        let by_peer: BTreeMap<String, PeerMainSyncOutcome> = outcomes
            .into_iter()
            .map(|o| (o.peer_id.clone(), o))
            .collect();

        assert!(by_peer["codex"].updated, "clean detached codex/main should fast-forward: {:?}", by_peer["codex"]);
        assert_eq!(git(&ws.peer_main_worktree("codex"), &["rev-parse", "HEAD"]), sha2);
        assert_eq!(
            std::fs::read_to_string(ws.peer_main_worktree("codex").join("AGENTS.md")).unwrap(),
            "v2 rules with peerswarm ask\n"
        );
        assert_eq!(
            std::fs::read_to_string(ws.peer_main_worktree("codex").join("local-note.md")).unwrap(),
            "keep me\n"
        );

        assert!(!by_peer["claude"].updated);
        assert!(by_peer["claude"].note.contains("dirty"), "{:?}", by_peer["claude"]);
        assert_eq!(git(&ws.peer_main_worktree("claude"), &["rev-parse", "HEAD"]), sha1);

        assert!(!by_peer["agy"].updated);
        assert!(by_peer["agy"].note.contains("named branch"), "{:?}", by_peer["agy"]);
        assert_eq!(git(&ws.peer_main_worktree("agy"), &["rev-parse", "HEAD"]), sha1);

        assert!(!by_peer["busy"].updated);
        assert!(by_peer["busy"].note.contains("busy"), "{:?}", by_peer["busy"]);
        assert_eq!(git(&ws.peer_main_worktree("busy"), &["rev-parse", "HEAD"]), sha1);

        // Second pass when codex is already at sha2 -> no-op for codex (not even in outcomes).
        let outcomes2 = sync_peer_main_worktrees(&ws, &busy);
        assert!(
            outcomes2.iter().all(|o| o.peer_id != "codex"),
            "already-current peer/main should be a silent no-op"
        );
    }

    #[test]
    fn test_verify_submodules_ignores_disposable_pycache_and_tool_caches_but_blocks_real_files() {
        let tmp = tempfile::tempdir().unwrap();
        let git = |dir: &Path, args: &[&str]| {
            let out = Command::new("git")
                .arg("-C")
                .arg(dir)
                .env("GIT_AUTHOR_NAME", "Test")
                .env("GIT_AUTHOR_EMAIL", "test@example.com")
                .env("GIT_COMMITTER_NAME", "Test")
                .env("GIT_COMMITTER_EMAIL", "test@example.com")
                .args(args)
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "git {:?} in {} failed: {}",
                args,
                dir.display(),
                String::from_utf8_lossy(&out.stderr)
            );
            String::from_utf8_lossy(&out.stdout).trim().to_string()
        };

        // Create upstream bare submodule repo so remote-tracking retention succeeds.
        let sub_origin = tmp.path().join("sub-origin.git");
        let sub_seed = tmp.path().join("sub-seed");
        std::fs::create_dir_all(&sub_origin).unwrap();
        std::fs::create_dir_all(&sub_seed).unwrap();
        git(&sub_origin, &["init", "--bare", "-b", "main"]);
        git(&sub_seed, &["init", "-b", "main"]);
        std::fs::write(
            sub_seed.join(".gitignore"),
            "__pycache__\n*.pyc\n*.pyo\n.pytest_cache\n.ruff_cache\n.mypy_cache\n.env\n*.bin\nnotes.txt\n",
        )
        .unwrap();
        std::fs::create_dir_all(sub_seed.join("pkg")).unwrap();
        std::fs::write(sub_seed.join("pkg/mod.py"), "VALUE = 1\n").unwrap();
        git(&sub_seed, &["add", "."]);
        git(&sub_seed, &["commit", "-m", "initial sub"]);
        git(&sub_seed, &["remote", "add", "origin", sub_origin.to_str().unwrap()]);
        git(&sub_seed, &["push", "-u", "origin", "main"]);

        // Create superproject with the submodule and a linked worktree with initialized submodule.
        let owner = tmp.path().join("owner");
        std::fs::create_dir_all(&owner).unwrap();
        git(&owner, &["init", "-b", "dev"]);
        std::fs::write(owner.join("README.md"), "root\n").unwrap();
        git(&owner, &["add", "README.md"]);
        git(&owner, &["commit", "-m", "init root"]);
        git(
            &owner,
            &[
                "-c",
                "protocol.file.allow=always",
                "submodule",
                "add",
                sub_origin.to_str().unwrap(),
                "third_party/sub",
            ],
        );
        git(&owner, &["commit", "-m", "add submodule"]);

        let wt = tmp.path().join("wt-task");
        git(&owner, &["worktree", "add", "--detach", wt.to_str().unwrap(), "HEAD"]);
        git(
            &wt,
            &[
                "-c",
                "protocol.file.allow=always",
                "submodule",
                "update",
                "--init",
                "--recursive",
            ],
        );
        let sub_dir = wt.join("third_party/sub");

        // 1. Clean submodule passes.
        verify_submodules(&wt, &owner).expect("clean submodule should pass");

        // 2. Ignored __pycache__/foo.cpython-312.pyc + standalone *.pyo -> CLEAN!
        std::fs::create_dir_all(sub_dir.join("pkg/__pycache__")).unwrap();
        std::fs::write(sub_dir.join("pkg/__pycache__/foo.cpython-312.pyc"), b"pyc").unwrap();
        std::fs::write(sub_dir.join("pkg/bar.pyo"), b"pyo").unwrap();
        verify_submodules(&wt, &owner)
            .expect("disposable ignored Python bytecode should be treated as clean");

        // 2b. Ignored regular-file namesakes (__pycache__, .pytest_cache, .ruff_cache, .mypy_cache)
        //     and ignored tool-cache dirs containing arbitrary payloads MUST ALL fail closed!
        for namesake in ["__pycache__", ".pytest_cache", ".ruff_cache", ".mypy_cache"] {
            let p = sub_dir.join(namesake);
            std::fs::write(&p, b"real regular file payload").unwrap();
            let err = verify_submodules(&wt, &owner)
                .expect_err(&format!("ignored regular file named {namesake} must fail closed"));
            assert!(
                format!("{err:#}").contains(namesake),
                "error for {namesake} file should report it: {err:#}"
            );
            std::fs::remove_file(&p).unwrap();
        }
        for (dir_name, payload_file) in [
            (".pytest_cache", "weights.bin"),
            (".ruff_cache", "notes.txt"),
            (".mypy_cache", "notes.txt"),
        ] {
            let d = sub_dir.join(dir_name);
            std::fs::create_dir_all(&d).unwrap();
            std::fs::write(d.join(payload_file), b"unexpected payload").unwrap();
            let err = verify_submodules(&wt, &owner).expect_err(&format!(
                "ignored {dir_name}/{payload_file} must fail closed"
            ));
            assert!(
                format!("{err:#}").contains(dir_name),
                "error for {dir_name}/{payload_file} should report {dir_name}: {err:#}"
            );
            std::fs::remove_dir_all(&d).unwrap();
        }

        // 3. Real non-cache ignored files (.env, weights.bin, notes.txt) MUST fail closed!
        for real_ignored in [".env", "weights.bin", "notes.txt"] {
            let p = sub_dir.join(real_ignored);
            std::fs::write(&p, b"important data").unwrap();
            let err = verify_submodules(&wt, &owner)
                .expect_err(&format!("non-cache ignored file {real_ignored} must fail closed"));
            let msg = format!("{err:#}");
            assert!(
                msg.contains(real_ignored) && !msg.contains("__pycache__"),
                "error for {real_ignored} should report real file only: {msg}"
            );
            std::fs::remove_file(&p).unwrap();
        }

        // 4. Non-bytecode file hidden inside ignored __pycache__/ MUST fail closed!
        let hidden = sub_dir.join("pkg/__pycache__/weights.bin");
        std::fs::write(&hidden, b"secret").unwrap();
        let err_hidden = verify_submodules(&wt, &owner)
            .expect_err("non-bytecode file hidden inside __pycache__/ must fail closed");
        assert!(format!("{err_hidden:#}").contains("__pycache__"));
        std::fs::remove_file(&hidden).unwrap();

        // 5. Symlink inside ignored __pycache__/ MUST fail closed!
        #[cfg(unix)]
        {
            let sym = sub_dir.join("pkg/__pycache__/evil.pyc");
            std::os::unix::fs::symlink(sub_dir.join("pkg/mod.py"), &sym).unwrap();
            verify_submodules(&wt, &owner)
                .expect_err("symlink inside __pycache__/ must fail closed");
            std::fs::remove_file(&sym).unwrap();
        }

        // 6. Real untracked (non-ignored) file MUST fail closed!
        let untracked = sub_dir.join("scratch_untracked.py");
        std::fs::write(&untracked, b"print(1)\n").unwrap();
        let err_u = verify_submodules(&wt, &owner)
            .expect_err("real untracked file must fail closed");
        assert!(format!("{err_u:#}").contains("scratch_untracked.py"));
        std::fs::remove_file(&untracked).unwrap();

        // 7. Modified tracked file MUST fail closed!
        std::fs::write(sub_dir.join("pkg/mod.py"), "VALUE = 2\n").unwrap();
        let err_m = verify_submodules(&wt, &owner)
            .expect_err("modified tracked file must fail closed");
        assert!(format!("{err_m:#}").contains("pkg/mod.py"));
        std::fs::write(sub_dir.join("pkg/mod.py"), "VALUE = 1\n").unwrap();

        // 8. Non-ignored (untracked `??`) *.pyc MUST STILL fail closed!
        let untracked_pyc = b"?? pkg/__pycache__/foo.cpython-312.pyc\0";
        assert_eq!(
            filter_non_disposable_submodule_porcelain(&sub_dir, untracked_pyc),
            untracked_pyc,
            "untracked (non-ignored) bytecode must never be filtered out"
        );
        // 9. Nested `.git` hidden inside `__pycache__/` MUST fail closed!
        std::fs::create_dir_all(sub_dir.join("pkg/__pycache__/.git")).unwrap();
        verify_submodules(&wt, &owner)
            .expect_err("nested .git inside __pycache__ must fail closed");
        std::fs::remove_dir(sub_dir.join("pkg/__pycache__/.git")).unwrap();
        // 10. File-level ignored `!! pkg/__pycache__/foo.cpython-312.pyc` and rename preservation!
        let file_level_pyc = b"!! pkg/__pycache__/foo.cpython-312.pyc\0!! .env\0";
        assert_eq!(
            filter_non_disposable_submodule_porcelain(&sub_dir, file_level_pyc),
            b"!! .env\0",
            "file-level ignored .pyc should be filtered while non-cache ignored entry stays"
        );
        let rename_rec = b"R  pkg/new.py\0pkg/mod.py\0!! pkg/__pycache__/foo.cpython-312.pyc\0";
        assert_eq!(
            filter_non_disposable_submodule_porcelain(&sub_dir, rename_rec),
            b"R  pkg/new.py\0pkg/mod.py\0",
            "rename porcelain pair must be preserved intact while filtering trailing disposable cache"
        );
        // 11. Global scan cap charges each root AND stops probing once exhausted.
        for d in ["r1/__pycache__", "r2/__pycache__", "r3/__pycache__", "r4/__pycache__"] {
            std::fs::create_dir_all(sub_dir.join(d)).unwrap();
        }
        let four_empty_roots =
            b"!! r1/__pycache__/\0!! r2/__pycache__/\0!! r3/__pycache__/\0!! r4/__pycache__/\0";
        assert_eq!(
            filter_non_disposable_submodule_porcelain_with_cap(&sub_dir, four_empty_roots, 3),
            b"!! r4/__pycache__/\0",
            "empty __pycache__ roots must each charge the global cap and fail closed once exhausted"
        );
        std::fs::write(sub_dir.join("r1/__pycache__/a.pyc"), b"pyc").unwrap();
        std::fs::write(sub_dir.join("r1/__pycache__/b.pyc"), b"pyc").unwrap();
        // r1 root (1) + a.pyc (2) + b.pyc (3) exhausts cap=3; r2 and r3 must stay blocking without probing.
        assert_eq!(
            filter_non_disposable_submodule_porcelain_with_cap(
                &sub_dir,
                b"!! r1/__pycache__/\0!! r2/__pycache__/\0!! r3/__pycache__/\0",
                3,
            ),
            b"!! r2/__pycache__/\0!! r3/__pycache__/\0",
            "entries after cap exhaustion must be preserved verbatim"
        );
        for d in ["r1", "r2", "r3", "r4"] {
            std::fs::remove_dir_all(sub_dir.join(d)).unwrap();
        }

        // Back to clean with only disposable caches -> passes again!
        verify_submodules(&wt, &owner).expect("should pass again once only disposable caches remain");
    }
}
