use crate::config::Workspace;
use crate::db::{log_event, open_workspace_db};
use crate::models::{now_iso, WorktreeRecord};
use crate::proc_util::{
    mounts_overlapping_path, pids_using_path, pids_using_path_strict, pids_using_paths,
};
use anyhow::{bail, Context, Result};
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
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
            .args(["rev-parse", "HEAD"])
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

pub fn remove_worktree(
    ws: &Workspace,
    conn: &Connection,
    target: &str,
    force: bool,
) -> Result<String> {
    let raw_resolved = resolve_worktree_target(ws, conn, target)?;
    let resolved = ensure_managed_task_worktree_path(ws, &raw_resolved)?;

    // Detect owning git repo (supports external fork worktrees created with `--repo`)
    let owner_repo = owning_repo_for_worktree(&resolved).ok_or_else(|| {
        anyhow::anyhow!(
            "cannot determine owning git repository for worktree {} (refusing removal)",
            resolved.display()
        )
    })?;

    let mut has_submodules = false;
    if !force {
        has_submodules = verify_worktree_safe_to_remove(ws, conn, &resolved, &owner_repo)?;
        // Re-check immediately before invoking `git worktree remove` to narrow any race window
        // and ensure every submodule/nested-submodule check still passes right before deletion.
        has_submodules |= verify_worktree_safe_to_remove(ws, conn, &resolved, &owner_repo)?;
    }

    let mut cmd = Command::new("git");
    cmd.arg("-C").arg(&owner_repo).args(["worktree", "remove"]);
    if force {
        // Explicit user `--force`: pass `-f -f` so git also removes dirty/locked worktrees
        // with initialized submodules/nested submodules as documented in `--help`.
        cmd.args(["--force", "--force"]);
    } else if has_submodules || resolved.join(".gitmodules").is_file() {
        // Git itself refuses `git worktree remove` on ANY worktree containing initialized
        // submodules without `--force`, even when 100% clean. We pass `--force` ONLY after
        // our recursive fail-closed checks (status, untracked, stashes, local commits, PIDs)
        // have passed across the worktree and every submodule/nested submodule.
        cmd.arg("--force");
    }
    cmd.arg(&resolved);
    let out = cmd.output().context("failed running git worktree remove")?;
    if !out.status.success() {
        bail!(
            "git worktree remove failed: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    let path_str = resolved.display().to_string();
    let raw_str = raw_resolved.display().to_string();
    conn.execute(
        "DELETE FROM worktrees WHERE path = ?1 OR path = ?2",
        params![path_str, raw_str],
    )?;
    log_event(
        conn,
        "worktree.remove",
        "operator",
        &format!("Removed worktree {path_str}"),
        None,
    )?;
    Ok(path_str)
}

/// Guard against removing arbitrary directories, `repo_root`, or `peers/<peer>/main`.
/// Only managed task worktrees directly under `peers/<peer>/tasks/<task_slug>` may be removed.
fn ensure_managed_task_worktree_path(ws: &Workspace, target: &Path) -> Result<PathBuf> {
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

fn summarize_porcelain_changes(stdout: &[u8]) -> String {
    let mut staged = 0usize;
    let mut modified = 0usize;
    let mut untracked = 0usize;
    let mut ignored = 0usize;
    let mut sample: Vec<String> = Vec::new();
    for entry in stdout.split(|&b| b == 0) {
        if entry.len() < 3 {
            continue;
        }
        let x = entry[0] as char;
        let y = entry[1] as char;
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

    // 2. Check modified, staged, untracked, AND ignored untracked files (fail-closed; NEVER
    //    ignores submodules, and includes `--ignored=matching` per Review #175 I1 because
    //    `git worktree remove --force` deletes ignored untracked files too!).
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
    if !status_out.stdout.is_empty() {
        let summary = summarize_porcelain_changes(&status_out.stdout);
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

        // B1: NEVER treat checkout-local `--tags` as external retention!
        // Check EVERY local branch tip (`--branches`), EVERY local tag tip (`--tags`), AND `HEAD`
        // against genuine external retention (`--remotes`, or durable external ref reachability
        // in the owning repo's independent `.git/modules/...` store when offline).
        let remotes_out = run_git_readonly(dir, &["for-each-ref", "refs/remotes"])?;
        let has_remote_refs = !String::from_utf8_lossy(&remotes_out.stdout).trim().is_empty();
        if has_remote_refs {
            let unpushed_out = run_git_readonly(
                dir,
                &["rev-list", "--branches", "--tags", "HEAD", "--not", "--remotes"],
            )?;
            let unpushed: Vec<String> = String::from_utf8_lossy(&unpushed_out.stdout)
                .lines()
                .map(str::trim)
                .filter(|l| !l.is_empty())
                .map(str::to_string)
                .collect();
            if !unpushed.is_empty() {
                bail!(
                    "refusing removal: {label} has {} local-only commit(s) (on HEAD, local branch, or local tag) not reachable from any remote-tracking ref (e.g. {}) (push or pass --force)",
                    unpushed.len(),
                    unpushed[0]
                );
            }
        } else {
            // Review #176 (I3): Offline submodule with no remote-tracking refs. Mere `cat-file -e`
            // object existence does NOT prove durable retention (loose/unreachable objects can be
            // GC'd). Require every local commit (HEAD, branches, tags) to be durably REACHABLE
            // from an external branch/remote/tag ref in the independent owning module store!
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
                    "refs/tags",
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
    } else {
        // Main worktree: linked worktree shares `refs/heads/*` and `refs/tags/*` in `owner_repo/.git`
        // (external to this checkout), so a detached HEAD commit unreachable from any branch,
        // remote, or tag exists ONLY in this checkout and would become dangling on removal.
        let dangling_out = run_git_readonly(
            dir,
            &["rev-list", "HEAD", "--not", "--branches", "--remotes", "--tags"],
        )?;
        let dangling: Vec<String> = String::from_utf8_lossy(&dangling_out.stdout)
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty())
            .map(str::to_string)
            .collect();
        if !dangling.is_empty() {
            bail!(
                "refusing removal: {label} has {} local-only detached commit(s) not reachable from any branch, remote, or tag (e.g. {}) (create a branch or pass --force)",
                dangling.len(),
                dangling[0]
            );
        }
    }

    Ok(())
}

/// Fail-closed check for active SQLite durable jobs (`running`/`staging`/`dispatching`) and
/// active resource tickets (`queued`/`held`) referencing `resolved` (Review #179 `[I1]`).
fn verify_no_active_db_references_to_worktree(
    ws: &Workspace,
    conn: &Connection,
    resolved: &Path,
) -> Result<()> {
    let canon_target = resolved.canonicalize().unwrap_or_else(|_| resolved.to_path_buf());
    let canon_str = canon_target.display().to_string();

    let resolve_job_wd = |wd: &str| -> PathBuf {
        let p = PathBuf::from(wd);
        let abs = if p.is_absolute() {
            p
        } else {
            ws.repo_root.join(p)
        };
        abs.canonicalize().unwrap_or(abs)
    };

    // 1. Active jobs whose workdir lies inside `resolved` or whose command references `resolved`.
    {
        let mut stmt = conn.prepare(
            "SELECT id, name, status, workdir, command
               FROM jobs
              WHERE status IN ('running', 'staging', 'dispatching')",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
            ))
        })?;
        for row in rows {
            let (id, name, status, workdir, command) = row?;
            let job_wd = resolve_job_wd(&workdir);
            if job_wd.starts_with(&canon_target) || command.contains(&canon_str) {
                bail!(
                    "refusing removal: worktree {} is referenced by active job #{} '{}' (status={}, workdir={}) (stop job or pass --force)",
                    canon_target.display(),
                    id,
                    name,
                    status,
                    workdir
                );
            }
        }
    }

    // 2. Active resource tickets (`queued` or `held`) referencing this worktree via task slug,
    //    branch, command path, or linked `job_id`/`fenced_job_id`!
    let mut wt_slugs: Vec<String> = Vec::new();
    let mut wt_branches: Vec<String> = Vec::new();
    if let Some(base) = canon_target.file_name().and_then(|n| n.to_str()) {
        if !base.is_empty() {
            wt_slugs.push(base.to_string());
        }
    }
    {
        let mut stmt = conn.prepare(
            "SELECT task_slug, branch FROM worktrees WHERE path = ?1 OR path = ?2",
        )?;
        let rows = stmt.query_map(params![canon_str, resolved.display().to_string()], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })?;
        for row in rows {
            let (slug, branch) = row?;
            if !slug.is_empty() && !wt_slugs.contains(&slug) {
                wt_slugs.push(slug);
            }
            if !branch.is_empty() && !wt_branches.contains(&branch) {
                wt_branches.push(branch);
            }
        }
    }

    {
        let mut stmt = conn.prepare(
            "SELECT seq, state, owner, pid, command, task, branch, job_id, fenced_job_id
               FROM resource_tickets
              WHERE state IN ('queued', 'held')",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, i64>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, Option<String>>(5)?,
                r.get::<_, Option<String>>(6)?,
                r.get::<_, Option<i64>>(7)?,
                r.get::<_, Option<i64>>(8)?,
            ))
        })?;
        for row in rows {
            let (seq, state, owner, pid, command, task, branch, job_id, fenced_job_id) = row?;
            let mut matched_reason: Option<String> = None;
            if command.contains(&canon_str) {
                matched_reason = Some("command path".to_string());
            }
            if matched_reason.is_none() {
                if let Some(ref t) = task {
                    if !t.is_empty() && wt_slugs.iter().any(|s| s == t) {
                        matched_reason = Some(format!("task={t}"));
                    }
                }
            }
            if matched_reason.is_none() {
                if let Some(ref b) = branch {
                    if !b.is_empty() && wt_branches.iter().any(|br| br == b) {
                        matched_reason = Some(format!("branch={b}"));
                    }
                }
            }
            if matched_reason.is_none() {
                for linked_jid in [job_id, fenced_job_id].into_iter().flatten() {
                    let wd_opt: Option<String> = conn
                        .query_row(
                            "SELECT workdir FROM jobs WHERE id = ?1",
                            params![linked_jid],
                            |r| r.get(0),
                        )
                        .ok();
                    if let Some(wd) = wd_opt {
                        if resolve_job_wd(&wd).starts_with(&canon_target) {
                            matched_reason = Some(format!("linked job #{linked_jid} workdir={wd}"));
                            break;
                        }
                    }
                }
            }
            if let Some(reason) = matched_reason {
                bail!(
                    "refusing removal: worktree {} is referenced by active resource ticket #{} (state={}, owner={}, pid={}, {}) (release ticket or pass --force)",
                    canon_target.display(),
                    seq,
                    state,
                    owner,
                    pid,
                    reason
                );
            }
        }
    }

    Ok(())
}

/// Fail-closed recursive pre-removal safety check for `remove_worktree` (without `--force`).
/// Runs recursive git checks across the worktree and all submodules/nested submodules FIRST, then
/// verifies `/proc/self/mountinfo` overlaps, active SQLite `jobs`/`resource_tickets` references,
/// and the fail-closed `/proc` active-process scan LAST (narrowing the residual TOCTOU window
/// before `git worktree remove`, Review #175 I4 / Review #179 I1).
///
/// Note on non-root `/proc` visibility: when running unprivileged, Linux `ptrace_may_access`
/// prevents inspecting open FDs/CWD of other-UID or non-dumpable privileged processes; pairing
/// `/proc` with `/proc/self/mountinfo` and SQLite `jobs`/`resource_tickets` checks closes the
/// mount/container/job blind spots while failing closed on any same-UID inspection error.
fn verify_worktree_safe_to_remove(
    ws: &Workspace,
    conn: &Connection,
    resolved: &Path,
    owner_repo: &Path,
) -> Result<bool> {
    let mut found_submodules = false;
    verify_checkout_tree_recursive(
        resolved,
        owner_repo,
        None,
        &[],
        None,
        None,
        &mut found_submodules,
    )?;
    let mounts = mounts_overlapping_path(resolved).with_context(|| {
        format!(
            "refusing removal: failed /proc/self/mountinfo overlap check for worktree {}",
            resolved.display()
        )
    })?;
    if !mounts.is_empty() {
        bail!(
            "refusing removal: worktree {} has active overlapping mount(s): {:?} (unmount or pass --force)",
            resolved.display(),
            mounts
        );
    }
    verify_no_active_db_references_to_worktree(ws, conn, resolved)?;
    let active = pids_using_path_strict(resolved).with_context(|| {
        format!(
            "refusing removal: failed active-process /proc check for worktree {} \
             (note: non-root /proc cannot inspect other-UID or non-dumpable privileged processes)",
            resolved.display()
        )
    })?;
    if !active.is_empty() {
        bail!(
            "refusing removal: worktree {} has active processes: {:?} (pass --force to override)",
            resolved.display(),
            active
        );
    }
    Ok(found_submodules)
}

fn owning_repo_for_worktree(wt: &Path) -> Option<PathBuf> {
    let out = Command::new("git")
        .env("GIT_OPTIONAL_LOCKS", "0")
        .arg("-C")
        .arg(wt)
        .args(["rev-parse", "--git-common-dir"])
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

fn resolve_worktree_target(ws: &Workspace, conn: &Connection, target: &str) -> Result<PathBuf> {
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
        .args(["status", "--porcelain", "--ignore-submodules=none"])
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
    fn test_verify_no_active_db_references_blocks_running_job_and_held_ticket() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        let wt = repo.join("peerswarm.state/peers/agy/tasks/task-db-guard");
        std::fs::create_dir_all(&wt).unwrap();
        std::fs::create_dir_all(repo.join("peerswarm.state/work")).unwrap();
        std::fs::write(
            repo.join("peerswarm.toml"),
            "[project]\nname = \"wt-db\"\nmaster = \"agy\"\n\n[peers.agy]\ncli = \"agy\"\nvendor = \"google\"\nmodel = \"neon\"\n",
        )
        .unwrap();
        let ws = Workspace::load_from_root(repo).unwrap();
        let conn = open_workspace_db(&ws).unwrap();
        let wt_canon = wt.canonicalize().unwrap();

        // Clean DB -> passes!
        verify_no_active_db_references_to_worktree(&ws, &conn, &wt_canon).unwrap();

        // 1. Running job with workdir inside worktree -> refused!
        conn.execute(
            "INSERT INTO jobs (name, unit_name, host, peer_id, workdir, locks_json, command, log_path, exit_file, status, started_at, last_checked_at)
             VALUES ('active-wt-job', 'peerswarm-wt-db-job.service', 'local', 'agy', ?1, '[]', 'sleep 60', 'data/j.log', 'data/j.exit', 'running', '2026-11-30T00:00:00Z', '2026-11-30T00:00:00Z')",
            params![wt_canon.join("sub").display().to_string()],
        )
        .unwrap();
        let jid = conn.last_insert_rowid();
        let err_job = verify_no_active_db_references_to_worktree(&ws, &conn, &wt_canon)
            .expect_err("running job with workdir inside worktree must block removal");
        assert!(format!("{err_job:#}").contains("active job"), "err={err_job:#}");

        // Mark job terminal -> passes again!
        conn.execute("UPDATE jobs SET status = 'succeeded' WHERE id = ?1", params![jid])
            .unwrap();
        verify_no_active_db_references_to_worktree(&ws, &conn, &wt_canon).unwrap();

        // 2. Active held resource ticket referencing task slug -> refused!
        conn.execute(
            "INSERT INTO resource_tickets (resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, task, created_at)
             VALUES ('[\"gpu0\"]', 0, 0, 'held', 999999, 1, 'agy', 'pytest', 'task-db-guard', '2026-11-30T00:00:00Z')",
            [],
        )
        .unwrap();
        let tseq = conn.last_insert_rowid();
        let err_ticket = verify_no_active_db_references_to_worktree(&ws, &conn, &wt_canon)
            .expect_err("active held resource ticket referencing task slug must block removal");
        assert!(
            format!("{err_ticket:#}").contains("active resource ticket"),
            "err={err_ticket:#}"
        );

        // Release ticket -> passes!
        conn.execute(
            "UPDATE resource_tickets SET state = 'released' WHERE seq = ?1",
            params![tseq],
        )
        .unwrap();
        verify_no_active_db_references_to_worktree(&ws, &conn, &wt_canon).unwrap();

        // 3. Queued ticket linked via `fenced_job_id` to job whose workdir is inside worktree -> refused!
        conn.execute(
            "INSERT INTO resource_tickets (resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, fenced_job_id, created_at)
             VALUES ('[\"gpu0\"]', 1, 0, 'queued', 999998, 1, 'agy', 'other-cmd', ?1, '2026-11-30T00:00:00Z')",
            params![jid],
        )
        .unwrap();
        let err_fenced = verify_no_active_db_references_to_worktree(&ws, &conn, &wt_canon)
            .expect_err("queued resource ticket linked to job inside worktree must block removal");
        assert!(
            format!("{err_fenced:#}").contains("active resource ticket"),
            "err={err_fenced:#}"
        );
    }
}
