use crate::config::Workspace;
use crate::db::{log_event, open_workspace_db};
use crate::models::{now_iso, WorktreeRecord};
use crate::proc_util::{pids_using_path, pids_using_paths};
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
    let resolved = resolve_worktree_target(ws, conn, target)?;
    if resolved == ws.repo_root {
        bail!("refusing to remove main repository root {}", resolved.display());
    }
    let active = pids_using_path(&resolved);
    if !active.is_empty() && !force {
        bail!(
            "worktree {} has active processes: {:?} (pass --force to override)",
            resolved.display(),
            active
        );
    }
    if is_worktree_dirty(&resolved) && !force {
        bail!(
            "worktree {} has uncommitted changes (commit/stash or pass --force)",
            resolved.display()
        );
    }
    // Detect owning git repo (supports external fork worktrees created with `--repo`)
    let owner_repo = owning_repo_for_worktree(&resolved).unwrap_or_else(|| ws.repo_root.clone());
    let mut cmd = Command::new("git");
    cmd.arg("-C").arg(&owner_repo).args(["worktree", "remove"]);
    if force {
        cmd.arg("--force");
    } else {
        // Git worktrees with submodules require --force even when clean
        if resolved.join(".gitmodules").is_file() {
            cmd.arg("--force");
        }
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
    conn.execute("DELETE FROM worktrees WHERE path = ?1", params![path_str])?;
    log_event(
        conn,
        "worktree.remove",
        "operator",
        &format!("Removed worktree {path_str}"),
        None,
    )?;
    Ok(path_str)
}

fn owning_repo_for_worktree(wt: &Path) -> Option<PathBuf> {
    let out = Command::new("git")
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
    let direct = PathBuf::from(target);
    if direct.exists() {
        return Ok(direct.canonicalize().unwrap_or(direct));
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
        if candidate.exists() {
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
        .args(["status", "--porcelain", "--ignore-submodules=dirty"])
        .output()
        .map(|o| o.status.success() && !o.stdout.is_empty())
        .unwrap_or(false)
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
