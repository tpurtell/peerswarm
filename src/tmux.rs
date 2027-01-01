//! # tmux control: design principles (read before changing or reviewing this file)
//!
//! PeerSwarm drives real vendor TUIs (agy, claude, codex) through tmux. Those screens
//! aren't an API: layouts, footers, dropdowns and prompts change between CLI versions
//! and terminal widths. This module is deliberately a "hacksterpiece". Clever, compact
//! matching schemes and ownership structure get the common cases right, but there will
//! always be screen states and tmux layouts nobody has seen yet.
//!
//! **Principles:**
//! 1. **Mostly right, then recover.** We aim for matching that is right in the cases
//!    we've actually seen, not proof against every possible screen or tmux topology.
//!    PeerSwarm has full remote control and alarm and recovery tooling (dashboard terminal
//!    control, watchdog restarts, prompt and server-watch alerts, operator push). An
//!    unhandled state is recovered by the operator, not prevented by ever more guard code.
//! 2. **Fail closed, simply.** When a match is unclear, refuse or do nothing, and say
//!    so. Don't add a new layer of special cases to make an unclear state "work".
//! 3. **Tests come from real captures.** Behaviour is pinned by tests built from real
//!    observed screens: read-only `capture-pane` output, redacted and stored compactly
//!    as fixtures. These run fast and need no live CLI. When a real screen breaks a
//!    parser, add that capture as a fixture and fix the parser, in one change. Shell-script
//!    fakes are for control flow only; they don't prove screen parsing.
//! 4. **Don't chase hypotheticals.** Reviewers: a corner case that hasn't been observed,
//!    and that the recovery tooling already covers, is a NIT at most. It is not a reason
//!    for another review round. Flag real bugs: wrong pane or keys sent to a non-owned
//!    pane, state misreported to the DB, a crash or hang, or a regression against a
//!    real capture.
//! 5. **Keep it small.** Prefer deleting special cases to adding them. If a change here
//!    passes about 500 lines or 3 review rounds, stop and ask the operator to cut scope.

use crate::config::{expand_env_value, AccountConfig, HealthConfig, PeerConfig, Workspace};
use crate::db::log_event;
use crate::models::{now_iso, PeerRecord};
use crate::proc_util::{is_process_alive, process_tree, read_proc_stat};
use crate::state::SessionsStore;
use anyhow::{bail, Context, Result};
use regex::Regex;
use rusqlite::{params, Connection, OptionalExtension};
use serde::Serialize;
use std::cell::RefCell;
use std::marker::PhantomData;
use std::path::{Component, Path, PathBuf};
use std::process::Command;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::thread;
use std::time::Duration;

#[derive(Debug, Clone, Serialize)]
pub struct PeerHealth {
    pub id: String,
    pub vendor: String,
    pub role: String,
    pub cli: String,
    pub model: String,
    #[serde(default)]
    pub supported_tiers: Vec<String>,
    pub active_account_id: Option<String>,
    pub desired_state: String,
    pub schedule_state: String,
    pub schedule_note: Option<String>,
    pub restart_count: i64,
    pub last_restart_at: Option<String>,
    pub tmux_target: String,
    pub pane_alive: bool,
    pub pane_pid: Option<i64>,
    pub child_count: usize,
    pub waiter_alive: bool,
    pub status: String,
    pub breaker_state: String,
    pub breaker_reason: Option<String>,
    pub unacked_count: i64,
    /// Unacked, unread messages that actively wake/nudge this peer (excludes messages already
    /// marked `read_at IS NOT NULL` and quiet peer-to-peer low/normal `status` mail).
    #[serde(default)]
    pub waking_unacked_count: i64,
    pub oldest_unacked_age_secs: Option<i64>,
    #[serde(skip)]
    pub oldest_unacked_created_at: Option<String>,
    pub last_heartbeat_at: Option<String>,
    pub last_nudge_at: Option<String>,
    pub nudge_count: i64,
    pub active_item_id: Option<i64>,
    pub diagnostic: Option<String>,
    /// Exact matched diagnostic line when status is `rate_limited`, `quota_exhausted`, or `error` (Ask #16).
    #[serde(default)]
    pub status_evidence: Option<String>,
    /// SHA-256 hex digest of `status_evidence` for scoped `peer_health` dismissal (Ask #16).
    #[serde(default)]
    pub status_evidence_hash: Option<String>,
    /// True only when operator dismissed this exact `(peer_id, status, status_evidence_hash)` tuple.
    #[serde(default)]
    pub status_dismissed: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct LaunchPlan {
    pub peer_id: String,
    pub cli: String,
    pub account_id: String,
    pub tmux_target: String,
    pub worktree: String,
    pub session_id: String,
    pub resumed: bool,
    pub argv: Vec<String>,
    pub post_start_commands: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct NudgeOutcome {
    pub peer_id: String,
    pub nudged: bool,
    pub reason: String,
}

/// Internal test-only environment variables.
/// In normal production runs (`PEERSWARM_TEST_TMUX_ISOLATION` unset and process test isolation
/// disabled), these AND any legacy `PEERSWARM_TMUX_SOCKET` env var are COMPLETELY IGNORED.
pub const ENV_TEST_TMUX_ISOLATION: &str = "PEERSWARM_TEST_TMUX_ISOLATION";
pub const ENV_TEST_TMUX_ROOT: &str = "PEERSWARM_TEST_TMUX_ROOT";
pub const ENV_TEST_TMUX_SOCKET: &str = "PEERSWARM_TEST_TMUX_SOCKET";

static PROCESS_TEST_TMUX_ISOLATION: AtomicBool = AtomicBool::new(false);
static TEST_TMUX_SOCKET_SEQ: AtomicU64 = AtomicU64::new(1);

// In-process scratch tests must keep their socket directory alive until all detached kickoff
// workers have stopped. A worker may otherwise validate it just before the guard removes it.
type TestTmuxWorkers = Rc<RefCell<Vec<(Arc<AtomicBool>, thread::JoinHandle<()>)>>>;

thread_local! {
    /// Thread-local `(allowed_root, socket_path)` installed by `ScopedTestTmuxSocket` or propagated
    /// to helper threads spawned during test isolation.
    static THREAD_TEST_TMUX_SOCKET: RefCell<Option<(PathBuf, PathBuf)>> = const { RefCell::new(None) };
    static TEST_TMUX_WORKERS: RefCell<Option<TestTmuxWorkers>> = const { RefCell::new(None) };
    static TEST_TMUX_WORKER_STOP: RefCell<Option<Arc<AtomicBool>>> = const { RefCell::new(None) };
}

/// Enable process-wide fail-closed tmux test isolation (used by the integration test suite).
/// Once enabled, ANY tmux server command without an active, validated scratch socket fails
/// closed BEFORE spawning `tmux`.
pub fn enable_process_test_tmux_isolation() {
    PROCESS_TEST_TMUX_ISOLATION.store(true, Ordering::SeqCst);
}

pub(crate) fn is_test_tmux_isolation_active() -> bool {
    if PROCESS_TEST_TMUX_ISOLATION.load(Ordering::SeqCst) {
        return true;
    }
    if THREAD_TEST_TMUX_SOCKET.with(|cell| cell.borrow().is_some()) {
        return true;
    }
    std::env::var(ENV_TEST_TMUX_ISOLATION)
        .map(|v| v.trim() == "1")
        .unwrap_or(false)
}

fn current_thread_test_tmux_socket() -> Option<(PathBuf, PathBuf)> {
    THREAD_TEST_TMUX_SOCKET.with(|cell| cell.borrow().clone())
}

fn test_tmux_worker_stopped() -> bool {
    TEST_TMUX_WORKER_STOP.with(|cell| cell.borrow().as_ref().is_some_and(|s| s.load(Ordering::Relaxed)))
}

pub(crate) fn spawn_tmux_worker(work: impl FnOnce() + Send + 'static) {
    let socket = current_thread_test_tmux_socket();
    let workers = TEST_TMUX_WORKERS.with(|cell| cell.borrow().clone());
    let stop = workers.as_ref().map(|_| Arc::new(AtomicBool::new(false)));
    let child_stop = stop.clone();
    let handle = thread::spawn(move || {
        THREAD_TEST_TMUX_SOCKET.with(|cell| *cell.borrow_mut() = socket);
        TEST_TMUX_WORKER_STOP.with(|cell| *cell.borrow_mut() = child_stop);
        work();
    });
    if let (Some(workers), Some(stop)) = (workers, stop) {
        workers.borrow_mut().push((stop, handle));
    }
    // In production, as before, the kickoff worker is detached.
}

fn default_tmux_socket_dirs() -> Vec<PathBuf> {
    let mut dirs = Vec::new();
    #[cfg(unix)]
    let uid = unsafe { libc::geteuid() };
    #[cfg(not(unix))]
    let uid = 0u32;

    let default_tmp = PathBuf::from(format!("/tmp/tmux-{uid}"));
    dirs.push(default_tmp.clone());
    if let Ok(c) = default_tmp.canonicalize() {
        if !dirs.contains(&c) {
            dirs.push(c);
        }
    }
    if let Ok(canon_tmp) = Path::new("/tmp").canonicalize() {
        let alt = canon_tmp.join(format!("tmux-{uid}"));
        if !dirs.contains(&alt) {
            dirs.push(alt);
        }
    }
    if let Ok(tmpdir) = std::env::var("TMUX_TMPDIR") {
        let trimmed = tmpdir.trim();
        if !trimmed.is_empty() {
            let p = PathBuf::from(trimmed).join(format!("tmux-{uid}"));
            dirs.push(p.clone());
            if let Ok(c) = p.canonicalize() {
                if !dirs.contains(&c) {
                    dirs.push(c);
                }
            }
        }
    }
    dirs
}

fn inherited_tmux_socket_path() -> Option<PathBuf> {
    let raw = std::env::var("TMUX").ok()?;
    let first = raw.split(',').next()?.trim();
    if first.is_empty() {
        None
    } else {
        Some(PathBuf::from(first))
    }
}

/// Strictly validate that `socket_path` is an absolute, non-traversal scratch socket inside
/// `allowed_root` and can NEVER alias the default tmux server or an inherited `$TMUX` server.
pub fn validate_test_tmux_socket(socket_path: &Path, allowed_root: &Path) -> Result<PathBuf> {
    let sock_str = socket_path
        .to_str()
        .ok_or_else(|| anyhow::anyhow!("test tmux socket path is not valid UTF-8"))?;
    let root_str = allowed_root
        .to_str()
        .ok_or_else(|| anyhow::anyhow!("test tmux root path is not valid UTF-8"))?;
    if sock_str.trim().is_empty() || sock_str != sock_str.trim() {
        bail!("test tmux socket path is empty or has surrounding whitespace");
    }
    if root_str.trim().is_empty() || root_str != root_str.trim() {
        bail!("test tmux root path is empty or has surrounding whitespace");
    }
    if !socket_path.is_absolute() {
        bail!(
            "refusing relative test tmux socket path '{}'",
            socket_path.display()
        );
    }
    if !allowed_root.is_absolute() {
        bail!(
            "refusing relative test tmux root path '{}'",
            allowed_root.display()
        );
    }
    if socket_path
        .components()
        .any(|c| matches!(c, Component::ParentDir))
    {
        bail!(
            "refusing parent-traversal test tmux socket path '{}'",
            socket_path.display()
        );
    }
    if allowed_root
        .components()
        .any(|c| matches!(c, Component::ParentDir))
    {
        bail!(
            "refusing parent-traversal test tmux root path '{}'",
            allowed_root.display()
        );
    }

    let canon_root = allowed_root.canonicalize().with_context(|| {
        format!(
            "test tmux root '{}' does not exist or cannot be canonicalized",
            allowed_root.display()
        )
    })?;
    // Both the guard's short-path fallback and explicitly configured TMPDIR are supported.
    let temp_bases: Vec<_> = [PathBuf::from("/tmp"), PathBuf::from("/var/tmp"), std::env::temp_dir()]
        .iter()
        .filter_map(|base| base.canonicalize().ok())
        .collect();
    let root_meta = std::fs::symlink_metadata(allowed_root)?;
    let home = std::env::var_os("HOME").and_then(|dir| PathBuf::from(dir).canonicalize().ok());
    if !root_meta.is_dir()
        || temp_bases.contains(&canon_root)
        || !temp_bases.iter().any(|base| canon_root.starts_with(base))
        || home.as_ref() == Some(&canon_root)
    {
        bail!("test tmux root must be a dedicated directory below a temp directory");
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        // SAFETY: geteuid takes no arguments and has no failure mode.
        if root_meta.uid() != unsafe { libc::geteuid() } || root_meta.mode() & 0o7777 != 0o700 {
            bail!("test tmux root must be owned by the current user and have mode 0700");
        }
    }

    let file_name = socket_path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| anyhow::anyhow!("test tmux socket path has no valid file name"))?;
    if file_name.is_empty() || file_name == "." || file_name == ".." || file_name == "default" {
        bail!("refusing unsafe test tmux socket file name '{file_name}'");
    }

    let parent = socket_path
        .parent()
        .ok_or_else(|| anyhow::anyhow!("test tmux socket path has no parent directory"))?;
    let canon_parent = parent.canonicalize().with_context(|| {
        format!(
            "test tmux socket parent '{}' does not exist or cannot be canonicalized",
            parent.display()
        )
    })?;
    if !canon_parent.is_dir() {
        bail!(
            "test tmux socket parent '{}' is not a directory",
            canon_parent.display()
        );
    }
    if !canon_parent.starts_with(&canon_root) {
        bail!(
            "refusing test tmux socket '{}' outside allowed scratch root '{}'",
            socket_path.display(),
            canon_root.display()
        );
    }
    let socket_meta: Option<std::fs::Metadata> = match std::fs::symlink_metadata(socket_path) {
        Ok(meta) => {
            #[cfg(unix)]
            {
                use std::os::unix::fs::{FileTypeExt, MetadataExt};
                if !meta.file_type().is_socket() || meta.uid() != root_meta.uid() || meta.nlink() != 1 {
                    bail!("existing test tmux endpoint must be an owned, single-link Unix socket");
                }
                Some(meta)
            }
            #[cfg(not(unix))]
            bail!("cannot verify existing test tmux socket ownership on this platform");
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(e).context("cannot inspect test tmux socket"),
    };

    let resolved = canon_parent.join(file_name);
    let default_dirs = default_tmux_socket_dirs();
    let inherited = inherited_tmux_socket_path();
    #[cfg(unix)]
    if let Some(meta) = socket_meta {
        use std::os::unix::fs::MetadataExt;
        for known in default_dirs.iter().map(|dir| dir.join("default")).chain(inherited.iter().cloned()) {
            match known.metadata() {
                Ok(other) if (other.dev(), other.ino()) == (meta.dev(), meta.ino()) => {
                    bail!("test tmux socket matches an existing tmux endpoint");
                }
                Ok(_) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e).context("cannot inspect known tmux endpoint"),
            }
        }
    }
    for def_dir in default_dirs {
        if canon_root == def_dir
            || canon_root.starts_with(&def_dir)
            || canon_parent == def_dir
            || canon_parent.starts_with(&def_dir)
            || resolved.starts_with(&def_dir)
        {
            bail!(
                "refusing test tmux socket '{}' inside default tmux socket dir '{}'",
                resolved.display(),
                def_dir.display()
            );
        }
    }
    if let Some(inh) = inherited {
        let inh_canon = inh.canonicalize().unwrap_or_else(|_| inh.clone());
        if resolved == inh || resolved == inh_canon {
            bail!(
                "refusing test tmux socket '{}' matching inherited $TMUX socket",
                resolved.display()
            );
        }
        if let Some(inh_parent) = inh.parent() {
            let inh_parent_canon = inh_parent
                .canonicalize()
                .unwrap_or_else(|_| inh_parent.to_path_buf());
            if canon_parent == inh_parent || canon_parent == inh_parent_canon {
                bail!(
                    "refusing test tmux socket '{}' inside inherited $TMUX socket directory",
                    resolved.display()
                );
            }
        }
    }

    Ok(resolved)
}

fn resolve_active_test_tmux_socket() -> Result<Option<PathBuf>> {
    if !is_test_tmux_isolation_active() {
        return Ok(None);
    }
    if let Some((root, sock)) = current_thread_test_tmux_socket() {
        return validate_test_tmux_socket(&sock, &root).map(Some);
    }
    // Child-process test isolation: require BOTH explicit `PEERSWARM_TEST_TMUX_ISOLATION=1` AND
    // valid `PEERSWARM_TEST_TMUX_SOCKET` + `PEERSWARM_TEST_TMUX_ROOT`!
    let sock_raw = std::env::var(ENV_TEST_TMUX_SOCKET).unwrap_or_default();
    let root_raw = std::env::var(ENV_TEST_TMUX_ROOT).unwrap_or_default();
    if sock_raw.trim().is_empty() || root_raw.trim().is_empty() {
        bail!(
            "test tmux isolation is active, but {ENV_TEST_TMUX_SOCKET}/{ENV_TEST_TMUX_ROOT} is not configured; refusing to contact default tmux server"
        );
    }
    validate_test_tmux_socket(Path::new(&sock_raw), Path::new(&root_raw)).map(Some)
}

/// Returns `(KEY, VALUE)` environment pairs to propagate test tmux isolation into generated job
/// scripts, `systemd-run --user` units, and `setsid` fallbacks ONLY when test isolation is active.
/// Returns an empty `Vec` in normal production runs (zero change to production units).
pub fn test_tmux_isolation_job_env() -> Vec<(String, String)> {
    if !is_test_tmux_isolation_active() {
        return Vec::new();
    }
    let mut vars = vec![(ENV_TEST_TMUX_ISOLATION.to_string(), "1".to_string())];
    if let Some((root, sock)) = current_thread_test_tmux_socket() {
        vars.push((ENV_TEST_TMUX_ROOT.to_string(), root.display().to_string()));
        vars.push((ENV_TEST_TMUX_SOCKET.to_string(), sock.display().to_string()));
    } else {
        let root_raw = std::env::var(ENV_TEST_TMUX_ROOT).unwrap_or_default();
        let sock_raw = std::env::var(ENV_TEST_TMUX_SOCKET).unwrap_or_default();
        if !root_raw.trim().is_empty() && !sock_raw.trim().is_empty() {
            vars.push((ENV_TEST_TMUX_ROOT.to_string(), root_raw));
            vars.push((ENV_TEST_TMUX_SOCKET.to_string(), sock_raw));
        }
    }
    vars
}

/// Find the private `0700` test temp directory (owned by the current user, strictly inside `/tmp`,
/// `/var/tmp`, or `std::env::temp_dir()`) that encloses `path`, if any.
fn enclosing_private_test_temp_dir(path: &Path) -> Option<PathBuf> {
    let mut bases: Vec<(PathBuf, bool)> = Vec::new();
    for fixed in ["/tmp", "/var/tmp"] {
        let p = PathBuf::from(fixed);
        if let Ok(c) = p.canonicalize() {
            bases.push((c, true));
        }
    }
    if let Ok(env_tmp) = std::env::temp_dir().canonicalize() {
        if !bases.iter().any(|(b, _)| *b == env_tmp) {
            bases.push((env_tmp, false));
        }
    }

    // Resolve `path` or its nearest existing ancestor so paths whose leaf doesn't exist yet
    // (like a not-yet-initialized `peerswarm.state/`) still resolve cleanly.
    let mut probe = path.to_path_buf();
    while !probe.exists() {
        if !probe.pop() {
            return None;
        }
    }
    let canon = probe.canonicalize().ok()?;

    #[cfg(unix)]
    let my_uid = unsafe { libc::geteuid() };

    for (base, is_std_tmp) in &bases {
        if !canon.starts_with(base) || canon == *base {
            continue;
        }
        // Walk components strictly below `base` looking for a private `0700` dir owned by us.
        let Ok(rel) = canon.strip_prefix(base) else {
            continue;
        };
        let mut cur = base.clone();
        for comp in rel.components() {
            cur.push(comp);
            let Ok(meta) = std::fs::symlink_metadata(&cur) else {
                break;
            };
            if !meta.is_dir() || meta.file_type().is_symlink() {
                continue;
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                let mode = meta.mode() & 0o7777;
                let name = cur.file_name().and_then(|n| n.to_str()).unwrap_or("");
                let is_known_temp_prefix = name.starts_with(".tmp") || name.starts_with("pytest-");
                let is_private_0700 = mode == 0o700;
                if meta.uid() == my_uid && (mode & 0o002) == 0 {
                    if *is_std_tmp && (is_private_0700 || is_known_temp_prefix) {
                        return Some(cur);
                    }
                    // For a custom `TMPDIR`, require a recognized temp-dir prefix so a real
                    // user checkout inside a `0700` home folder cannot accidentally pass.
                    if is_known_temp_prefix
                        || (is_private_0700
                            && (name.starts_with("tmp") || name.starts_with("ps-")))
                    {
                        return Some(cur);
                    }
                }
            }
            #[cfg(not(unix))]
            {
                let _ = is_std_tmp;
                return Some(cur);
            }
        }
    }
    None
}

/// Review #168 (`I1`): When `PEERSWARM_TEST_TMUX_ISOLATION=1` is active, refuse ANY workspace
/// whose repo root or state directory is outside a private `0700` test temp directory BEFORE
/// opening `peerswarm.db` or running any command. Prevents an inherited env var from silently
/// disabling tmux calls on a real coordinator and reporting false success.
pub fn validate_workspace_for_test_tmux_isolation(ws: &Workspace) -> Result<()> {
    if !is_test_tmux_isolation_active() {
        return Ok(());
    }
    let Some(repo_priv) = enclosing_private_test_temp_dir(&ws.repo_root) else {
        bail!(
            "refusing to run with {ENV_TEST_TMUX_ISOLATION}=1 on non-test workspace '{}' \
             (must be inside a private 0700 test temp directory; unset {ENV_TEST_TMUX_ISOLATION} for real coordinators)",
            ws.repo_root.display()
        );
    };
    let Some(state_priv) = enclosing_private_test_temp_dir(&ws.state_dir) else {
        bail!(
            "refusing to run with {ENV_TEST_TMUX_ISOLATION}=1 when state_dir '{}' is outside a private 0700 test temp directory \
             (unset {ENV_TEST_TMUX_ISOLATION} for real coordinators)",
            ws.state_dir.display()
        );
    };
    if repo_priv != state_priv {
        // Both are private 0700 temp dirs (e.g. a test using separate TempDirs for repo and state_dir) — allowed.
        let _ = (repo_priv, state_priv);
    }
    Ok(())
}

/// True only with test isolation on, and every path of this workspace inside one private test folder.
#[cfg(debug_assertions)]
pub(crate) fn is_private_test_workspace(ws: &Workspace) -> bool {
    is_test_tmux_isolation_active()
        && enclosing_private_test_temp_dir(&ws.repo_root).is_some_and(|root| {
            [&ws.state_dir, &ws.work_dir, &ws.db_path]
                .into_iter()
                .all(|path| enclosing_private_test_temp_dir(path).as_ref() == Some(&root))
        })
}

/// Non-`Send` RAII guard that creates its own private `0700` scratch directory and unique tmux
/// socket path, installs thread-local test isolation, and cleans up ONLY tracked sessions and
/// the scratch server it owns on `Drop`.
pub struct ScopedTestTmuxSocket {
    owned_dir: PathBuf,
    socket_path: PathBuf,
    prev_thread_override: Option<(PathBuf, PathBuf)>,
    tracked_sessions: Vec<String>,
    workers: TestTmuxWorkers,
    prev_workers: Option<TestTmuxWorkers>,
    _not_send: PhantomData<Rc<()>>,
}

/// Conservative max byte length for Unix domain socket `sun_path` (Linux 108, macOS/BSD 104).
const MAX_TMUX_SOCKET_PATH_BYTES: usize = 100;

fn pick_short_scratch_base(base_hint: &Path) -> PathBuf {
    // Allow ~24 bytes for `/ps-tx-XXXXXX/sNNNN.sock`
    if let Ok(canon) = base_hint.canonicalize() {
        if canon.is_dir() && canon.as_os_str().len() + 26 <= MAX_TMUX_SOCKET_PATH_BYTES {
            return canon;
        }
    }
    PathBuf::from("/tmp")
        .canonicalize()
        .unwrap_or_else(|_| PathBuf::from("/tmp"))
}

impl ScopedTestTmuxSocket {
    pub fn new() -> Result<Self> {
        Self::new_in_base(&std::env::temp_dir())
    }

    fn new_in_base(base_hint: &Path) -> Result<Self> {
        enable_process_test_tmux_isolation();
        let seq = TEST_TMUX_SOCKET_SEQ.fetch_add(1, Ordering::SeqCst);
        let base = pick_short_scratch_base(base_hint);

        let mut owned_dir = None;
        for _ in 0..16 {
            let rand_tag: u32 = rand::random();
            let dir_name = format!("ps-tx-{:06x}", rand_tag & 0x00ff_ffff);
            let candidate = base.join(dir_name);
            let mut builder = std::fs::DirBuilder::new();
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt;
                builder.mode(0o700);
            }
            match builder.create(&candidate) {
                Ok(()) => {
                    owned_dir = Some(candidate);
                    break;
                }
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(e) => {
                    return Err(e).with_context(|| {
                        format!(
                            "failed creating private scratch tmux dir '{}'",
                            candidate.display()
                        )
                    });
                }
            }
        }
        let owned_dir = owned_dir
            .ok_or_else(|| anyhow::anyhow!("failed allocating unique short scratch tmux dir"))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&owned_dir, std::fs::Permissions::from_mode(0o700))?;
        }
        let canon_owned = owned_dir.canonicalize()?;
        let socket_path = canon_owned.join(format!("s{seq}.sock"));
        if socket_path.as_os_str().len() > MAX_TMUX_SOCKET_PATH_BYTES {
            let _ = std::fs::remove_dir_all(&canon_owned);
            bail!(
                "scratch tmux socket path '{}' is {} bytes (exceeds {MAX_TMUX_SOCKET_PATH_BYTES}-byte Unix sun_path limit)",
                socket_path.display(),
                socket_path.as_os_str().len()
            );
        }
        if socket_path.exists() {
            let _ = std::fs::remove_dir_all(&canon_owned);
            bail!(
                "refusing pre-existing scratch tmux socket '{}'",
                socket_path.display()
            );
        }
        let validated = match validate_test_tmux_socket(&socket_path, &canon_owned) {
            Ok(p) => p,
            Err(e) => {
                let _ = std::fs::remove_dir_all(&canon_owned);
                return Err(e);
            }
        };
        let prev = THREAD_TEST_TMUX_SOCKET
            .with(|cell| cell.borrow_mut().replace((canon_owned.clone(), validated.clone())));
        let workers = Rc::new(RefCell::new(Vec::new()));
        let prev_workers = TEST_TMUX_WORKERS.with(|cell| cell.borrow_mut().replace(workers.clone()));
        Ok(Self {
            owned_dir: canon_owned,
            socket_path: validated,
            prev_thread_override: prev,
            tracked_sessions: Vec::new(),
            workers,
            prev_workers,
            _not_send: PhantomData,
        })
    }

    pub fn root_dir(&self) -> &Path {
        &self.owned_dir
    }

    pub fn socket_path(&self) -> &Path {
        &self.socket_path
    }

    pub fn track_session(&mut self, session_name: impl Into<String>) {
        let name = session_name.into();
        if !self.tracked_sessions.contains(&name) {
            self.tracked_sessions.push(name);
        }
    }

    /// Pre-flight: start a sentinel session on THIS verified scratch socket BEFORE launching
    /// peers, proving the scratch server exists on disk and responds cleanly without ever
    /// touching the default tmux server.
    pub fn preflight_start_scratch_server(&mut self, sentinel_session: &str) -> Result<()> {
        let validated = validate_test_tmux_socket(&self.socket_path, &self.owned_dir)?;
        let out = tmux_command(Some("/dev/null"), Some(&validated))
            .env_remove("TMUX")
            .env_remove("TMUX_TMPDIR")
            .args([
                "new-session",
                "-d",
                "-s",
                sentinel_session,
                "sleep 120",
            ])
            .output()
            .with_context(|| {
                format!(
                    "failed pre-starting scratch tmux server at '{}'",
                    validated.display()
                )
            })?;
        if !out.status.success() {
            bail!(
                "scratch tmux preflight failed at '{}': {}",
                validated.display(),
                String::from_utf8_lossy(&out.stderr).trim()
            );
        }
        if !validated.exists() {
            bail!(
                "scratch tmux socket '{}' did not appear after preflight start",
                validated.display()
            );
        }
        self.track_session(sentinel_session);
        Ok(())
    }

    /// Pass this verified scratch socket to a child `peerswarm` command so the child process
    /// (and its collector/threads) uses ONLY this scratch socket.
    pub fn configure_child_cmd(&self, cmd: &mut Command) {
        cmd.env(ENV_TEST_TMUX_ISOLATION, "1")
            .env(ENV_TEST_TMUX_ROOT, &self.owned_dir)
            .env(ENV_TEST_TMUX_SOCKET, &self.socket_path)
            .env_remove("TMUX")
            .env_remove("TMUX_TMPDIR")
            .env_remove("PEERSWARM_TMUX_SOCKET");
    }

    /// Configure a child `peerswarm` command to block ALL tmux server contact (refuses in-process
    /// before ever spawning `tmux`).
    pub fn block_tmux_in_child_cmd(cmd: &mut Command) {
        cmd.env(ENV_TEST_TMUX_ISOLATION, "1")
            .env_remove(ENV_TEST_TMUX_ROOT)
            .env_remove(ENV_TEST_TMUX_SOCKET)
            .env_remove("TMUX")
            .env_remove("TMUX_TMPDIR")
            .env_remove("PEERSWARM_TMUX_SOCKET");
    }
}

impl Drop for ScopedTestTmuxSocket {
    fn drop(&mut self) {
        // Stop and join before tearing down the socket or allowing its workspace to be removed.
        let workers = self.workers.take();
        for (stop, _) in &workers {
            stop.store(true, Ordering::Relaxed);
        }
        for (_, worker) in workers {
            let _ = worker.join();
        }
        TEST_TMUX_WORKERS.with(|cell| *cell.borrow_mut() = self.prev_workers.take());
        THREAD_TEST_TMUX_SOCKET.with(|cell| {
            *cell.borrow_mut() = self.prev_thread_override.take();
        });
        let Ok(validated) = validate_test_tmux_socket(&self.socket_path, &self.owned_dir) else {
            return;
        };
        if validated.to_str().is_none() {
            return;
        }
        if !validated.exists() {
            let _ = std::fs::remove_dir_all(&self.owned_dir);
            return;
        }
        // 1. Clean up every tracked session created by this test on our verified scratch socket
        for sess in &self.tracked_sessions {
            let exact_sess = format!("={sess}");
            let _ = tmux_command(None, Some(&validated))
                .env_remove("TMUX")
                .env_remove("TMUX_TMPDIR")
                .args(["kill-session", "-t", &exact_sess])
                .output();
        }
        // 2. If our private scratch socket still exists (we created `owned_dir` and verified
        //    `socket_path` did not exist before `new()`), stop the scratch server cleanly.
        let mut cleanup_ok = true;
        if validated.exists() {
            match tmux_command(None, Some(&validated))
                .env_remove("TMUX")
                .env_remove("TMUX_TMPDIR")
                .args(["kill-server"])
                .output()
            {
                Ok(o) => {
                    let stderr = String::from_utf8_lossy(&o.stderr);
                    if !o.status.success()
                        && !stderr.contains("no server running")
                        && !stderr.contains("No such file")
                    {
                        cleanup_ok = false;
                        eprintln!(
                            "warning: failed stopping scratch tmux server '{}': {}",
                            validated.display(),
                            stderr.trim()
                        );
                    }
                }
                Err(e) => {
                    cleanup_ok = false;
                    eprintln!(
                        "warning: failed executing kill-server on scratch tmux socket '{}': {e}",
                        validated.display()
                    );
                }
            }
        }
        // Only remove the scratch directory if cleanup succeeded (preserve socket on failure per I7)
        if cleanup_ok {
            let _ = std::fs::remove_dir_all(&self.owned_dir);
        }
    }
}

/// Every PeerSwarm tmux client starts here: `tmux [-f <config>] [-S <socket>] -u`. Without `-u`, tmux writes control
/// characters, such as the `0x1f` field separator of the pane lookup, as `_` to a client whose locale doesn't name
/// UTF-8 (an `env_clear`'d child, a bare systemd unit), and then no pane is found (#195). `-u` only sets this client's
/// output: a server it starts, and that server's panes, get the caller's environment unchanged (#648).
pub(crate) fn tmux_command(config: Option<&str>, socket: Option<&Path>) -> Command {
    let mut cmd = Command::new("tmux");
    if let Some(config) = config {
        cmd.arg("-f").arg(config);
    }
    if let Some(socket) = socket {
        cmd.arg("-S").arg(socket);
    }
    cmd.arg("-u");
    cmd
}

fn build_tmux_command() -> Result<Command> {
    let sock = resolve_active_test_tmux_socket()?;
    let mut cmd = tmux_command(None, sock.as_deref());
    if sock.is_some() {
        cmd.env_remove("TMUX").env_remove("TMUX_TMPDIR");
    }
    Ok(cmd)
}

pub(crate) fn tmux_cmd(args: &[&str]) -> Result<std::process::Output> {
    build_tmux_command()?
        .args(args)
        .output()
        .with_context(|| format!("failed executing tmux {:?}", args))
}

pub fn tmux_available() -> bool {
    Command::new("tmux")
        .arg("-V")
        .output()
        .map(|o| o.status.success())
        .unwrap_or(false)
}

/// ASCII Unit Separator used in `tmux list-sessions` / `list-panes -a` format strings so arbitrary
/// spaces, tabs, colons, or pipes in unrelated user window names cannot corrupt field parsing.
const TMUX_FIELD_SEP: char = '\x1f';
/// Pane-level tmux user option identifying the exact PeerSwarm target that owns this pane.
const PEERSWARM_TARGET_OPT: &str = "@peerswarm_target";
/// Session-level (`sessions` layout) or window-level (`windows` layout) tmux user option marking a
/// container that PeerSwarm manages, so closing the coordinator pane never lets an untagged user
/// window/pane in that session/window be mistaken for the coordinator.
const PEERSWARM_MANAGED_OPT: &str = "@peerswarm_managed_target";

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TmuxSession {
    pub session_id: String,
    pub session_name: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TmuxPane {
    pub pane_id: String,
    pub session_id: String,
    pub session_name: String,
    pub window_id: String,
    pub window_index: i64,
    pub window_name: String,
    pub pane_index: i64,
    pub dead: bool,
    pub pid: i64,
    pub in_mode: bool,
    pub width: i64,
    pub height: i64,
    pub owner_tag: String,
    pub managed_tag: String,
    pub start_command: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ExactPaneLookup {
    Found(TmuxPane),
    NotFound,
    Ambiguous(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct CreatedPane {
    session_id: String,
    window_id: String,
    pane_id: String,
}

pub(crate) fn is_tmux_pane_id(s: &str) -> bool {
    s.strip_prefix('%')
        .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
}

fn is_tmux_window_id(s: &str) -> bool {
    s.strip_prefix('@')
        .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
}

fn is_tmux_session_id(s: &str) -> bool {
    s.strip_prefix('$')
        .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
}

fn tmux_no_server_stderr(stderr: &str) -> bool {
    let lines: Vec<&str> = stderr
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .collect();
    if lines.is_empty() {
        return false;
    }
    lines.iter().all(|line| {
        let lower = line.to_ascii_lowercase();
        lower == "no sessions"
            || lower == "no current client"
            || lower.starts_with("no server running")
            || (lower.starts_with("error connecting to ")
                && (lower.ends_with("(no such file or directory)")
                    || lower.ends_with("(connection refused)")))
    })
}

fn tmux_target_gone_stderr(stderr: &str) -> bool {
    if tmux_no_server_stderr(stderr) {
        return true;
    }
    let lines: Vec<&str> = stderr
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .collect();
    !lines.is_empty()
        && lines.iter().all(|line| {
            let lower = line.to_ascii_lowercase();
            lower.starts_with("can't find pane:")
                || lower.starts_with("can't find window:")
                || lower.starts_with("can't find session:")
        })
}

/// List every session on the tmux server with NO `-t` filter so tmux never performs prefix,
/// substring, or fnmatch matching against session names.
pub(crate) fn list_all_sessions() -> Result<Vec<TmuxSession>> {
    let fmt = format!("#{{session_id}}{TMUX_FIELD_SEP}#{{session_name}}");
    let out = tmux_cmd(&["list-sessions", "-F", &fmt])?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        if tmux_no_server_stderr(&stderr) {
            return Ok(Vec::new());
        }
        bail!("tmux list-sessions failed: {}", stderr.trim());
    }
    let mut sessions = Vec::new();
    for line in String::from_utf8_lossy(&out.stdout).lines() {
        if line.is_empty() {
            continue;
        }
        let Some((sid, sname)) = line.split_once(TMUX_FIELD_SEP) else {
            continue;
        };
        if is_tmux_session_id(sid) {
            sessions.push(TmuxSession {
                session_id: sid.to_string(),
                session_name: sname.to_string(),
            });
        }
    }
    Ok(sessions)
}

/// Find a session by EXACT `session_name` equality. Never prefix-matches (e.g. `ps-claude` will
/// never match `ps-claude-helper`).
pub(crate) fn find_exact_session(session_name: &str) -> Result<Option<TmuxSession>> {
    if session_name.is_empty() {
        return Ok(None);
    }
    let sessions = list_all_sessions()?;
    Ok(sessions.into_iter().find(|s| s.session_name == session_name))
}

/// Stable 16-hex-char workspace identity derived from the canonicalized `repo_root`.
/// Included in `@peerswarm_target` and `@peerswarm_managed_target` (`<ws_id>|<tmux_target>`)
/// so two workspaces sharing a session/peer name on the same tmux server cannot authorize
/// reads, input, or teardown against each other's panes (#145 I9).
pub(crate) fn workspace_tag_id(ws: &Workspace) -> String {
    use sha2::{Digest, Sha256};
    let canon = ws
        .repo_root
        .canonicalize()
        .unwrap_or_else(|_| ws.repo_root.clone());
    let hex = format!("{:x}", Sha256::digest(canon.to_string_lossy().as_bytes()));
    hex[..16].to_string()
}

/// Workspace-scoped ownership tag (`<ws_id>|<tmux_target>`) stored in `@peerswarm_target` and
/// `@peerswarm_managed_target`. Contains only tmux-format-safe characters (no `,`, `{`, `}`, `#`).
pub fn scoped_target_tag(ws: &Workspace, target: &str) -> String {
    format!("{}|{target}", workspace_tag_id(ws))
}

fn tag_matches_target(tag: &str, target: &str) -> bool {
    tag == target
        || tag
            .split_once('|')
            .is_some_and(|(ws_id, t)| !ws_id.is_empty() && t == target)
}

fn tag_belongs_to_other_workspace(tag: &str, ws_id: &str) -> bool {
    tag.split_once('|')
        .is_some_and(|(other_ws, _)| !other_ws.is_empty() && other_ws != ws_id)
}

/// Encode a literal string for tmux format comparisons (`#{==:...,...}`) evaluated in `if-shell -F`
/// (#145 R4 I4). Escapes `#` -> `##`, `,` -> `#,`, `}` -> `#}`; rejects ASCII control bytes.
pub(crate) fn tmux_format_literal(s: &str) -> Option<String> {
    if s.bytes().any(|b| b < 0x20 || b == 0x7f) {
        return None;
    }
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '#' => out.push_str("##"),
            ',' => out.push_str("#,"),
            '}' => out.push_str("#}"),
            _ => out.push(c),
        }
    }
    Some(out)
}

/// Quote one argument for a tmux command string executed inside `if-shell` (`'...'` with `'` -> `'"'"'`).
fn tmux_cmd_quote(arg: &str) -> String {
    format!("'{}'", arg.replace('\'', "'\"'\"'"))
}

fn combine_tmux_conditions(conds: impl IntoIterator<Item = String>) -> Option<String> {
    conds.into_iter().reduce(|a, b| format!("#{{&&:{a},{b}}}"))
}

/// Resolved immutable + container/ownership identity for one tmux pane, evaluated atomically
/// inside tmux alongside every capture, key send, respawn, and kill (#145 R4 I4–I14).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) struct PaneIdentity {
    pub id: String,
    pub session_name: String,
    /// Required in `windows` layout / `session:window` targets; `None` in `sessions` layout or
    /// direct `%pane_id` targets.
    pub window_name: Option<String>,
    pub owner_tag: String,
    pub managed_tag: String,
}

impl PaneIdentity {
    pub(crate) fn from_resolved(pane: &TmuxPane, target: &str) -> Self {
        Self {
            id: pane.pane_id.clone(),
            session_name: pane.session_name.clone(),
            window_name: target.contains(':').then(|| pane.window_name.clone()),
            owner_tag: pane.owner_tag.clone(),
            managed_tag: pane.managed_tag.clone(),
        }
    }

    pub(crate) fn format_conditions(&self) -> Option<Vec<String>> {
        if !is_tmux_pane_id(&self.id) {
            return None;
        }
        let sess_lit = tmux_format_literal(&self.session_name)?;
        let owner_lit = tmux_format_literal(&self.owner_tag)?;
        let managed_lit = tmux_format_literal(&self.managed_tag)?;
        let mut conds = vec![
            format!("#{{==:#{{pane_id}},{}}}", self.id),
            format!("#{{==:#{{session_name}},{sess_lit}}}"),
            format!("#{{==:#{{{PEERSWARM_TARGET_OPT}}},{owner_lit}}}"),
            format!("#{{==:#{{{PEERSWARM_MANAGED_OPT}}},{managed_lit}}}"),
        ];
        if let Some(win) = &self.window_name {
            let win_lit = tmux_format_literal(win)?;
            conds.push(format!("#{{==:#{{window_name}},{win_lit}}}"));
        }
        Some(conds)
    }

    pub(crate) fn matches_observed(
        &self,
        pane_id: &str,
        session_name: &str,
        window_name: &str,
        owner_tag: &str,
        managed_tag: &str,
    ) -> bool {
        pane_id == self.id
            && session_name == self.session_name
            && self.window_name.as_deref().is_none_or(|w| w == window_name)
            && owner_tag == self.owner_tag
            && managed_tag == self.managed_tag
    }
}

/// Run ONE atomic `tmux if-shell -F -t <target>` command checking all `conds` before executing
/// `then_cmd`. Prints `__PS_OK__` BEFORE destructive `kill-*` commands when `ack_before_cmd` is
/// true (so killing the last session on the server still returns `Ok(true)`).
fn tmux_if_guarded(
    target_id: &str,
    conds: Vec<String>,
    then_cmd: &str,
    ack_before_cmd: bool,
    label: &str,
) -> Result<bool> {
    let Some(cond) = combine_tmux_conditions(conds) else {
        return Ok(false);
    };
    let then_full = if ack_before_cmd {
        format!("display-message -p __PS_OK__ ; {then_cmd}")
    } else {
        format!("{then_cmd} ; display-message -p __PS_OK__")
    };
    let out = tmux_cmd(&[
        "if-shell",
        "-F",
        "-t",
        target_id,
        &cond,
        &then_full,
        "display-message -p __PS_REFUSED__",
    ])?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        if tmux_target_gone_stderr(&stderr) {
            return Ok(false);
        }
        bail!("tmux guarded command failed for {label} ({target_id}): {}", stderr.trim());
    }
    let stdout = String::from_utf8_lossy(&out.stdout);
    Ok(stdout.lines().any(|l| l.trim() == "__PS_OK__"))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RespawnExpectation {
    /// Pane must still be dead (`pane_dead == 1`), omitting `-k` so a newly live process is never killed.
    MustBeDead,
    /// Pane must still be live with this exact `pane_pid` (`pane_dead == 0 && pane_pid == pid`).
    LivePid(i64),
    /// Pane must be either already dead (e.g. just signaled) OR still running this exact `pane_pid`.
    DeadOrPid(i64),
}

fn pane_format_string() -> String {
    format!(
        "#{{pane_id}}{s}#{{session_id}}{s}#{{session_name}}{s}#{{window_id}}{s}#{{window_index}}{s}#{{window_name}}{s}#{{pane_index}}{s}#{{pane_dead}}{s}#{{pane_pid}}{s}#{{pane_in_mode}}{s}#{{pane_width}}{s}#{{pane_height}}{s}#{{{PEERSWARM_TARGET_OPT}}}{s}#{{{PEERSWARM_MANAGED_OPT}}}{s}#{{pane_start_command}}",
        s = TMUX_FIELD_SEP
    )
}

fn parse_tmux_pane_line(line: &str) -> Option<TmuxPane> {
    if line.is_empty() {
        return None;
    }
    let fields: Vec<&str> = line.splitn(15, TMUX_FIELD_SEP).collect();
    if fields.len() != 15 {
        return None;
    }
    let pane_id = fields[0];
    let session_id = fields[1];
    let window_id = fields[3];
    if !is_tmux_pane_id(pane_id) || !is_tmux_session_id(session_id) || !is_tmux_window_id(window_id) {
        return None;
    }
    let (Ok(window_index), Ok(pane_index), Ok(pid), Ok(width), Ok(height)) = (
        fields[4].parse::<i64>(),
        fields[6].parse::<i64>(),
        fields[8].parse::<i64>(),
        fields[10].parse::<i64>(),
        fields[11].parse::<i64>(),
    ) else {
        return None;
    };
    Some(TmuxPane {
        pane_id: pane_id.to_string(),
        session_id: session_id.to_string(),
        session_name: fields[2].to_string(),
        window_id: window_id.to_string(),
        window_index,
        window_name: fields[5].to_string(),
        pane_index,
        dead: fields[7] == "1",
        pid,
        in_mode: fields[9] == "1",
        width,
        height,
        owner_tag: fields[12].to_string(),
        managed_tag: fields[13].to_string(),
        start_command: fields[14].to_string(),
    })
}

/// Direct O(1) lookup for a pinned `%pane_id` without scanning every session/window on the server
/// (#145 I2). Requires the returned `#{pane_id}` to match `pane_id` exactly so tmux can never fall
/// back silently to another pane.
fn query_exact_pane_by_id(pane_id: &str) -> Result<ExactPaneLookup> {
    if !is_tmux_pane_id(pane_id) {
        return Ok(ExactPaneLookup::NotFound);
    }
    let fmt = pane_format_string();
    let out = tmux_cmd(&["display-message", "-p", "-t", pane_id, &fmt])?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        if tmux_target_gone_stderr(&stderr) {
            return Ok(ExactPaneLookup::NotFound);
        }
        bail!("tmux display-message for pane {pane_id} failed: {}", stderr.trim());
    }
    let stdout = String::from_utf8_lossy(&out.stdout);
    let Some(line) = stdout.lines().next() else {
        return Ok(ExactPaneLookup::NotFound);
    };
    let Some(pane) = parse_tmux_pane_line(line) else {
        return Ok(ExactPaneLookup::NotFound);
    };
    if pane.pane_id != pane_id {
        return Ok(ExactPaneLookup::NotFound);
    }
    Ok(ExactPaneLookup::Found(pane))
}

/// List every pane across every session and window on the tmux server with NO `-t` filter.
pub(crate) fn list_all_panes() -> Result<Vec<TmuxPane>> {
    let fmt = pane_format_string();
    let out = tmux_cmd(&["list-panes", "-a", "-F", &fmt])?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        if tmux_no_server_stderr(&stderr) {
            return Ok(Vec::new());
        }
        bail!("tmux list-panes -a failed: {}", stderr.trim());
    }
    let panes = String::from_utf8_lossy(&out.stdout)
        .lines()
        .filter_map(parse_tmux_pane_line)
        .collect();
    Ok(panes)
}

fn describe_ambiguous_panes(target: &str, panes: &[&TmuxPane]) -> String {
    let list = panes
        .iter()
        .map(|p| format!("{} ({}:{}.{})", p.pane_id, p.session_name, p.window_name, p.pane_index))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "tmux target '{target}' is ambiguous: matched {} panes [{}] without a unique {PEERSWARM_TARGET_OPT} owner",
        panes.len(),
        list
    )
}

/// Resolve a PeerSwarm tmux target (`%pane_id`, `session:window`, `session:window.pane`, or
/// `session`) to ONE exact pane.
/// - Pinned `%pane_id` targets query that pane directly (`query_exact_pane_by_id`) without scanning
///   the entire server (#145 I2), verifying the returned `#{pane_id}` matches exactly.
/// - Name targets enumerate `list-panes -a` and compare names strictly in Rust.
/// - Fails closed on missing, foreign-tagged, marked-container untagged fallback (#145 I4), or
///   ambiguous panes.
pub(crate) fn resolve_exact_pane(target: &str) -> Result<ExactPaneLookup> {
    resolve_exact_pane_inner(target, None)
}

fn pane_declared_workspace_roots(pane: &TmuxPane) -> Vec<String> {
    let mut found = Vec::new();
    if let Some(inv) = parse_saved_launcher_invocation(&pane.start_command) {
        if let Some(root) = inv.env.get("PEERSWARM_ROOT") {
            if !root.is_empty() {
                found.push(root.clone());
            }
        }
    }
    #[cfg(target_os = "linux")]
    if !pane.dead && pane.pid > 0 {
        for p in process_tree(pane.pid) {
            if let Ok(raw) = std::fs::read(format!("/proc/{}/environ", p.pid)) {
                for slice in raw.split(|&b| b == 0) {
                    if let Ok(entry) = std::str::from_utf8(slice) {
                        if let Some(val) = entry.strip_prefix("PEERSWARM_ROOT=") {
                            if !val.is_empty() && !found.iter().any(|r| r == val) {
                                found.push(val.to_string());
                            }
                        }
                    }
                }
            }
        }
    }
    found
}

/// Workspace-scoped variant of `resolve_exact_pane` (#145 I9). Rejects panes owned or managed by
/// another workspace sharing the same session/window name on the same tmux server, including
/// legacy unscoped (`@peerswarm_target == target`) or untagged panes whose `PEERSWARM_ROOT`
/// belongs to another workspace.
pub(crate) fn resolve_exact_pane_for_workspace(ws: &Workspace, target: &str) -> Result<ExactPaneLookup> {
    let scoped = scoped_target_tag(ws, target);
    let lookup = resolve_exact_pane_inner(target, Some(&scoped))?;
    let ExactPaneLookup::Found(pane) = lookup else {
        return Ok(lookup);
    };
    if is_tmux_pane_id(target) {
        return Ok(ExactPaneLookup::Found(pane));
    }
    if pane.owner_tag == scoped {
        return Ok(ExactPaneLookup::Found(pane));
    }
    if !pane.managed_tag.is_empty() && pane.managed_tag != scoped && pane.managed_tag != target {
        return Ok(ExactPaneLookup::NotFound);
    }
    // An unscoped or legacy name is not positive workspace ownership.
    // Reuse the same launch/process proof as lifecycle operations.
    let owned = if target == ws.dashboard_tmux_target() {
        dashboard_pane_has_ownership_proof(ws, &pane)
    } else {
        ws.config.peers.keys().find(|id| ws.tmux_target_for(id) == target)
            .is_some_and(|id| peer_pane_has_ownership_proof(ws, id, &pane))
    };
    if !owned {
        return Ok(ExactPaneLookup::NotFound);
    }
    Ok(ExactPaneLookup::Found(pane))
}

fn resolve_exact_pane_inner(target: &str, expected_scoped_tag: Option<&str>) -> Result<ExactPaneLookup> {
    if target.is_empty() || target.trim().is_empty() {
        return Ok(ExactPaneLookup::NotFound);
    }

    // 1. Direct immutable pane ID (`%N`): O(1) query directly on `%N` (no full-server scan, #145 I2).
    if is_tmux_pane_id(target) {
        return query_exact_pane_by_id(target);
    }

    let panes = list_all_panes()?;

    // 2. `windows` layout target (`session:window` or `session:window.pane_index`)
    if let Some((sess, win_spec)) = target.split_once(':') {
        if sess.is_empty() || win_spec.is_empty() {
            return Ok(ExactPaneLookup::NotFound);
        }
        let mut candidates: Vec<&TmuxPane> = panes
            .iter()
            .filter(|p| p.session_name == sess && p.window_name == win_spec)
            .collect();
        if candidates.is_empty() {
            if let Some((win_name, pane_str)) = win_spec.rsplit_once('.') {
                if !win_name.is_empty()
                    && !pane_str.is_empty()
                    && pane_str.bytes().all(|b| b.is_ascii_digit())
                {
                    if let Ok(pane_idx) = pane_str.parse::<i64>() {
                        candidates = panes
                            .iter()
                            .filter(|p| {
                                p.session_name == sess
                                    && p.window_name == win_name
                                    && p.pane_index == pane_idx
                            })
                            .collect();
                    }
                }
            }
        }
        return Ok(select_exact_pane_from_candidates(target, expected_scoped_tag, &candidates));
    }

    // 3. `sessions` layout target (`session`)
    let candidates: Vec<&TmuxPane> = panes
        .iter()
        .filter(|p| p.session_name == target)
        .collect();
    Ok(select_exact_pane_from_candidates(target, expected_scoped_tag, &candidates))
}

fn dedup_panes_by_id<'a>(panes: Vec<&'a TmuxPane>) -> Vec<&'a TmuxPane> {
    let mut seen = std::collections::HashSet::new();
    let mut out = Vec::with_capacity(panes.len());
    for p in panes {
        if seen.insert(p.pane_id.as_str()) {
            out.push(p);
        }
    }
    out
}

fn select_exact_pane_from_candidates(
    target: &str,
    expected_scoped_tag: Option<&str>,
    candidates: &[&TmuxPane],
) -> ExactPaneLookup {
    let unique: Vec<&TmuxPane> = dedup_panes_by_id(candidates.to_vec());
    if unique.is_empty() {
        return ExactPaneLookup::NotFound;
    }

    // 1. Prefer panes explicitly owned by the requested workspace-scoped tag (or matching target tag
    //    when called from target-only utilities without a Workspace).
    let owned: Vec<&TmuxPane> = match expected_scoped_tag {
        Some(scoped) => {
            let ws_owned: Vec<&TmuxPane> = unique
                .iter()
                .copied()
                .filter(|p| p.owner_tag == scoped)
                .collect();
            if !ws_owned.is_empty() {
                ws_owned
            } else {
                // Backward-compatible pre-workspace legacy tag (`@peerswarm_target == target` with no `|`).
                // Never matches a pane carrying another workspace's `<other_ws>|target` tag, and
                // destructive operations STILL enforce full workspace-root proof (#145 I9).
                unique
                    .iter()
                    .copied()
                    .filter(|p| p.owner_tag == target)
                    .collect()
            }
        }
        None => unique
            .iter()
            .copied()
            .filter(|p| tag_matches_target(&p.owner_tag, target))
            .collect(),
    };
    if owned.len() == 1 {
        return ExactPaneLookup::Found(owned[0].clone());
    }
    if owned.len() > 1 {
        return ExactPaneLookup::Ambiguous(describe_ambiguous_panes(target, &owned));
    }

    // 2. No pane carries a matching `@peerswarm_target`. Reject fallback to an untagged pane in ANY
    //    marked or foreign-owned container — even if the marker names a different target or another
    //    workspace (e.g. session A renamed to missing session B with an extra user pane, #145 I4/I9).
    if unique
        .iter()
        .any(|p| !p.managed_tag.is_empty() || !p.owner_tag.is_empty())
    {
        return ExactPaneLookup::NotFound;
    }

    // 3. Completely untagged pre-upgrade or test-created container: uniquely addressable only when
    //    exactly one pane exists. Destructive actions still require positive ownership proof (#145 I5).
    if unique.len() == 1 {
        ExactPaneLookup::Found(unique[0].clone())
    } else {
        ExactPaneLookup::Ambiguous(describe_ambiguous_panes(target, &unique))
    }
}

/// Unquote tmux's `#{pane_start_command}` outer double-quoted stringification (where tmux wraps
/// single-arg shell commands in `"..."` and backslash-escapes `'`, `"`, and `\`).
fn unquote_tmux_start_command(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.len() >= 2 && trimmed.starts_with('"') && trimmed.ends_with('"') {
        let inner = &trimmed[1..trimmed.len() - 1];
        let mut out = String::with_capacity(inner.len());
        let mut chars = inner.chars();
        while let Some(c) = chars.next() {
            if c == '\\' {
                if let Some(next) = chars.next() {
                    out.push(next);
                } else {
                    out.push('\\');
                }
            } else {
                out.push(c);
            }
        }
        out
    } else {
        trimmed.to_string()
    }
}

/// Tokenize a single POSIX shell command/statement into words, honoring `'...'`, `"..."` (with
/// `\"`, `\\`, `\$`, `` \` ``), and unquoted `\x` escapes.
fn split_shell_words(input: &str) -> Vec<String> {
    let mut words = Vec::new();
    let mut cur = String::new();
    let mut in_word = false;
    let mut in_single = false;
    let mut in_double = false;
    let mut chars = input.chars().peekable();
    while let Some(c) = chars.next() {
        if in_single {
            if c == '\'' {
                in_single = false;
            } else {
                cur.push(c);
            }
        } else if in_double {
            if c == '"' {
                in_double = false;
            } else if c == '\\' {
                if let Some(&next) = chars.peek() {
                    if matches!(next, '"' | '\\' | '$' | '`' | '\n') {
                        chars.next();
                        if next != '\n' {
                            cur.push(next);
                        }
                    } else {
                        cur.push('\\');
                    }
                } else {
                    cur.push('\\');
                }
            } else {
                cur.push(c);
            }
        } else {
            match c {
                '\'' => {
                    in_single = true;
                    in_word = true;
                }
                '"' => {
                    in_double = true;
                    in_word = true;
                }
                '\\' => {
                    if let Some(next) = chars.next() {
                        if next != '\n' {
                            cur.push(next);
                            in_word = true;
                        }
                    }
                }
                w if w.is_ascii_whitespace() => {
                    if in_word {
                        words.push(std::mem::take(&mut cur));
                        in_word = false;
                    }
                }
                other => {
                    cur.push(other);
                    in_word = true;
                }
            }
        }
    }
    if in_word {
        words.push(cur);
    }
    words
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ShellSep {
    Semicolon,
    AndAnd,
}

/// Strictly split a legacy launcher shell script into statements joined ONLY by `;` or `&&`
/// (matching `render_shell_command` and `ensure_dashboard_window`). Rejects unsupported shell
/// constructs (pipes `|`, `||`, background `&`, subshells `( )`, command substitution `` ` `` / `$(`,
/// redirections `<` / `>`, unbalanced quotes) so an unowned shell pipeline or multi-command line
/// cannot spoof legacy ownership (#145 I5).
fn parse_strict_launcher_statements(script: &str) -> Option<Vec<(Vec<String>, Option<ShellSep>)>> {
    let mut raw_stmts: Vec<(String, Option<ShellSep>)> = Vec::new();
    let mut cur = String::new();
    let mut in_single = false;
    let mut in_double = false;
    let mut chars = script.chars().peekable();
    while let Some(c) = chars.next() {
        if in_single {
            if c == '\'' {
                in_single = false;
            }
            cur.push(c);
        } else if in_double {
            if c == '\\' {
                cur.push(c);
                let next = chars.next()?;
                cur.push(next);
            } else if c == '`' || (c == '$' && chars.peek() == Some(&'(')) {
                return None;
            } else {
                if c == '"' {
                    in_double = false;
                }
                cur.push(c);
            }
        } else {
            match c {
                '\'' => {
                    in_single = true;
                    cur.push(c);
                }
                '"' => {
                    in_double = true;
                    cur.push(c);
                }
                '\\' => {
                    cur.push(c);
                    let next = chars.next()?;
                    cur.push(next);
                }
                ';' | '\n' => {
                    let s = std::mem::take(&mut cur);
                    if !s.trim().is_empty() {
                        raw_stmts.push((s, Some(ShellSep::Semicolon)));
                    }
                }
                '&' => {
                    if chars.peek() != Some(&'&') {
                        return None; // backgrounding `&` unsupported
                    }
                    chars.next();
                    let s = std::mem::take(&mut cur);
                    if s.trim().is_empty() {
                        return None;
                    }
                    raw_stmts.push((s, Some(ShellSep::AndAnd)));
                }
                '|' | '(' | ')' | '`' | '<' | '>' => return None,
                '$' if chars.peek() == Some(&'(') => return None,
                other => cur.push(other),
            }
        }
    }
    if in_single || in_double {
        return None;
    }
    if !cur.trim().is_empty() {
        raw_stmts.push((cur, None));
    }
    if raw_stmts.is_empty() {
        return None;
    }
    let mut out = Vec::with_capacity(raw_stmts.len());
    for (s, sep) in raw_stmts {
        let words = split_shell_words(&s);
        if words.is_empty() {
            return None;
        }
        out.push((words, sep));
    }
    Some(out)
}

fn is_shell_ident(name: &str) -> bool {
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

#[derive(Debug, Clone)]
struct ParsedLauncherInvocation {
    env: std::collections::HashMap<String, String>,
    argv: Vec<String>,
}

/// Parse a saved tmux `#{pane_start_command}` strictly as a known PeerSwarm launcher form:
/// optional `bash -lc '...'` wrapper containing zero or more `export` / `unset` / `cd <dir>`
/// setup statements followed by ONE final launcher invocation (`[exec] [env] [K=V ...] <cmd>`).
/// Returns the effective environment ON THAT FINAL INVOCATION and its final command argv,
/// rejecting unrelated preceding commands, `unset` of required vars, `env -i`/`env -u`, or
/// unsupported shell forms (#145 I5).
fn parse_saved_launcher_invocation(raw_start_command: &str) -> Option<ParsedLauncherInvocation> {
    let unquoted = unquote_tmux_start_command(raw_start_command);
    if unquoted.is_empty() {
        return None;
    }
    let outer = split_shell_words(&unquoted);
    let inner_script = if outer.len() == 3 {
        let base = Path::new(&outer[0])
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or(&outer[0]);
        if matches!(base, "bash" | "sh") && matches!(outer[1].as_str(), "-c" | "-lc" | "-cl") {
            outer[2].as_str()
        } else {
            unquoted.as_str()
        }
    } else {
        unquoted.as_str()
    };

    let stmts = parse_strict_launcher_statements(inner_script)?;
    let (final_stmt, final_sep) = stmts.last()?;
    if final_sep.is_some() {
        return None;
    }

    let mut env = std::collections::HashMap::<String, String>::new();
    for (stmt, sep) in &stmts[..stmts.len() - 1] {
        match stmt.first().map(String::as_str) {
            Some("export") if *sep == Some(ShellSep::Semicolon) => {
                if stmt.len() < 2 {
                    return None;
                }
                for arg in &stmt[1..] {
                    let Some((k, v)) = arg.split_once('=') else {
                        return None;
                    };
                    if !is_shell_ident(k) {
                        return None;
                    }
                    env.insert(k.to_string(), v.to_string());
                }
            }
            Some("unset") if *sep == Some(ShellSep::Semicolon) => {
                if stmt.len() < 2 {
                    return None;
                }
                for arg in &stmt[1..] {
                    if !is_shell_ident(arg) {
                        return None;
                    }
                    env.remove(arg);
                }
            }
            Some("cd") if stmt.len() == 2 => {
                // Allowed only as `cd <worktree> && exec ...` (or `;`).
            }
            _ => return None, // Reject any other preceding command!
        }
    }

    // Parse inline env/exec prefix ONLY on the final launcher invocation itself.
    let mut idx = 0usize;
    while idx < final_stmt.len() {
        let tok = final_stmt[idx].as_str();
        if tok == "exec" {
            idx += 1;
            continue;
        }
        if tok == "env" {
            idx += 1;
            // Reject `env -i`, `env -u ...`, or any flags that clear/alter inherited env.
            if final_stmt.get(idx).is_some_and(|next| next.starts_with('-')) {
                return None;
            }
            continue;
        }
        if let Some((k, v)) = tok.split_once('=') {
            if is_shell_ident(k) {
                env.insert(k.to_string(), v.to_string());
                idx += 1;
                continue;
            }
        }
        break;
    }
    if idx >= final_stmt.len() {
        return None;
    }
    Some(ParsedLauncherInvocation {
        env,
        argv: final_stmt[idx..].to_vec(),
    })
}

fn workspace_root_variants(ws: &Workspace) -> Vec<String> {
    let mut roots = vec![ws.repo_root.display().to_string()];
    if let Ok(canon) = ws.repo_root.canonicalize() {
        let s = canon.display().to_string();
        if !roots.contains(&s) {
            roots.push(s);
        }
    }
    roots
}

fn expected_peer_executables(peer_cfg: &PeerConfig) -> Vec<String> {
    let mut exes = Vec::new();
    if let Some(exe) = &peer_cfg.executable {
        let trimmed = exe.trim();
        if !trimmed.is_empty() {
            exes.push(trimmed.to_string());
        }
    }
    for acc in &peer_cfg.accounts {
        if let Some(exe) = &acc.executable {
            let trimmed = exe.trim();
            if !trimmed.is_empty() && !exes.iter().any(|e| e == trimmed) {
                exes.push(trimmed.to_string());
            }
        }
    }
    if peer_cfg.cli != "custom" && !peer_cfg.cli.trim().is_empty() {
        let cli = peer_cfg.cli.trim().to_string();
        if !exes.contains(&cli) {
            exes.push(cli);
        }
    }
    exes
}

fn strip_exec_env_prefix(argv: &[String]) -> &[String] {
    let mut idx = 0usize;
    while idx < argv.len() {
        let tok = argv[idx].as_str();
        if tok == "exec" || tok == "env" {
            idx += 1;
        } else if tok.contains('=') && !tok.starts_with('/') && !tok.starts_with('.') {
            idx += 1;
        } else {
            break;
        }
    }
    &argv[idx..]
}

fn path_matches_expected(actual: &str, expected: &str) -> bool {
    if actual == expected {
        return true;
    }
    if expected.contains('/') {
        let ap = Path::new(actual);
        let ep = Path::new(expected);
        if let (Ok(ac), Ok(ec)) = (ap.canonicalize(), ep.canonicalize()) {
            return ac == ec;
        }
        false
    } else {
        Path::new(actual)
            .file_name()
            .and_then(|s| s.to_str())
            .is_some_and(|name| name == expected)
    }
}

/// Extract ONLY the exact script operand position for supported interpreter forms (#145 R4 I2).
/// Rejects ambiguous flag forms (e.g. `-c`, `-m`, `-e`, `-S`, `-u`) and never scans arbitrary
/// later data arguments as script paths.
fn interpreter_script_operand(cmd: &[String]) -> Option<&str> {
    let prog = cmd.first()?;
    let prog_base = Path::new(prog)
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or(prog);
    const INTERPRETERS: &[&str] = &["bash", "sh", "dash", "zsh", "python", "python3", "node"];
    if prog_base == "env" {
        // Support only unambiguous `env <interpreter> <script> [args...]` with no flags on `env` or `<interpreter>`.
        let interp = cmd.get(1)?;
        if interp.starts_with('-') || interp.contains('=') {
            return None;
        }
        let interp_base = Path::new(interp)
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or(interp);
        if !INTERPRETERS.contains(&interp_base) {
            return None;
        }
        let script = cmd.get(2)?;
        return (!script.is_empty() && !script.starts_with('-')).then_some(script.as_str());
    }
    if INTERPRETERS.contains(&prog_base) {
        let script = cmd.get(1)?;
        return (!script.is_empty() && !script.starts_with('-')).then_some(script.as_str());
    }
    None
}

fn argv_matches_peer_executable(argv: &[String], expected_exes: &[String]) -> bool {
    let cmd = strip_exec_env_prefix(argv);
    let Some(prog) = cmd.first() else {
        return false;
    };
    if expected_exes.iter().any(|exp| path_matches_expected(prog, exp)) {
        return true;
    }
    // Interpreted wrapper scripts (e.g. `#!/usr/bin/env bash` or `python3 <script>`) appear in
    // `/proc/<pid>/cmdline` as `[interpreter, script_path, ...]`: match ONLY the exact script
    // operand position, never arbitrary data arguments (#145 R4 I2).
    if let Some(script) = interpreter_script_operand(cmd) {
        if expected_exes
            .iter()
            .filter(|exp| exp.contains('/'))
            .any(|exp| path_matches_expected(script, exp))
        {
            return true;
        }
    }
    false
}

fn is_peerswarm_serve_argv(argv: &[String]) -> bool {
    let cmd = strip_exec_env_prefix(argv);
    let Some(prog) = cmd.first() else {
        return false;
    };
    let mut expected_bins = vec!["peerswarm".to_string()];
    if let Ok(cur) = std::env::current_exe() {
        expected_bins.push(cur.display().to_string());
    }
    let is_ps_bin = expected_bins.iter().any(|exp| path_matches_expected(prog, exp));
    if !is_ps_bin {
        return false;
    }
    // Require `serve` as the CLI subcommand (allowing leading global flags such as `--root <dir>`).
    let mut i = 1usize;
    while i < cmd.len() {
        let arg = cmd[i].as_str();
        if arg == "serve" {
            return true;
        }
        if matches!(arg, "--root" | "--state-dir" | "--config") {
            i += 2;
            continue;
        }
        if arg.starts_with('-') {
            i += 1;
            continue;
        }
        return false;
    }
    false
}

fn proc_environ_matches(pid: i64, required_pairs: &[(&str, &[String])]) -> bool {
    #[cfg(target_os = "linux")]
    {
        if pid <= 0 {
            return false;
        }
        let Ok(raw) = std::fs::read(format!("/proc/{pid}/environ")) else {
            return false;
        };
        let entries: Vec<&str> = raw
            .split(|&b| b == 0)
            .filter_map(|slice| std::str::from_utf8(slice).ok())
            .collect();
        required_pairs.iter().all(|(key, allowed_vals)| {
            let prefix = format!("{key}=");
            entries.iter().any(|entry| {
                entry
                    .strip_prefix(&prefix)
                    .is_some_and(|v| allowed_vals.iter().any(|allowed| allowed == v))
            })
        })
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (pid, required_pairs);
        false
    }
}

fn proc_cmdline_args(pid: i64) -> Option<Vec<String>> {
    #[cfg(target_os = "linux")]
    {
        if pid <= 0 {
            return None;
        }
        let raw = std::fs::read(format!("/proc/{pid}/cmdline")).ok()?;
        let args: Vec<String> = raw
            .split(|&b| b == 0)
            .filter_map(|slice| std::str::from_utf8(slice).ok())
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .collect();
        (!args.is_empty()).then_some(args)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = pid;
        None
    }
}

/// Positive ownership proof for a peer pane.
/// - Workspace-scoped tagged panes (`@peerswarm_target == "<ws_id>|<target>"`) pass immediately (#145 I9).
/// - Panes tagged for a DIFFERENT workspace or target are rejected immediately.
/// - Untagged or pre-workspace legacy-tagged (`@peerswarm_target == "<target>"`) panes MUST prove
///   BOTH `(PEERSWARM_ROOT, PEERSWARM_PEER)` AND the configured coordinator executable on the matched
///   launcher invocation (`parse_saved_launcher_invocation`, #145 I5) or in a live process of the
///   pane's process tree, rejecting unrelated shells, earlier-statement env spoofing, or foreign workspaces.
fn peer_pane_has_ownership_proof(ws: &Workspace, peer_id: &str, pane: &TmuxPane) -> bool {
    let target = ws.tmux_target_for(peer_id);
    let scoped = scoped_target_tag(ws, &target);
    if pane.owner_tag == scoped {
        return true;
    }
    // Reject any pane explicitly tagged for another workspace or another target.
    if !pane.owner_tag.is_empty() && pane.owner_tag != target {
        return false;
    }
    let Some(peer_cfg) = ws.config.peers.get(peer_id) else {
        return false;
    };
    let expected_exes = expected_peer_executables(peer_cfg);
    if expected_exes.is_empty() {
        return false;
    }
    let roots = workspace_root_variants(ws);
    let peer_vals = [peer_id.to_string()];

    // 1. Saved `pane_start_command` proof on the matched launcher invocation (#145 I5).
    if let Some(inv) = parse_saved_launcher_invocation(&pane.start_command) {
        if inv.env.get("PEERSWARM_PEER").map(String::as_str) == Some(peer_id)
            && inv
                .env
                .get("PEERSWARM_ROOT")
                .is_some_and(|r| roots.iter().any(|allowed| allowed == r))
            && argv_matches_peer_executable(&inv.argv, &expected_exes)
        {
            return true;
        }
    }

    // 2. Live process tree proof: a live process must have BOTH matching env vars AND expected exe.
    if !pane.dead && pane.pid > 0 {
        for p in process_tree(pane.pid) {
            if proc_environ_matches(
                p.pid,
                &[("PEERSWARM_PEER", &peer_vals), ("PEERSWARM_ROOT", &roots)],
            ) && proc_cmdline_args(p.pid)
                .is_some_and(|args| argv_matches_peer_executable(&args, &expected_exes))
            {
                return true;
            }
        }
    }
    false
}

fn verify_peer_pane_ownership(ws: &Workspace, peer_id: &str, pane: &TmuxPane, action: &str) -> Result<()> {
    if peer_pane_has_ownership_proof(ws, peer_id, pane) {
        return Ok(());
    }
    let target = ws.tmux_target_for(peer_id);
    bail!(
        "refusing to {action} {peer_id}: pane {} in tmux target '{target}' lacks workspace-scoped {PEERSWARM_TARGET_OPT} tag and verified PeerSwarm ownership proof (PEERSWARM_ROOT/PEERSWARM_PEER + coordinator executable)",
        pane.pane_id
    )
}

/// What the workspace lookup's `NotFound` means for a peer or dashboard target (#145, review #497). That lookup finds only
/// panes this workspace can prove it owns. If the target (`session`, or `session:window`) still holds a pane
/// with no ownership tag, outside any managed container, and not declared by another workspace's
/// `PEERSWARM_ROOT`, the target is occupied by something unverified. Callers that would report the peer
/// as absent refuse instead. Panes in a managed container, or owned or declared by another workspace,
/// still count as absent. Returns that pane's id. A tmux error is an `Err`, so callers fail closed.
fn unverified_target_occupant(ws: &Workspace, target: &str) -> Result<Option<String>> {
    let (session, window) = match target.split_once(':') {
        Some((s, w)) => (s, Some(w)),
        None => (target, None),
    };
    let ours = workspace_root_variants(ws);
    Ok(list_all_panes()?
        .into_iter()
        .find(|p| {
            p.session_name == session
                && window.is_none_or(|w| p.window_name == w)
                && p.owner_tag.is_empty()
                && p.managed_tag.is_empty()
                && pane_declared_workspace_roots(p).iter().all(|root| ours.contains(root))
        })
        .map(|p| p.pane_id))
}

fn dashboard_pane_has_ownership_proof(ws: &Workspace, pane: &TmuxPane) -> bool {
    let target = ws.dashboard_tmux_target();
    let scoped = scoped_target_tag(ws, &target);
    if pane.owner_tag == scoped {
        return true;
    }
    if !pane.owner_tag.is_empty() && pane.owner_tag != target {
        return false;
    }
    let roots = workspace_root_variants(ws);
    if let Some(inv) = parse_saved_launcher_invocation(&pane.start_command) {
        if inv
            .env
            .get("PEERSWARM_ROOT")
            .is_some_and(|r| roots.iter().any(|allowed| allowed == r))
            && is_peerswarm_serve_argv(&inv.argv)
        {
            return true;
        }
    }
    if !pane.dead && pane.pid > 0 {
        for p in process_tree(pane.pid) {
            if proc_environ_matches(p.pid, &[("PEERSWARM_ROOT", &roots)])
                && proc_cmdline_args(p.pid).is_some_and(|args| is_peerswarm_serve_argv(&args))
            {
                return true;
            }
        }
    }
    false
}


/// Guard before creating a new window inside an existing tmux session:
/// - Refuses to inject a window into a session owned/managed by another workspace (#145 I9).
/// - In `sessions` layout (`win_name.is_none()`), refuses if the session is owned by another target.
/// - In `windows` layout (`win_name.is_some()`), distinguishes an absent window from an occupied
///   but ineligible window of the exact same name so `new-window` never creates a duplicate window
///   name (#145 R4 I1).
fn verify_session_available_for_workspace(
    ws: &Workspace,
    session_id: &str,
    expected_scoped_tag: &str,
    win_name: Option<&str>,
    label: &str,
) -> Result<()> {
    let ws_id = workspace_tag_id(ws);
    let expected_roots = workspace_root_variants(ws);
    let panes: Vec<TmuxPane> = list_all_panes()?
        .into_iter()
        .filter(|p| p.session_id == session_id)
        .collect();
    for p in &panes {
        if tag_belongs_to_other_workspace(&p.owner_tag, &ws_id)
            || tag_belongs_to_other_workspace(&p.managed_tag, &ws_id)
            || pane_declared_workspace_roots(p).iter().any(|root| !expected_roots.contains(root))
        {
            bail!(
                "refusing to launch {label}: tmux session {session_id} belongs to another workspace"
            );
        }
        if let Some(expected_win) = win_name {
            if p.window_name == expected_win {
                bail!(
                    "refusing to launch {label}: tmux session {session_id} already has an occupied ineligible window named '{expected_win}'"
                );
            }
        } else if p.owner_tag != expected_scoped_tag
            || (!p.managed_tag.is_empty() && p.managed_tag != expected_scoped_tag)
        {
            // Existing legacy-owned panes are resolved/adopted above, not
            // treated as vacant sessions. Creation needs positive scope here.
            bail!(
                "refusing to launch {label}: tmux session {session_id} does not have positive ownership proof for this target"
            );
        }
    }
    Ok(())
}

/// Explicitly adopt a verified legacy (pre-upgrade, untagged or pre-workspace-tagged) coordinator
/// pane by writing workspace-scoped `@peerswarm_target` and `@peerswarm_managed_target`.
/// Returns `Ok(true)` if the pane was already scoped-tagged or verified and newly tagged,
/// `Ok(false)` if the target does not exist, and `Err` if ambiguous, unverified, or tagging fails.
pub fn adopt_legacy_peer_pane(ws: &Workspace, peer_id: &str) -> Result<bool> {
    if !ws.config.peers.contains_key(peer_id) {
        bail!("unknown peer '{peer_id}'");
    }
    let target = ws.tmux_target_for(peer_id);
    let scoped = scoped_target_tag(ws, &target);
    let (_sess, win) = ws.tmux_session_for(peer_id);
    match resolve_exact_pane_for_workspace(ws, &target)? {
        ExactPaneLookup::NotFound => match unverified_target_occupant(ws, &target)? {
            Some(pane_id) => bail!(
                "refusing to adopt {peer_id}: pane {pane_id} in tmux target '{target}' has no verified PeerSwarm ownership"
            ),
            None => Ok(false),
        },
        ExactPaneLookup::Ambiguous(msg) => bail!("refusing to adopt {peer_id}: {msg}"),
        ExactPaneLookup::Found(pane) => {
            if pane.owner_tag == scoped && pane.managed_tag == scoped {
                return Ok(true);
            }
            verify_peer_pane_ownership(ws, peer_id, &pane, "adopt")?;
            let prior = (!pane.owner_tag.is_empty()).then_some(pane.owner_tag.as_str());
            tag_managed_pane(
                &pane.pane_id,
                &pane.session_id,
                &pane.window_id,
                &scoped,
                win.is_none(),
                prior,
            )?;
            Ok(true)
        }
    }
}

pub(crate) fn require_exact_pane(target: &str) -> Result<TmuxPane> {
    match resolve_exact_pane(target)? {
        ExactPaneLookup::Found(pane) => Ok(pane),
        ExactPaneLookup::NotFound => bail!("tmux target '{target}' not found"),
        ExactPaneLookup::Ambiguous(msg) => bail!("{msg}"),
    }
}

pub(crate) fn require_exact_pane_for_workspace(ws: &Workspace, target: &str) -> Result<TmuxPane> {
    match resolve_exact_pane_for_workspace(ws, target)? {
        ExactPaneLookup::Found(pane) => Ok(pane),
        ExactPaneLookup::NotFound => bail!("tmux target '{target}' not found"),
        ExactPaneLookup::Ambiguous(msg) => bail!("{msg}"),
    }
}

fn parse_created_pane(stdout: &[u8], context: &str) -> Result<CreatedPane> {
    let text = String::from_utf8_lossy(stdout);
    let line = text.lines().next().unwrap_or("").trim();
    let fields: Vec<&str> = line.split(TMUX_FIELD_SEP).collect();
    if fields.len() != 3
        || !is_tmux_session_id(fields[0])
        || !is_tmux_window_id(fields[1])
        || !is_tmux_pane_id(fields[2])
    {
        bail!("tmux {context} returned unexpected ids: '{}'", line);
    }
    Ok(CreatedPane {
        session_id: fields[0].to_string(),
        window_id: fields[1].to_string(),
        pane_id: fields[2].to_string(),
    })
}

fn tag_managed_pane(
    pane_id: &str,
    session_id: &str,
    window_id: &str,
    target_tag: &str,
    is_sessions_layout: bool,
    prior_pane_tag: Option<&str>,
) -> Result<()> {
    let ExactPaneLookup::Found(pane) = query_exact_pane_by_id(pane_id)? else {
        bail!("refusing to tag a missing pane");
    };
    if pane.session_id != session_id || pane.window_id != window_id
        || pane.owner_tag != prior_pane_tag.unwrap_or("")
    {
        bail!("refusing to tag pane {pane_id}: prior ownership or container changed");
    }
    // An unnamed window (the `sessions` layout) keeps tmux's automatic-rename, so its name is not pinned (#704).
    let identity_target = |p: &TmuxPane| {
        if is_sessions_layout { p.session_name.clone() } else { format!("{}:{}", p.session_name, p.window_name) }
    };
    let identity = PaneIdentity::from_resolved(&pane, &identity_target(&pane));
    let mut conds = identity.format_conditions().context("could not verify ownership tag target")?;
    conds.push(format!("#{{==:#{{session_id}},{session_id}}}"));
    conds.push(format!("#{{==:#{{window_id}},{window_id}}}"));
    let container = if is_sessions_layout {
        format!("set-option -t {session_id} {PEERSWARM_MANAGED_OPT} {}", tmux_cmd_quote(target_tag))
    } else {
        format!("set-option -w -t {window_id} {PEERSWARM_MANAGED_OPT} {}", tmux_cmd_quote(target_tag))
    };
    let wrote_pane_tag = pane.owner_tag != target_tag;
    let cmd = if wrote_pane_tag {
        format!("set-option -p -t {pane_id} {PEERSWARM_TARGET_OPT} {} ; {container}", tmux_cmd_quote(target_tag))
    } else {
        container
    };
    let result = tmux_if_guarded(pane_id, conds, &cmd, false, "workspace ownership tagging");
    if !matches!(&result, Ok(true)) {
        // Roll back only a partial write of our tag on the original container.
        // A changed owner/container or a completed container write is left intact.
        if wrote_pane_tag {
            let mut after = pane.clone();
            after.owner_tag = target_tag.to_owned();
            let rollback_identity = PaneIdentity::from_resolved(&after, &identity_target(&after));
            if let Some(mut rollback_conds) = rollback_identity.format_conditions() {
                rollback_conds.push(format!("#{{==:#{{session_id}},{session_id}}}"));
                rollback_conds.push(format!("#{{==:#{{window_id}},{window_id}}}"));
                let rollback = match prior_pane_tag {
                    Some(prev) => format!("set-option -p -t {pane_id} {PEERSWARM_TARGET_OPT} {}", tmux_cmd_quote(prev)),
                    None => format!("set-option -p -u -t {pane_id} {PEERSWARM_TARGET_OPT}"),
                };
                let _ = tmux_if_guarded(pane_id, rollback_conds, &rollback, false, "ownership tag rollback");
            }
        }
        return result.and_then(|_| anyhow::bail!("refusing to tag pane {pane_id}: identity changed"));
    }
    Ok(())
}

/// Atomically guard `kill-pane` inside tmux against post-signaling identity or PID changes (#145 R4 I10).
/// Returns `Ok(true)` if the pane was killed or already gone, `Ok(false)` if it changed and was refused.
fn kill_exact_pane_guarded(
    pane: &TmuxPane,
    target: &str,
    expected_pid: Option<i64>,
    label: &str,
) -> Result<bool> {
    let identity = PaneIdentity::from_resolved(pane, target);
    let Some(mut conds) = identity.format_conditions() else {
        return Ok(false);
    };
    conds.push(format!("#{{==:#{{session_id}},{}}}", pane.session_id));
    conds.push(format!("#{{==:#{{window_id}},{}}}", pane.window_id));
    if let Some(pid) = expected_pid {
        conds.push(format!("#{{||:#{{==:#{{pane_dead}},1}},#{{==:#{{pane_pid}},{pid}}}}}"));
    } else if pane.dead {
        conds.push("#{==:#{pane_dead},1}".to_string());
    } else {
        return Ok(false);
    }
    let killed = tmux_if_guarded(
        &pane.pane_id,
        conds,
        &format!("kill-pane -t {}", pane.pane_id),
        true,
        label,
    )?;
    if killed {
        return Ok(true);
    }
    // Only verified absence means already stopped; lookup failure is not absence.
    Ok(matches!(query_exact_pane_by_id(&pane.pane_id)?, ExactPaneLookup::NotFound))
}


fn lock_window_size(window_id: &str, size: Option<(u16, u16)>) {
    if let Some((w, h)) = size {
        let w_s = w.to_string();
        let h_s = h.to_string();
        let _ = tmux_cmd(&["set-window-option", "-t", window_id, "window-size", "manual"]);
        let _ = tmux_cmd(&["resize-window", "-t", window_id, "-x", &w_s, "-y", &h_s]);
    }
}

#[allow(clippy::too_many_arguments)]
fn create_exact_session(
    sess_name: &str,
    win_name: Option<&str>,
    workdir: &str,
    shell_cmd: &str,
    target_tag: &str,
    remain_on_exit: bool,
    window_size: Option<(u16, u16)>,
    label: &str,
) -> Result<CreatedPane> {
    let fmt = format!("#{{session_id}}{TMUX_FIELD_SEP}#{{window_id}}{TMUX_FIELD_SEP}#{{pane_id}}");
    let mut args: Vec<String> = vec![
        "new-session".into(),
        "-d".into(),
        "-P".into(),
        "-F".into(),
        fmt,
        "-s".into(),
        sess_name.to_string(),
        "-c".into(),
        workdir.to_string(),
    ];
    if let Some((w, h)) = window_size {
        args.push("-x".into());
        args.push(w.to_string());
        args.push("-y".into());
        args.push(h.to_string());
    }
    if let Some(w) = win_name {
        args.push("-n".into());
        args.push(w.to_string());
    }
    args.push(shell_cmd.to_string());
    let refs: Vec<&str> = args.iter().map(String::as_str).collect();
    let out = tmux_cmd(&refs)?;
    if !out.status.success() {
        bail!(
            "tmux new-session failed for {label}: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    let created = parse_created_pane(&out.stdout, &format!("new-session ({label})"))?;
    if remain_on_exit {
        let _ = tmux_cmd(&["set-option", "-t", &created.session_id, "remain-on-exit", "on"]);
        let _ = tmux_cmd(&["set-window-option", "-t", &created.window_id, "remain-on-exit", "on"]);
    }
    lock_window_size(&created.window_id, window_size);
    if let Err(err) = tag_managed_pane(
        &created.pane_id,
        &created.session_id,
        &created.window_id,
        target_tag,
        win_name.is_none(),
        None,
    ) {
        let _ = tmux_cmd(&["kill-pane", "-t", &created.pane_id]);
        return Err(err);
    }
    Ok(created)
}

#[allow(clippy::too_many_arguments)]
fn create_exact_window(
    session_id: &str,
    win_name: Option<&str>,
    workdir: &str,
    shell_cmd: &str,
    target_tag: &str,
    remain_on_exit: bool,
    window_size: Option<(u16, u16)>,
    label: &str,
) -> Result<CreatedPane> {
    let fmt = format!("#{{session_id}}{TMUX_FIELD_SEP}#{{window_id}}{TMUX_FIELD_SEP}#{{pane_id}}");
    let mut args: Vec<String> = vec![
        "new-window".into(),
        "-d".into(),
        "-P".into(),
        "-F".into(),
        fmt,
        "-t".into(),
        session_id.to_string(),
    ];
    if let Some(w) = win_name {
        args.push("-n".into());
        args.push(w.to_string());
    }
    args.extend([
        "-c".into(),
        workdir.to_string(),
        shell_cmd.to_string(),
    ]);
    let refs: Vec<&str> = args.iter().map(String::as_str).collect();
    let out = tmux_cmd(&refs)?;
    if !out.status.success() {
        bail!(
            "tmux new-window failed for {label}: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    let created = parse_created_pane(&out.stdout, &format!("new-window ({label})"))?;
    if remain_on_exit {
        let _ = tmux_cmd(&["set-window-option", "-t", &created.window_id, "remain-on-exit", "on"]);
    }
    lock_window_size(&created.window_id, window_size);
    if let Err(err) = tag_managed_pane(
        &created.pane_id,
        &created.session_id,
        &created.window_id,
        target_tag,
        win_name.is_none(),
        None,
    ) {
        let _ = tmux_cmd(&["kill-pane", "-t", &created.pane_id]);
        return Err(err);
    }
    Ok(created)
}

/// Tests in other modules: start `shell_cmd` in a new `session` (with `window`, or none in the
/// `sessions` layout) the way a launch starts a coordinator pane, through `create_exact_session`.
/// The pane gets `ws`'s exact ownership tags for `session[:window]`, so the workspace-scoped lookup
/// finds it with the same evidence it needs in production. Runs on the thread's scratch tmux
/// server only (`ScopedTestTmuxSocket`). Returns the new pane's id.
#[cfg(test)]
pub(crate) fn create_owned_session_for_test(
    ws: &Workspace,
    session: &str,
    window: Option<&str>,
    workdir: &Path,
    shell_cmd: &str,
) -> Result<String> {
    if current_thread_test_tmux_socket().is_none() {
        bail!("refusing to create a test session without this thread's scratch tmux socket");
    }
    let target = match window {
        Some(w) => format!("{session}:{w}"),
        None => session.to_string(),
    };
    let created = create_exact_session(
        session,
        window,
        &workdir.display().to_string(),
        shell_cmd,
        &scoped_target_tag(ws, &target),
        ws.config.tmux.remain_on_exit,
        None,
        "test",
    )?;
    Ok(created.pane_id)
}

/// Atomically verify session/window, ownership tags, and observed pane state (`MustBeDead` /
/// `LivePid` / `DeadOrPid`) inside tmux in the SAME `if-shell -F` command as `respawn-pane`
/// (#145 R4 I8/I11). Returns `Ok(true)` if respawned, `Ok(false)` if refused because the pane
/// changed (e.g. a dead pane came back alive before watchdog recovery).
#[allow(clippy::too_many_arguments)]
fn respawn_exact_pane_guarded(
    pane: &TmuxPane,
    target: &str,
    expectation: RespawnExpectation,
    workdir: &str,
    shell_cmd: &str,
    target_tag: &str,
    is_sessions_layout: bool,
    remain_on_exit: bool,
    window_size: Option<(u16, u16)>,
    label: &str,
) -> Result<bool> {
    let mut tagged = pane.clone();
    if pane.owner_tag != target_tag || pane.managed_tag != target_tag {
        let prior = (!pane.owner_tag.is_empty()).then_some(pane.owner_tag.as_str());
        tag_managed_pane(&pane.pane_id, &pane.session_id, &pane.window_id, target_tag, is_sessions_layout, prior)?;
        tagged.owner_tag = target_tag.to_owned();
        tagged.managed_tag = target_tag.to_owned();
    }
    let pane = &tagged;
    let identity = PaneIdentity::from_resolved(pane, target);
    let Some(mut conds) = identity.format_conditions() else {
        return Ok(false);
    };
    conds.push(format!("#{{==:#{{session_id}},{}}}", pane.session_id));
    conds.push(format!("#{{==:#{{window_id}},{}}}", pane.window_id));
    let k_flag = match expectation {
        RespawnExpectation::MustBeDead => {
            conds.push("#{==:#{pane_dead},1}".to_string());
            ""
        }
        RespawnExpectation::LivePid(pid) => {
            conds.push("#{==:#{pane_dead},0}".to_string());
            conds.push(format!("#{{==:#{{pane_pid}},{pid}}}"));
            "-k "
        }
        RespawnExpectation::DeadOrPid(pid) => {
            conds.push(format!("#{{||:#{{==:#{{pane_dead}},1}},#{{==:#{{pane_pid}},{pid}}}}}"));
            "-k "
        }
    };
    let respawn_only = format!(
        "respawn-pane {k_flag}-t {} -c {} {}",
        pane.pane_id,
        tmux_cmd_quote(workdir),
        tmux_cmd_quote(shell_cmd),
    );
    let respawn_cmd = if let Some((w, h)) = window_size {
        format!(
            "set-window-option -t {} window-size manual ; resize-window -t {} -x {} -y {} ; {respawn_only}",
            pane.window_id, pane.window_id, w, h
        )
    } else {
        respawn_only
    };
    let respawned = tmux_if_guarded(&pane.pane_id, conds, &respawn_cmd, false, label)?;
    if !respawned {
        return Ok(false);
    }
    if remain_on_exit {
        let _ = tmux_cmd(&["set-window-option", "-t", &pane.window_id, "remain-on-exit", "on"]);
    }
    Ok(true)
}

/// Resize the exact window owning `target` to `width`x`height` (setting `window-size manual` on
/// that exact `@window_id` only). Fails closed if `target` is missing or ambiguous.
pub fn resize_exact_window(target: &str, width: u16, height: u16) -> Result<()> {
    let pane = require_exact_pane(target)?;
    // Like every other guarded command: the window name is pinned only when `target` names the window (#704).
    let identity = PaneIdentity::from_resolved(&pane, target);
    let mut conds = identity.format_conditions().context("could not verify resize identity")?;
    conds.push(format!("#{{==:#{{session_id}},{}}}", pane.session_id));
    conds.push(format!("#{{==:#{{window_id}},{}}}", pane.window_id));
    let commands = format!(
        "set-window-option -t {} window-size manual ; resize-window -t {} -x {} -y {}",
        pane.window_id, pane.window_id, width, height
    );
    if !tmux_if_guarded(&pane.pane_id, conds, &commands, false, target)? {
        bail!("refusing resize: pane identity changed for {target}");
    }
    Ok(())
}

/// Ensure Codex's managed remote-control daemon is started BEFORE launching the Codex TUI
/// so remote mobile/desktop clients can connect instead of racing an unmanaged `app-server`.
pub fn ensure_codex_remote_control_started(ws: &Workspace, peer: &PeerConfig) {
    let exe = peer.executable.as_deref().unwrap_or("codex");
    match Command::new(exe)
        .args(["remote-control", "start", "--json"])
        .output()
    {
        Ok(o) if o.status.success() => {
            crate::db::append_swarm_log(
                ws,
                "INFO",
                "codex-rc",
                "Ensured codex remote-control daemon is running before launch",
            );
        }
        Ok(o) => {
            let msg = String::from_utf8_lossy(&o.stderr);
            let out = String::from_utf8_lossy(&o.stdout);
            crate::db::append_swarm_log(
                ws,
                "WARN",
                "codex-rc",
                &format!(
                    "codex remote-control start returned {}: {} {}",
                    o.status,
                    msg.trim(),
                    out.trim()
                ),
            );
        }
        Err(e) => {
            crate::db::append_swarm_log(
                ws,
                "WARN",
                "codex-rc",
                &format!("could not run `{exe} remote-control start`: {e}"),
            );
        }
    }
}

pub(crate) fn dated_session_name(
    ws: &Workspace,
    peer_id: &str,
    peer: &PeerConfig,
    account_id: Option<&str>,
) -> String {
    let base = peer
        .remote_control_name
        .clone()
        .unwrap_or_else(|| format!("{}-{peer_id}", ws.config.project.name));
    let date = chrono::Local::now().format("%Y-%m-%d");
    match account_id
        .map(str::trim)
        .filter(|s| !s.is_empty() && *s != "default")
    {
        Some(acc) => format!("{base} {date} ({acc})"),
        None => format!("{base} {date}"),
    }
}

pub(crate) fn grok_home_for_peer_account(
    peer: &PeerConfig,
    account: Option<&AccountConfig>,
) -> PathBuf {
    let home = std::env::var("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("/root"));
    if let Some(acc) = account {
        if let Some(v) = acc.env.get("GROK_HOME").filter(|s| !s.trim().is_empty()) {
            return PathBuf::from(expand_env_value(v));
        }
        if let Some(ref pdir) = acc.profile_dir {
            if !pdir.trim().is_empty() {
                return PathBuf::from(expand_env_value(pdir));
            }
        }
    }
    if let Some(v) = peer.env.get("GROK_HOME").filter(|s| !s.trim().is_empty()) {
        return PathBuf::from(expand_env_value(v));
    }
    home.join(".grok")
}

fn load_grok_trusted_folders(grok_home: &Path) -> std::collections::HashSet<PathBuf> {
    let mut out = std::collections::HashSet::new();
    let path = grok_home.join("trusted_folders.toml");
    let Ok(raw) = std::fs::read_to_string(&path) else {
        return out;
    };
    let Ok(val) = toml::from_str::<toml::Value>(&raw) else {
        return out;
    };
    let Some(folders) = val.get("folders").and_then(|v| v.as_table()) else {
        return out;
    };
    for (dir, entry) in folders {
        let trusted = entry
            .get("trusted")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        if trusted {
            let p = PathBuf::from(dir);
            if let Ok(canon) = std::fs::canonicalize(&p) {
                out.insert(canon);
            }
            out.insert(p);
        }
    }
    out
}

fn grok_all_share_parent(wt_path: &Path, add_dirs: &[String]) -> bool {
    let wt_canon = std::fs::canonicalize(wt_path).unwrap_or_else(|_| wt_path.to_path_buf());
    let Some(wt_parent) = wt_canon.parent() else {
        return false;
    };
    add_dirs.iter().all(|d| {
        let p = PathBuf::from(d);
        let canon = std::fs::canonicalize(&p).unwrap_or(p);
        canon.parent() == Some(wt_parent)
    })
}

pub fn build_launch_plan(
    ws: &Workspace,
    peer_id: &str,
    peer: &PeerConfig,
    account: Option<&AccountConfig>,
    sessions: &mut SessionsStore,
    fresh: bool,
) -> LaunchPlan {
    let worktree = ws.peer_main_worktree(peer_id);
    let wt_path = if worktree.exists() {
        worktree
    } else {
        ws.repo_root.clone()
    };

    let existing_session = if fresh {
        None
    } else {
        peer.session_id
            .clone()
            .or_else(|| sessions.peers.get(peer_id).cloned())
    };
    let resumed = existing_session.is_some();
    let session_id = existing_session.unwrap_or_else(|| uuid::Uuid::new_v4().to_string());

    let account_id = account
        .map(|a| a.id.clone())
        .unwrap_or_else(|| "default".to_string());
    let exe = account
        .and_then(|a| a.executable.clone())
        .or_else(|| peer.executable.clone())
        .unwrap_or_else(|| peer.cli.clone());
    let mut argv = vec![exe];

    let mut add_dirs: Vec<String> = vec![
        ws.repo_root.display().to_string(),
        ws.state_dir.display().to_string(),
    ];
    for extra in &peer.add_dirs {
        let p = if extra.starts_with('/') {
            extra.clone()
        } else {
            ws.repo_root.join(extra).display().to_string()
        };
        if !add_dirs.contains(&p) {
            add_dirs.push(p);
        }
    }

    match peer.cli.as_str() {
        "agy" => {
            if resumed {
                // If an explicit Antigravity conversation ID was pinned/recorded, resume it;
                // otherwise continue the most recent conversation in this worktree.
                if peer.session_id.is_some() {
                    argv.extend(["--conversation".to_string(), session_id.clone()]);
                } else {
                    argv.push("--continue".to_string());
                }
            }
            if !peer.model.is_empty() {
                argv.extend(["--model".to_string(), peer.model.clone()]);
            }
            if let Some(eff) = &peer.effort {
                // Only pass --effort if the model ID does not already embed an effort suffix
                let has_suffix = ["-low", "-medium", "-high", "-xhigh", "-max"]
                    .iter()
                    .any(|s| peer.model.ends_with(s));
                if !has_suffix {
                    argv.extend(["--effort".to_string(), eff.clone()]);
                }
            }
            if peer.yolo {
                argv.push("--dangerously-skip-permissions".to_string());
            }
            if peer.remote_control {
                argv.push("--remote-control".to_string());
            }
            for d in &add_dirs {
                argv.extend(["--add-dir".to_string(), d.clone()]);
            }
            argv.extend(peer.extra_args.clone());
        }
        "claude" => {
            if resumed {
                argv.extend(["--resume".to_string(), session_id.clone()]);
            } else {
                argv.extend(["--session-id".to_string(), session_id.clone()]);
                let display_name =
                    dated_session_name(ws, peer_id, peer, account.map(|a| a.id.as_str()));
                argv.extend(["--name".to_string(), display_name]);
            }
            if !peer.model.is_empty() {
                argv.extend(["--model".to_string(), peer.model.clone()]);
            }
            if let Some(eff) = &peer.effort {
                argv.extend(["--effort".to_string(), eff.clone()]);
            }
            if peer.yolo {
                argv.push("--dangerously-skip-permissions".to_string());
            }
            if peer.remote_control {
                argv.push("--remote-control".to_string());
                if let Some(rc_name) = &peer.remote_control_name {
                    argv.push(rc_name.clone());
                }
            }
            for d in &add_dirs {
                argv.extend(["--add-dir".to_string(), d.clone()]);
            }
            argv.extend(peer.extra_args.clone());
        }
        "codex" => {
            if resumed {
                argv.push("resume".to_string());
                if peer.session_id.is_some() {
                    argv.push(session_id.clone());
                } else {
                    argv.push("--last".to_string());
                }
            }
            if !peer.model.is_empty() {
                argv.extend(["-m".to_string(), peer.model.clone()]);
            }
            if let Some(eff) = &peer.effort {
                argv.extend(["-c".to_string(), format!("model_reasoning_effort=\"{eff}\"")]);
            }
            if peer.yolo {
                argv.push("--dangerously-bypass-approvals-and-sandbox".to_string());
            }
            let has_update_cfg = peer
                .extra_args
                .iter()
                .chain(account.iter().flat_map(|a| a.extra_args.iter()))
                .any(|a| a.contains("check_for_update_on_startup"));
            if !has_update_cfg {
                argv.extend(["-c".to_string(), "check_for_update_on_startup=false".to_string()]);
            }
            argv.extend(["-C".to_string(), wt_path.display().to_string()]);
            // Codex CLI >= 0.178 rejects `--add-dir` during `codex resume` with
            // `Error: Cannot confirm --add-dir in the current workspace before resuming.`
            // And when `yolo = true` (`--dangerously-bypass-approvals-and-sandbox`), Codex
            // runs unsandboxed (`danger-full-access`) so `--add-dir` is redundant.
            if !peer.yolo && !resumed {
                for d in &add_dirs {
                    argv.extend(["--add-dir".to_string(), d.clone()]);
                }
            }
            argv.extend(peer.extra_args.clone());
        }
        "grok" => {
            if resumed {
                argv.extend(["--resume".to_string(), session_id.clone()]);
            } else {
                argv.extend(["--session-id".to_string(), session_id.clone()]);
            }
            if !peer.model.is_empty() {
                argv.extend(["-m".to_string(), peer.model.clone()]);
            }
            if let Some(eff) = &peer.effort {
                if !eff.trim().is_empty() {
                    argv.extend(["--reasoning-effort".to_string(), eff.clone()]);
                }
            }
            if peer.yolo {
                argv.push("--always-approve".to_string());
            }
            argv.extend(["--cwd".to_string(), wt_path.display().to_string()]);
            // Grok refuses `--add-dir` if any folder isn't trusted in trusted_folders.toml,
            // if all folders share one parent directory, or on `--resume` (resumed sessions
            // retain their original folder set). Filter conservatively on fresh launches so
            // launch never fails; when `yolo = true` (unsandboxed), sibling repos remain accessible.
            if !resumed {
                let grok_home = grok_home_for_peer_account(peer, account);
                let trusted = load_grok_trusted_folders(&grok_home);
                let wt_canon = std::fs::canonicalize(&wt_path).unwrap_or_else(|_| wt_path.clone());
                let candidate_dirs: Vec<String> = add_dirs
                    .iter()
                    .filter(|d| {
                        let p = Path::new(d);
                        if !p.exists() {
                            return false;
                        }
                        let canon = std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf());
                        canon != wt_canon
                            && !wt_canon.starts_with(&canon)
                            && !canon.starts_with(&wt_canon)
                            && (trusted.contains(&canon) || trusted.contains(p))
                    })
                    .cloned()
                    .collect();
                if !candidate_dirs.is_empty() && !grok_all_share_parent(&wt_path, &candidate_dirs) {
                    for d in &candidate_dirs {
                        argv.extend(["--add-dir".to_string(), d.clone()]);
                    }
                }
            }
            argv.extend(peer.extra_args.clone());
        }
        _ => {
            argv.extend(peer.extra_args.clone());
        }
    }

    if let Some(acc) = account {
        argv.extend(acc.extra_args.clone());
    }

    let mut post_cmds = peer.post_start_commands.clone();
    if let Some(act) = &peer.activate_prompt {
        if !act.trim().is_empty() {
            post_cmds.push(act.clone());
        }
    }

    LaunchPlan {
        peer_id: peer_id.to_string(),
        cli: peer.cli.clone(),
        account_id,
        tmux_target: ws.tmux_target_for(peer_id),
        worktree: wt_path.display().to_string(),
        session_id,
        resumed,
        argv,
        post_start_commands: post_cmds,
    }
}

pub fn launch_peers(
    ws: &Workspace,
    conn: &Connection,
    peer_filter: Option<&str>,
    fresh: bool,
    dry_run: bool,
    send_activate: bool,
    no_dashboard: bool,
) -> Result<Vec<LaunchPlan>> {
    if !dry_run && !tmux_available() {
        bail!("tmux is required on PATH to launch peerswarm coordinators");
    }
    let mut sessions = SessionsStore::load(&ws.sessions_path);
    let peer_ids: Vec<String> = match peer_filter {
        Some(id) => {
            if !ws.config.peers.contains_key(id) {
                bail!("unknown peer '{}'", id);
            }
            vec![id.to_string()]
        }
        None => {
            // Launch master first so window 0 is the master coordinator
            let mut ids = vec![ws.config.project.master.clone()];
            for k in ws.config.peers.keys() {
                if k != &ws.config.project.master {
                    ids.push(k.clone());
                }
            }
            ids
        }
    };

    let mut plans = Vec::new();
    for peer_id in &peer_ids {
        let peer = &ws.config.peers[peer_id];
        let active_acc_id = crate::accounts::active_account_id(conn, peer_id)?;
        let active_acc = peer.find_account(&active_acc_id);
        let mut plan = build_launch_plan(
            ws,
            peer_id,
            peer,
            active_acc.as_ref(),
            &mut sessions,
            fresh,
        );
        if send_activate && peer.activate_prompt.is_none() {
            plan.post_start_commands.push(build_kickoff_prompt(
                conn,
                peer_id,
                if plan.resumed {
                    KickoffKind::ResumeLaunch
                } else {
                    KickoffKind::FreshLaunch
                },
            ));
        }
        plans.push(plan);
    }

    if dry_run {
        return Ok(plans);
    }

    // Serialize creation/adoption with other workspace lifecycle operations.
    // Release before waiting for UI readiness or dispatching startup text.
    let lifecycle_guard = acquire_peer_lifecycle_lock(ws, Duration::from_secs(15))?;

    // If any Codex peer requests remote_control, start Codex's managed remote-control daemon
    // FIRST so the TUI attaches to the remote-control-enabled app-server instead of spawning
    // an unmanaged local-only app-server.
    let mut started_panes = std::collections::HashMap::new();
    for plan in &plans {
        let peer = &ws.config.peers[&plan.peer_id];
        if peer.cli == "codex" && peer.remote_control {
            ensure_codex_remote_control_started(ws, peer);
            break;
        }
    }

    for plan in &plans {
        let peer = &ws.config.peers[&plan.peer_id];
        let active_acc = peer.find_account(&plan.account_id);
        let (sess_name, win_name) = ws.tmux_session_for(&plan.peer_id);
        let shell_cmd = render_shell_command(
            ws,
            &plan.peer_id,
            peer,
            active_acc.as_ref(),
            &plan.worktree,
            &plan.argv,
        );

        let window_size = ws.config.tmux.fixed_window_size();
        let scoped_tag = scoped_target_tag(ws, &plan.tmux_target);
        let existing_session = find_exact_session(&sess_name)?;
        let launched_pane_id = if existing_session.is_none() {
            create_exact_session(
                &sess_name,
                win_name.as_deref(),
                &plan.worktree,
                &shell_cmd,
                &scoped_tag,
                ws.config.tmux.remain_on_exit,
                window_size,
                &plan.peer_id,
            )?
            .pane_id
        } else {
            let sess = existing_session.unwrap();
            match resolve_exact_pane_for_workspace(ws, &plan.tmux_target)? {
                ExactPaneLookup::Found(pane) => {
                    verify_peer_pane_ownership(ws, &plan.peer_id, &pane, "launch/manage")?;
                    if pane.dead {
                        let respawned = respawn_exact_pane_guarded(
                            &pane,
                            &plan.tmux_target,
                            RespawnExpectation::MustBeDead,
                            &plan.worktree,
                            &shell_cmd,
                            &scoped_tag,
                            win_name.is_none(),
                            ws.config.tmux.remain_on_exit,
                            window_size,
                            &plan.peer_id,
                        )?;
                        if !respawned {
                            bail!(
                                "refusing to launch {}: pane {} changed state or identity before respawn",
                                plan.peer_id,
                                pane.pane_id
                            );
                        }
                        pane.pane_id
                    } else {
                        // Adopt verified pre-upgrade/legacy live coordinator panes so later
                        // extra windows or closed panes cannot cause mis-targeting.
                        if pane.owner_tag != scoped_tag || pane.managed_tag != scoped_tag {
                            let prior = (!pane.owner_tag.is_empty()).then_some(pane.owner_tag.as_str());
                            tag_managed_pane(
                                &pane.pane_id,
                                &pane.session_id,
                                &pane.window_id,
                                &scoped_tag,
                                win_name.is_none(),
                                prior,
                            )?;
                        }
                        if let Some((w, h)) = window_size {
                            if pane.width != i64::from(w) || pane.height != i64::from(h) {
                                let _ = resize_exact_window(&plan.tmux_target, w, h);
                            } else {
                                let _ = tmux_cmd(&[
                                    "set-window-option",
                                    "-t",
                                    &pane.window_id,
                                    "window-size",
                                    "manual",
                                ]);
                            }
                        }
                        if let Some(pinned) = started_pane_for_workspace_with_id(ws, &plan.tmux_target, &pane.pane_id) {
                            started_panes.insert(plan.peer_id.clone(), pinned);
                        }
                        eprintln!(
                            "peerswarm: {} is already alive in tmux target {}; skipping launch (use `peerswarm restart --peer {}` to relaunch)",
                            plan.peer_id, plan.tmux_target, plan.peer_id
                        );
                        continue;
                    }
                }
                ExactPaneLookup::NotFound => {
                    verify_session_available_for_workspace(
                        ws,
                        &sess.session_id,
                        &scoped_tag,
                        win_name.as_deref(),
                        &plan.peer_id,
                    )?;
                    create_exact_window(
                        &sess.session_id,
                        win_name.as_deref(),
                        &plan.worktree,
                        &shell_cmd,
                        &scoped_tag,
                        ws.config.tmux.remain_on_exit,
                        window_size,
                        &plan.peer_id,
                    )?
                    .pane_id
                }
                ExactPaneLookup::Ambiguous(msg) => {
                    bail!("refusing to launch {}: {msg}", plan.peer_id);
                }
            }
        };

        sessions
            .peers
            .insert(plan.peer_id.clone(), plan.session_id.clone());
        let started = started_pane_for_workspace_with_id(ws, &plan.tmux_target, &launched_pane_id);
        let pane_pid = started.as_ref().map(|(pane, _)| pane.pid);
        if let Some(pinned) = started {
            started_panes.insert(plan.peer_id.clone(), pinned);
        }
        conn.execute(
            "UPDATE peers SET
                session_id = ?1,
                tmux_target = ?2,
                pane_pid = ?3,
                status = 'starting',
                desired_state = 'running',
                restart_count = 0,
                breaker_state = 'closed',
                breaker_reason = NULL,
                breaker_tripped_at = NULL,
                last_seen_at = ?4
             WHERE id = ?5",
            params![
                plan.session_id,
                plan.tmux_target,
                pane_pid,
                now_iso(),
                plan.peer_id
            ],
        )?;
        log_event(
            conn,
            "peer.launch",
            &plan.peer_id,
            &format!(
                "Launched {} ({}) in tmux target {}",
                plan.peer_id, plan.cli, plan.tmux_target
            ),
            None,
        )?;
    }

    sessions.save(&ws.sessions_path)?;
    drop(lifecycle_guard);

    // Smart ready-wait + post-start commands / kickoff activation prompts
    let launch_started = crate::terminal::boot_ms();
    let has_post = plans.iter().any(|p| !p.post_start_commands.is_empty());
    let mut not_sent = Vec::new();
    if has_post {
        let ready_timeout = ws.config.watchdog.ready_timeout_secs.max(5);
        for plan in &plans {
            if plan.post_start_commands.is_empty() {
                continue;
            }
            let Some((started_pane, started_ticks)) = started_panes.remove(&plan.peer_id) else {
                log_prompt_not_sent(ws, conn, &plan.peer_id);
                not_sent.push(format!("{}: {INPUT_REFUSED}, or its process exited", plan.peer_id));
                continue;
            };
            let ready = wait_until_pane_ready_for_pane(
                &started_pane,
                started_ticks,
                &plan.cli,
                Duration::from_secs(ready_timeout),
            );
            if !ready && is_known_cli(&plan.cli) {
                log_prompt_not_sent(ws, conn, &plan.peer_id);
                not_sent.push(format!(
                    "{}: CLI did not reach an idle prompt within {ready_timeout}s",
                    plan.peer_id
                ));
                continue;
            }
            for (idx, cmd) in plan.post_start_commands.iter().enumerate() {
                let Some(guard) = wait_to_type_after_start_for_pane(
                    ws,
                    conn,
                    &plan.peer_id,
                    &plan.cli,
                    &started_pane,
                    started_ticks,
                    launch_started,
                    START_INPUT_WAIT,
                ) else {
                    log_prompt_not_sent(ws, conn, &plan.peer_id);
                    not_sent.push(format!("{}: {INPUT_REFUSED}, or its prompt wasn't empty", plan.peer_id));
                    break;
                };
                if is_known_cli(&plan.cli)
                    && !capture_pane_for_pane(&started_pane, 0)
                        .is_ok_and(|s| screen_is_ready_for_startup(&plan.cli, &s))
                {
                    log_prompt_not_sent(ws, conn, &plan.peer_id);
                    not_sent.push(format!("{}: prompt was not ready when typing startup command", plan.peer_id));
                    break;
                }
                // A peer that was already running gets this too, in its existing screen —
                // strictly pinned to the exact pane, PID, and target identity (#145 R4 I14).
                match send_tmux_line_outside_usage_screen_guarded(
                    &plan.cli,
                    &started_pane,
                    started_ticks,
                    &plan.tmux_target,
                    cmd,
                ) {
                    Ok(None) => {}
                    Ok(Some(reason)) => {
                        not_sent.push(format!("{}: {reason}", plan.peer_id));
                        break;
                    }
                    Err(error) => {
                        not_sent.push(format!("{}: startup input not confirmed: {error}", plan.peer_id));
                        break;
                    }
                }
                drop(guard);
                if idx + 1 < plan.post_start_commands.len() {
                    thread::sleep(Duration::from_millis(1200));
                    let _ = wait_until_pane_ready_for_pane(
                        &started_pane,
                        started_ticks,
                        &plan.cli,
                        Duration::from_secs(12),
                    );
                }
            }
        }
    }

    // Auto-start persistent collector + read-only LAN web dashboard whenever the swarm launches
    if !no_dashboard && ws.config.dashboard.enabled {
        if let Err(err) = ensure_dashboard_window(ws) {
            eprintln!("peerswarm: warning: failed starting dashboard window: {err:#}");
        }
    }
    if !not_sent.is_empty() {
        bail!("not every startup message was sent. The other launch steps were done. {}", not_sent.join("; "));
    }

    Ok(plans)
}

#[derive(Debug, Clone)]
pub enum KickoffKind {
    FreshLaunch,
    ResumeLaunch,
    CrashRecovery,
    ManagedRestart(String),
}

/// Build a concise kickoff/recovery prompt tailored to launch, resume, crash, or CLI-upgrade restart.
pub fn build_kickoff_prompt(conn: &Connection, peer_id: &str, kind: KickoffKind) -> String {
    let running_jobs: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM jobs WHERE status = 'running' AND (peer_id = ?1 OR peer_id IS NULL)",
            params![peer_id],
            |r| r.get(0),
        )
        .unwrap_or(0);
    let open_items: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM items WHERE owner_peer = ?1 AND status IN ('open', 'in_progress', 'review')",
            params![peer_id],
            |r| r.get(0),
        )
        .unwrap_or(0);
    let recent_subs: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM subagents WHERE peer_id = ?1 AND status = 'running'",
            params![peer_id],
            |r| r.get(0),
        )
        .unwrap_or(0);

    match kind {
        KickoffKind::FreshLaunch => format!(
            "activate peerswarm (peer id: {peer_id}; run `peerswarm activate --peer {peer_id}`)"
        ),
        KickoffKind::ResumeLaunch => {
            if running_jobs > 0 || open_items > 0 || recent_subs > 0 {
                format!(
                    "activate peerswarm (resumed session for {peer_id}; open_items={open_items}, running_jobs={running_jobs}, tracked_subagents={recent_subs}). Run `peerswarm activate --peer {peer_id}` and `peerswarm job list --all --peer {peer_id}`, reattach to surviving durable jobs, and resume or respawn any interrupted subagents."
                )
            } else {
                format!(
                    "activate peerswarm (peer id: {peer_id}; run `peerswarm activate --peer {peer_id}`)"
                )
            }
        }
        KickoffKind::CrashRecovery => format!(
            "PeerSwarm watchdog auto-restarted your session after an unexpected exit (peer={peer_id}, open_items={open_items}, running_jobs={running_jobs}, tracked_subagents={recent_subs}). Immediately run `peerswarm activate --peer {peer_id}` and `peerswarm job list --all --peer {peer_id}`: verify which durable systemd jobs and subagents survived, and resume or respawn any interrupted subagents from their task worktrees/briefs."
        ),
        KickoffKind::ManagedRestart(reason) => format!(
            "PeerSwarm restarted your session ({reason}; peer={peer_id}, open_items={open_items}, running_jobs={running_jobs}, tracked_subagents={recent_subs}). Run `peerswarm activate --peer {peer_id}` and `peerswarm job list --all --peer {peer_id}` to reattach to running durable jobs and resume or respawn any interrupted subagents."
        ),
    }
}

fn is_known_cli(cli: &str) -> bool {
    matches!(cli, "claude" | "codex" | "agy" | "grok")
}

/// Visible-screen readiness check before sending startup/recovery prompts.
/// Requires `idle` on the visible screen, plus an empty/placeholder prompt for CLIs with
/// deterministic empty prompts (`codex`, `agy`, `grok`) so stale drafts or read-only views never match.
fn screen_is_ready_for_startup(cli: &str, screen: &str) -> bool {
    if classify_screen(cli, screen).0 != "idle" {
        return false;
    }
    match cli {
        "codex" | "agy" | "grok" => screen_has_empty_prompt(cli, screen),
        _ => true,
    }
}

/// Poll a tmux pane's visible screen (0 scrollback lines, so old prompts left in scrollback across
/// `respawn-pane` cannot false-positive) until its CLI reaches an `idle` ready prompt.
pub fn wait_until_pane_ready(target: &str, cli: &str, timeout_secs: u64) -> bool {
    let deadline = std::time::Instant::now() + Duration::from_secs(timeout_secs.max(1));
    let mut consecutive_idle = 0u8;
    while !test_tmux_worker_stopped() && std::time::Instant::now() < deadline {
        if let Ok(ExactPaneLookup::Found(pane)) = resolve_exact_pane(target) {
            if pane.dead {
                return false;
            }
            let identity = PaneIdentity::from_resolved(&pane, target);
            if let Ok(screen) = capture_pane_with_identity(&identity, Some(pane.pid), 0) {
                if screen_is_ready_for_startup(cli, &screen) {
                    consecutive_idle += 1;
                    if consecutive_idle >= 2 {
                        return true;
                    }
                } else {
                    consecutive_idle = 0;
                }
            }
        }
        thread::sleep(Duration::from_millis(450));
    }
    false
}

/// Process-pinned variant of `wait_until_pane_ready`: enforces the exact spawned `PaneProcess` and
/// `start_ticks` on every poll so a dead/replaced process stops immediately, and inspects only the
/// visible viewport (`lines = 0`).
fn wait_until_pane_ready_for_pane(
    pane: &PaneProcess,
    start_ticks: i64,
    cli: &str,
    timeout: Duration,
) -> bool {
    let deadline = std::time::Instant::now() + timeout.max(Duration::from_secs(1));
    let mut consecutive_idle = 0u8;
    while !test_tmux_worker_stopped() && std::time::Instant::now() < deadline {
        if !pane_matches_live_pid(pane) || !is_process_alive(pane.pid, start_ticks) {
            return false;
        }
        if let Ok(screen) = capture_pane_for_pane(pane, 0) {
            if screen_is_ready_for_startup(cli, &screen) {
                consecutive_idle += 1;
                if consecutive_idle >= 2 {
                    return true;
                }
            } else {
                consecutive_idle = 0;
            }
        }
        thread::sleep(Duration::from_millis(450));
    }
    false
}

/// Exact pane ID + live PID + `/proc/<pid>/stat` start ticks captured at ownership verification
/// so teardown revalidates both pane identity and process start time before signaling (#145 I6).
#[derive(Debug, Clone, PartialEq, Eq)]
struct VerifiedPaneProcess {
    pane_id: String,
    pid: i64,
    start_ticks: i64,
    identity: PaneIdentity,
    session_id: String,
    window_id: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RestartExitState {
    Exited,
    Waiting,
    Changed,
}

impl VerifiedPaneProcess {
    fn same_container(&self, pane: &TmuxPane) -> bool {
        pane.session_id == self.session_id && pane.window_id == self.window_id
            && self.identity.matches_observed(
                &pane.pane_id, &pane.session_name, &pane.window_name,
                &pane.owner_tag, &pane.managed_tag,
            )
    }

    fn still_owned(&self) -> bool {
        let Ok(ExactPaneLookup::Found(pane)) = query_exact_pane_by_id(&self.pane_id) else {
            return false;
        };
        !pane.dead && pane.pid == self.pid && self.same_container(&pane)
    }

    // Pure classification of a successfully observed pane during graceful exit.
    fn exit_state(&self, pane: &TmuxPane, start_ticks: Option<i64>) -> RestartExitState {
        if !self.same_container(pane) {
            return RestartExitState::Changed;
        }
        if pane.dead {
            return RestartExitState::Exited;
        }
        if pane.pid != self.pid || start_ticks.is_some_and(|ticks| ticks != self.start_ticks) {
            return RestartExitState::Changed;
        }
        // /proc can disappear just before tmux observes process exit; wait
        // for actual confirmed dead/absent state, not merely missing /proc.
        RestartExitState::Waiting
    }
}

/// Give the original process a bounded chance to finish after a managed
/// restart signal. Never force-respawn a newly observed live process.
fn wait_for_verified_pane_exit(verified: &VerifiedPaneProcess, limit: Duration) -> Result<bool> {
    let began = std::time::Instant::now();
    loop {
        let state = match query_exact_pane_by_id(&verified.pane_id)? {
            ExactPaneLookup::NotFound => RestartExitState::Exited,
            ExactPaneLookup::Ambiguous(_) => RestartExitState::Changed,
            ExactPaneLookup::Found(pane) => {
                let ticks = (!pane.dead).then(|| read_proc_stat(pane.pid).map(|stat| stat.start_ticks)).flatten();
                verified.exit_state(&pane, ticks)
            }
        };
        match state {
            RestartExitState::Exited => return Ok(true),
            RestartExitState::Changed => return Ok(false),
            RestartExitState::Waiting if began.elapsed() >= limit => return Ok(false),
            RestartExitState::Waiting => thread::sleep(Duration::from_millis(100)),
        }
    }
}

/// `target` is the tmux target `pane` was resolved from. Its window name is pinned only when `target` names a window:
/// a window PeerSwarm made without a name (the `sessions` layout) keeps tmux's automatic-rename, which renames it after
/// its running command about 0.5 s after launch and whenever that command changes, so pinning that name refused stops
/// and restarts at random (#704). The pane id, session id, window id, ownership tags, PID and start ticks still pin it.
fn capture_verified_pane_process(pane: &TmuxPane, target: &str) -> Option<VerifiedPaneProcess> {
    if pane.dead || pane.pid <= 0 {
        return None;
    }
    let start_ticks = read_proc_stat(pane.pid)?.start_ticks;
    let verified = VerifiedPaneProcess {
        pane_id: pane.pane_id.clone(),
        pid: pane.pid,
        start_ticks,
        identity: PaneIdentity::from_resolved(pane, target),
        session_id: pane.session_id.clone(),
        window_id: pane.window_id.clone(),
    };
    // Recheck the original container, owner and process after reading start ticks.
    verified.still_owned().then_some(verified)
}

/// Signal a single process pinned by `(pid, start_ticks)`. On Linux, opens a kernel `pidfd`,
/// re-verifies `/proc/<pid>/stat` start ticks against the pinned handle, and delivers the signal via
/// `pidfd_send_signal` so PID reuse between lookup and kill can never hit an unrelated process (#145 I6).
fn signal_verified_pid(pid: i64, expected_start_ticks: i64, sig: libc::c_int) -> bool {
    if pid <= 0 || expected_start_ticks <= 0 {
        return false;
    }
    #[cfg(target_os = "linux")]
    {
        let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid as libc::pid_t, 0 as libc::c_uint) };
        if fd >= 0 {
            let fd = fd as libc::c_int;
            let still_same = read_proc_stat(pid).is_some_and(|s| s.start_ticks == expected_start_ticks);
            let sent = if still_same {
                let rc = unsafe {
                    libc::syscall(
                        libc::SYS_pidfd_send_signal,
                        fd,
                        sig,
                        std::ptr::null::<libc::c_void>(),
                        0 as libc::c_uint,
                    )
                };
                rc == 0
            } else {
                false
            };
            unsafe {
                libc::close(fd);
            }
            return sent;
        }
        // Fallback only if pidfd_open is unsupported (`ENOSYS`) — never bypass start-ticks verification.
        let err = std::io::Error::last_os_error();
        if err.raw_os_error() != Some(libc::ENOSYS) {
            return false;
        }
    }
    if read_proc_stat(pid).is_none_or(|s| s.start_ticks != expected_start_ticks) {
        return false;
    }
    unsafe { libc::kill(pid as libc::pid_t, sig) == 0 }
}

/// Revalidate both exact `%pane_id` -> `pid` and process `start_ticks` right before enumerating
/// and signaling the pane's process tree (#145 I6). Returns `true` if the verified root process
/// matched and signaling ran, `false` if the pane or process changed (signaling nothing).
fn terminate_verified_pane_process(
    peer_cfg: &PeerConfig,
    proc_ref: &VerifiedPaneProcess,
    force_kill: bool,
    for_restart: bool,
) -> bool {
    if proc_ref.pid <= 0 || proc_ref.start_ticks <= 0 {
        return false;
    }
    if !proc_ref.still_owned() {
        return false;
    }
    if read_proc_stat(proc_ref.pid).is_none_or(|s| s.start_ticks != proc_ref.start_ticks) {
        return false;
    }
    let use_sigkill = force_kill
        || peer_cfg
            .stop_signal
            .as_deref()
            .map(|s| s.eq_ignore_ascii_case("SIGKILL") || s == "9")
            .unwrap_or(for_restart && peer_cfg.cli == "claude");

    let sig = if use_sigkill {
        libc::SIGKILL
    } else {
        libc::SIGTERM
    };
    let tree = process_tree(proc_ref.pid);
    // Re-confirm root identity after walking /proc before delivering any signal.
    if !proc_ref.still_owned()
        || read_proc_stat(proc_ref.pid).is_none_or(|s| s.start_ticks != proc_ref.start_ticks)
    {
        return false;
    }
    for p in tree.into_iter().rev() {
        let expected_ticks = if p.pid == proc_ref.pid {
            proc_ref.start_ticks
        } else {
            p.start_ticks
        };
        let _ = signal_verified_pid(p.pid, expected_ticks, sig);
    }
    thread::sleep(Duration::from_millis(if use_sigkill { 200 } else { 500 }));
    true
}

/// Cross-process lifecycle lock coordinating intentional `stop_peers` teardown with
/// `check_and_recover_crashed_peers` watchdog recovery (#145 I7). Unlocks explicitly on `Drop`.
struct PeerLifecycleGuard(std::fs::File);

impl Drop for PeerLifecycleGuard {
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}

fn open_lifecycle_lock_file(ws: &Workspace) -> Result<std::fs::File> {
    let dir = ws.state_dir.join("work/peer-input-locks");
    std::fs::create_dir_all(&dir)?;
    let path = dir.join("watchdog-lifecycle.lock");
    Ok(std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)?)
}

fn try_peer_lifecycle_lock(ws: &Workspace) -> Result<Option<PeerLifecycleGuard>> {
    let file = open_lifecycle_lock_file(ws)?;
    match file.try_lock() {
        Ok(()) => Ok(Some(PeerLifecycleGuard(file))),
        Err(std::fs::TryLockError::WouldBlock) => Ok(None),
        Err(std::fs::TryLockError::Error(e)) => Err(e.into()),
    }
}

fn acquire_peer_lifecycle_lock(ws: &Workspace, timeout: Duration) -> Result<PeerLifecycleGuard> {
    let started = std::time::Instant::now();
    loop {
        if let Some(guard) = try_peer_lifecycle_lock(ws)? {
            return Ok(guard);
        }
        if started.elapsed() >= timeout {
            bail!("timed out waiting for peer lifecycle lock (watchdog recovery in progress)");
        }
        thread::sleep(Duration::from_millis(50));
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct RestartOutcome {
    pub peer_id: String,
    pub tmux_target: String,
    pub session_id: String,
    pub resumed: bool,
    pub used_sigkill: bool,
    pub recovery_prompt_sent: bool,
    pub reason: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub handoff_path: Option<String>,
}

/// Managed restart of one peer or the entire swarm (e.g. after a vendor CLI update or recovery).
/// Preserves session resume + active account + remote-control and sends a structured recovery prompt.
pub fn restart_peers(
    ws: &Workspace,
    conn: &Connection,
    peer_filter: Option<&str>,
    force_kill: bool,
    fresh: bool,
    send_recover_prompt: bool,
    reason: &str,
) -> Result<Vec<RestartOutcome>> {
    restart_peers_if(ws, conn, peer_filter, force_kill, fresh, send_recover_prompt, reason, &|_, _| Ok(()))
}

/// `restart_peers`, but `still_wanted` is asked about each peer under the lifecycle lock, before
/// anything of it is stopped. It gets the running CLI's PID, or None if there is none, from the same
/// look at tmux that the stop uses. Its error stops the restart there.
#[allow(clippy::too_many_arguments)]
pub(crate) fn restart_peers_if(
    ws: &Workspace,
    conn: &Connection,
    peer_filter: Option<&str>,
    force_kill: bool,
    fresh: bool,
    send_recover_prompt: bool,
    reason: &str,
    still_wanted: &dyn Fn(&str, Option<i64>) -> Result<()>,
) -> Result<Vec<RestartOutcome>> {
    if !tmux_available() {
        bail!("tmux is required on PATH to restart peerswarm coordinators");
    }
    let ids: Vec<String> = match peer_filter {
        Some(id) => {
            if !ws.config.peers.contains_key(id) {
                bail!("unknown peer '{id}'");
            }
            vec![id.to_string()]
        }
        None => {
            let mut v = vec![ws.config.project.master.clone()];
            for k in ws.config.peers.keys() {
                if k != &ws.config.project.master {
                    v.push(k.clone());
                }
            }
            v
        }
    };

    // Before anything is stopped. Each one is checked again just before it is stopped.
    for peer_id in &ids {
        crate::terminal::refuse_if_controlled(conn, peer_id)?;
    }
    let mut not_restarted = Vec::new();

    let mut sessions = SessionsStore::load(&ws.sessions_path);
    let mut outcomes = Vec::new();
    let ready_timeout = ws.config.watchdog.ready_timeout_secs.max(5);

    for peer_id in ids {
        // If something else holds the lock too long, a restart still goes ahead, as it always has. Only
        // the operator's control stops it.
        let stop_guard = wait_for_peer_input(ws, conn, &peer_id, Duration::from_secs(30));
        if stop_guard.is_none() && crate::terminal::refuse_if_controlled(conn, &peer_id).is_err() {
            not_restarted.push(peer_id);
            continue;
        }
        let lifecycle_guard = acquire_peer_lifecycle_lock(ws, Duration::from_secs(15))?;
        let peer_cfg = &ws.config.peers[&peer_id];
        let target = ws.tmux_target_for(&peer_id);
        let used_sigkill = force_kill
            || peer_cfg
                .stop_signal
                .as_deref()
                .map(|s| s.eq_ignore_ascii_case("SIGKILL") || s == "9")
                .unwrap_or(peer_cfg.cli == "claude");

        let active_acc_id = crate::accounts::active_account_id(conn, &peer_id)?;
        let active_acc = peer_cfg.find_account(&active_acc_id);
        let session_name = dated_session_name(ws, &peer_id, peer_cfg, Some(&active_acc_id));
        let fresh_rotation = fresh && peer_cfg.session_id.is_none();
        // Capture redacted handoff state BEFORE tearing down the old coordinator process so
        // fresh session rotations preserve active items, durable jobs, interrupted subagents,
        // and recent turns cleanly (just like account switches).
        let handoff_snap = fresh_rotation.then(|| {
            crate::accounts::capture_switch_handoff(
                ws,
                conn,
                &peer_id,
                &active_acc_id,
                &active_acc_id,
                reason,
                &session_name,
            )
        });

        let (_sess, win_name) = ws.tmux_session_for(&peer_id);
        let scoped_tag = scoped_target_tag(ws, &target);
        let found = resolve_exact_pane_for_workspace(ws, &target)?;
        match &found {
            ExactPaneLookup::Found(pane) => still_wanted(&peer_id, (!pane.dead).then_some(pane.pid))?,
            ExactPaneLookup::NotFound => still_wanted(&peer_id, None)?,
            ExactPaneLookup::Ambiguous(_) => {} // refused below
        }
        let expected_pane = match found {
            ExactPaneLookup::Found(mut pane) => {
                verify_peer_pane_ownership(ws, &peer_id, &pane, "restart")?;
                // Adopt/persist workspace-scoped ownership tags BEFORE terminating the live process
                // so a legacy pane verified via its live process tree remains recognized after death.
                if pane.owner_tag != scoped_tag || pane.managed_tag != scoped_tag {
                    let prior = (!pane.owner_tag.is_empty()).then_some(pane.owner_tag.as_str());
                    tag_managed_pane(
                        &pane.pane_id,
                        &pane.session_id,
                        &pane.window_id,
                        &scoped_tag,
                        win_name.is_none(),
                        prior,
                    )?;
                    pane.owner_tag = scoped_tag.clone();
                    pane.managed_tag = scoped_tag.clone();
                }
                if !pane.dead {
                    let verified = capture_verified_pane_process(&pane, &target)
                        .with_context(|| format!("refusing to restart {peer_id}: live pane could not be revalidated"))?;
                    if !terminate_verified_pane_process(peer_cfg, &verified, force_kill, true) {
                        bail!("refusing to restart {peer_id}: original process/ownership changed");
                    }
                    if !wait_for_verified_pane_exit(&verified, Duration::from_secs(15))? {
                        bail!("restart not completed for {peer_id}: original pane did not confirm exit within 15 seconds or its ownership changed; no new process was launched");
                    }
                }
                Some(pane)
            }
            ExactPaneLookup::NotFound => None,
            ExactPaneLookup::Ambiguous(msg) => {
                bail!("refusing to restart {peer_id}: {msg}");
            }
        };

        let plan = build_launch_plan(ws, &peer_id, peer_cfg, active_acc.as_ref(), &mut sessions, fresh);
        let shell_cmd = render_shell_command(
            ws,
            &peer_id,
            peer_cfg,
            active_acc.as_ref(),
            &plan.worktree,
            &plan.argv,
        );

        let restarted_at = crate::terminal::boot_ms();
        let pane_id = spawn_or_respawn_peer(ws, &plan, &shell_cmd, true, expected_pane.as_ref())?;
        let started_pinned = started_pane_for_workspace_with_id(ws, &plan.tmux_target, &pane_id);
        drop(lifecycle_guard);
        drop(stop_guard); // not held while the CLI starts

        // For fresh `codex` / `agy` rotations without a pinned config session_id, the CLI allocates
        // its own rollout/conversation ID once started, so clear `peers.session_id` in SQLite until
        // `sync_token_usage` discovers it while keeping a marker in `sessions.peers` so future
        // watchdog crash recovery still resumes with `--last` / `--continue`.
        let effective_session_id: Option<String> = if fresh_rotation
            && matches!(peer_cfg.cli.as_str(), "codex" | "agy")
        {
            None
        } else {
            Some(plan.session_id.clone())
        };
        sessions
            .peers
            .insert(plan.peer_id.clone(), plan.session_id.clone());
        let pane_pid = started_pinned
            .as_ref()
            .map(|(p, _)| p.pid);
        let now = now_iso();
        conn.execute(
            "UPDATE peers SET
                session_id = ?1,
                tmux_target = ?2,
                pane_pid = ?3,
                status = 'starting',
                desired_state = 'running',
                restart_count = restart_count + 1,
                last_restart_at = ?4,
                breaker_state = 'closed',
                breaker_reason = NULL,
                breaker_tripped_at = NULL,
                last_seen_at = ?4
             WHERE id = ?5",
            params![effective_session_id, plan.tmux_target, pane_pid, now, peer_id],
        )?;
        let handoff_path = if let Some(ref snap) = handoff_snap {
            for sub in &snap.interrupted_subagents {
                let _ = conn.execute(
                    "UPDATE subagents SET status = 'interrupted', ended_at = COALESCE(ended_at, ?1)
                     WHERE id = ?2 AND peer_id = ?3 AND status = 'running'",
                    params![now, sub.id, peer_id],
                );
            }
            crate::accounts::write_switch_handoff(ws, snap).ok()
        } else {
            None
        };

        let mut prompt_sent = false;
        if send_recover_prompt {
            let mut refused = false;
            if let Some((started_pane, started_ticks)) = started_pinned {
                let ready = wait_until_pane_ready_for_pane(
                    &started_pane,
                    started_ticks,
                    &plan.cli,
                    Duration::from_secs(ready_timeout),
                );
                if !ready && is_known_cli(&plan.cli) {
                    log_prompt_not_sent(ws, conn, &peer_id);
                    eprintln!("peerswarm: {peer_id}: CLI did not reach an idle prompt within {ready_timeout}s; skipped startup prompt so the input box stays clean.");
                    refused = true;
                }
                let wait_to_type = || {
                    let guard = wait_to_type_after_start_for_pane(
                        ws,
                        conn,
                        &peer_id,
                        &plan.cli,
                        &started_pane,
                        started_ticks,
                        restarted_at,
                        START_INPUT_WAIT,
                    );
                    if guard.is_none() {
                        log_prompt_not_sent(ws, conn, &peer_id);
                        eprintln!("peerswarm: {peer_id}: its startup message was not sent: {INPUT_REFUSED}, or its prompt wasn't empty. When its prompt is free, send it with `peerswarm nudge`.");
                    }
                    guard
                };
                if !refused {
                    for cmd in &peer_cfg.post_start_commands {
                        let Some(guard) = wait_to_type() else { refused = true; break };
                        if is_known_cli(&plan.cli)
                            && !capture_pane_for_pane(&started_pane, 0)
                                .is_ok_and(|s| screen_is_ready_for_startup(&plan.cli, &s))
                        {
                            log_prompt_not_sent(ws, conn, &peer_id);
                            refused = true;
                            break;
                        }
                        match send_tmux_line_outside_usage_screen_guarded(
                            &plan.cli,
                            &started_pane,
                            started_ticks,
                            &plan.tmux_target,
                            cmd,
                        ) {
                            Ok(None) => {}
                            Ok(Some(reason)) => {
                                eprintln!("peerswarm: {peer_id}: {reason}");
                                refused = true;
                                break;
                            }
                            Err(error) => {
                                eprintln!("peerswarm: {peer_id}: startup input not confirmed: {error}");
                                refused = true;
                                break;
                            }
                        }
                        drop(guard);
                        thread::sleep(Duration::from_millis(1200));
                        let _ = wait_until_pane_ready_for_pane(
                            &started_pane,
                            started_ticks,
                            &plan.cli,
                            Duration::from_secs(12),
                        );
                    }
                }
                let prompt = if fresh_rotation {
                    build_fresh_rotation_kickoff_prompt(
                        &plan.cli,
                        &peer_id,
                        &session_name,
                        handoff_path.as_deref(),
                        reason,
                    )
                } else {
                    build_kickoff_prompt(
                        conn,
                        &peer_id,
                        KickoffKind::ManagedRestart(reason.to_string()),
                    )
                };
                let alive = ready || (!is_known_cli(&plan.cli) && pane_matches_live_pid(&started_pane));
                if let Some(_guard) = (!refused && alive).then(wait_to_type).flatten() {
                    if is_known_cli(&plan.cli)
                        && !capture_pane_for_pane(&started_pane, 0)
                            .is_ok_and(|s| screen_is_ready_for_startup(&plan.cli, &s))
                    {
                        log_prompt_not_sent(ws, conn, &peer_id);
                    } else {
                        prompt_sent = match send_tmux_line_outside_usage_screen_guarded(
                            &plan.cli,
                            &started_pane,
                            started_ticks,
                            &plan.tmux_target,
                            &prompt,
                        ) {
                            Ok(Some(reason)) => { eprintln!("peerswarm: {peer_id}: {reason}"); false }
                            sent => sent.is_ok(),
                        };
                    }
                }
            } else {
                log_prompt_not_sent(ws, conn, &peer_id);
            }
        }

        let handoff_str = handoff_path.as_ref().map(|p| p.display().to_string());
        log_event(
            conn,
            "peer.restart",
            &peer_id,
            &format!(
                "Restarted {peer_id} ({reason}; sigkill={used_sigkill}, resumed={}, prompt_sent={prompt_sent})",
                plan.resumed
            ),
            Some(&serde_json::json!({
                "peer_id": peer_id,
                "reason": reason,
                "used_sigkill": used_sigkill,
                "resumed": plan.resumed,
                "prompt_sent": prompt_sent,
                "handoff_path": handoff_str,
            })),
        )?;

        outcomes.push(RestartOutcome {
            peer_id,
            tmux_target: plan.tmux_target,
            session_id: effective_session_id.unwrap_or(plan.session_id),
            resumed: plan.resumed,
            used_sigkill,
            recovery_prompt_sent: prompt_sent,
            reason: reason.to_string(),
            handoff_path: handoff_str,
        });
    }

    sessions.save(&ws.sessions_path)?;
    if !not_restarted.is_empty() {
        bail!("the operator took control, so these were not stopped or restarted: {}. Any other peers were restarted. Try again when they're done", not_restarted.join(", "));
    }
    Ok(outcomes)
}

fn spawn_or_respawn_peer(
    ws: &Workspace,
    plan: &LaunchPlan,
    shell_cmd: &str,
    require_dead: bool,
    expected_pane: Option<&TmuxPane>,
) -> Result<String> {
    let (sess_name, win_name) = ws.tmux_session_for(&plan.peer_id);
    let scoped_tag = scoped_target_tag(ws, &plan.tmux_target);
    let window_size = ws.config.tmux.fixed_window_size();
    let existing_session = find_exact_session(&sess_name)?;

    if existing_session.is_none() {
        return Ok(create_exact_session(
            &sess_name,
            win_name.as_deref(),
            &plan.worktree,
            shell_cmd,
            &scoped_tag,
            ws.config.tmux.remain_on_exit,
            window_size,
            &plan.peer_id,
        )?
        .pane_id);
    }

    let sess = existing_session.unwrap();
    match resolve_exact_pane_for_workspace(ws, &plan.tmux_target)? {
        ExactPaneLookup::Found(pane) => {
            verify_peer_pane_ownership(ws, &plan.peer_id, &pane, "respawn")?;
            if let Some(original) = expected_pane {
                // tmux renames an unnamed window by itself once its CLI ends, so the name counts only if
                // the layout sets it (as in #704).
                if pane.pane_id != original.pane_id || pane.session_id != original.session_id
                    || pane.window_id != original.window_id || pane.session_name != original.session_name
                    || (win_name.is_some() && pane.window_name != original.window_name) || pane.owner_tag != original.owner_tag
                    || pane.managed_tag != original.managed_tag
                {
                    bail!("refusing to respawn {}: original pane ownership changed", plan.peer_id);
                }
            }
            if require_dead && !pane.dead {
                bail!(
                    "refusing dead-pane recovery for {}: pane {} is already live",
                    plan.peer_id,
                    pane.pane_id
                );
            }
            let expectation = if require_dead || pane.dead {
                RespawnExpectation::MustBeDead
            } else {
                RespawnExpectation::DeadOrPid(pane.pid)
            };
            let respawned = respawn_exact_pane_guarded(
                &pane,
                &plan.tmux_target,
                expectation,
                &plan.worktree,
                shell_cmd,
                &scoped_tag,
                win_name.is_none(),
                ws.config.tmux.remain_on_exit,
                window_size,
                &plan.peer_id,
            )?;
            if !respawned {
                bail!(
                    "refusing to respawn {}: pane {} changed state or identity before respawn",
                    plan.peer_id,
                    pane.pane_id
                );
            }
            Ok(pane.pane_id)
        }
        ExactPaneLookup::NotFound => {
            verify_session_available_for_workspace(
                ws,
                &sess.session_id,
                &scoped_tag,
                win_name.as_deref(),
                &plan.peer_id,
            )?;
            Ok(create_exact_window(
                &sess.session_id,
                win_name.as_deref(),
                &plan.worktree,
                shell_cmd,
                &scoped_tag,
                ws.config.tmux.remain_on_exit,
                window_size,
                &plan.peer_id,
            )?
            .pane_id)
        }
        ExactPaneLookup::Ambiguous(msg) => {
            bail!("refusing to respawn {}: {msg}", plan.peer_id)
        }
    }
}

/// Watchdog invoked by the collector loop: detects unexpected full exits (where `desired_state == 'running'`
/// yet the tmux pane is dead/missing), enforces crash-loop backoff, auto-restarts with `--resume`,
/// asynchronously sends a crash-recovery kickoff prompt once idle, and alerts master.
pub fn check_and_recover_crashed_peers(ws: &Workspace, conn: &Connection) -> Result<Vec<String>> {
    if !ws.config.watchdog.auto_restart || !tmux_available() {
        return Ok(Vec::new());
    }
    // Coordinate with intentional `stop_peers` teardown (#145 I7): if a stop is actively in flight,
    // skip this tick so watchdog never races session teardown and resurrects stopping peers.
    let Some(_lifecycle_guard) = try_peer_lifecycle_lock(ws)? else {
        return Ok(Vec::new());
    };
    let mut recovered = Vec::new();
    let now = chrono::Utc::now();
    let window_start = (now - chrono::Duration::seconds(ws.config.watchdog.restart_window_secs as i64))
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

    for (peer_id, peer_cfg) in &ws.config.peers {
        let Ok(rec) = get_peer_record(conn, peer_id) else {
            continue;
        };
        if rec.desired_state != "running" {
            continue; // intentionally stopped or crash-loop halted
        }
        let target = rec
            .tmux_target
            .clone()
            .unwrap_or_else(|| ws.tmux_target_for(peer_id));
        match resolve_exact_pane_for_workspace(ws, &target) {
            Ok(ExactPaneLookup::Found(pane)) if !pane.dead => continue,
            Ok(ExactPaneLookup::Found(dead_pane)) => {
                if let Err(err) = verify_peer_pane_ownership(ws, peer_id, &dead_pane, "auto-recover") {
                    crate::db::append_swarm_log(
                        ws,
                        "WARN",
                        "watchdog",
                        &format!("Refusing crash recovery for {peer_id}: {err}"),
                    );
                    continue;
                }
            }
            Ok(ExactPaneLookup::Ambiguous(msg)) => {
                crate::db::append_swarm_log(
                    ws,
                    "WARN",
                    "watchdog",
                    &format!("Refusing crash recovery for {peer_id}: {msg}"),
                );
                continue;
            }
            Ok(ExactPaneLookup::NotFound) => {}
            Err(err) => {
                crate::db::append_swarm_log(
                    ws,
                    "WARN",
                    "watchdog",
                    &format!("Skipping crash recovery for {peer_id}: {err}"),
                );
                continue;
            }
        }

        // Count recent auto-restarts inside crash-loop window
        let recent_restarts: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM events
                 WHERE kind = 'peer.auto_restart' AND actor = ?1 AND created_at >= ?2",
                params![peer_id, window_start],
                |r| r.get(0),
            )
            .unwrap_or(0);

        if recent_restarts as u32 >= ws.config.watchdog.max_restarts_per_window {
            let reason = format!(
                "crash loop detected: {} unexpected exits in {}s — auto-restart paused (run `peerswarm restart --peer {}` after fixing)",
                recent_restarts, ws.config.watchdog.restart_window_secs, peer_id
            );
            conn.execute(
                "UPDATE peers SET desired_state = 'crashed', breaker_state = 'open', breaker_reason = ?1, breaker_tripped_at = ?2 WHERE id = ?3",
                params![reason, now_iso(), peer_id],
            )?;
            let _ = log_event(conn, "peer.crash_loop", peer_id, &reason, None);
            if peer_id != &ws.config.project.master {
                let _ = crate::mail::send_mail(
                    ws,
                    conn,
                    crate::mail::SendMailInput {
                        from_peer: crate::mail::SYSTEM_SENDER,
                        to_target: "master",
                        kind: "alert",
                        priority: "urgent",
                        subject: &format!("Crash loop: {peer_id} auto-restart halted"),
                        body: &reason,
                        item_id: None,
                        tier_hint: None,
                        thread_id: None,
                        artifact_path: None,
                        allow_nudge: true,
                    },
                );
            }
            continue;
        }

        // Exponential backoff between consecutive restarts
        let backoff = ws
            .config
            .watchdog
            .base_backoff_secs
            .saturating_mul(1u64 << (recent_restarts.min(4) as u32));
        if let Some(last_r) = rec
            .last_restart_at
            .as_deref()
            .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
        {
            let elapsed = (now - last_r.with_timezone(&chrono::Utc)).num_seconds();
            if elapsed < backoff as i64 {
                continue;
            }
        }

        // Auto-restart with `--resume` and active account credentials!
        let mut sessions = SessionsStore::load(&ws.sessions_path);
        let active_acc_id = crate::accounts::active_account_id(conn, peer_id)?;
        let active_acc = peer_cfg.find_account(&active_acc_id);
        let plan = build_launch_plan(ws, peer_id, peer_cfg, active_acc.as_ref(), &mut sessions, false);
        let shell_cmd = render_shell_command(
            ws,
            peer_id,
            peer_cfg,
            active_acc.as_ref(),
            &plan.worktree,
            &plan.argv,
        );

        let respawned_at = crate::terminal::boot_ms();
        // Watchdog crash recovery MUST only respawn dead panes (never force-kill a pane that
        // another restart just brought up alive, #145 R4 I11).
        let Ok(pane_id) = spawn_or_respawn_peer(ws, &plan, &shell_cmd, true, None) else {
            continue;
        };
        let started_pinned = started_pane_for_workspace_with_id(ws, &plan.tmux_target, &pane_id);
        sessions.peers.insert(peer_id.clone(), plan.session_id.clone());
        let _ = sessions.save(&ws.sessions_path);

        let pane_pid = started_pinned
            .as_ref()
            .map(|(p, _)| p.pid);
        let now_s = now_iso();
        let _ = conn.execute(
            "UPDATE peers SET
                session_id = ?1,
                tmux_target = ?2,
                pane_pid = ?3,
                status = 'starting',
                restart_count = restart_count + 1,
                last_restart_at = ?4,
                breaker_state = 'closed',
                breaker_reason = NULL,
                breaker_tripped_at = NULL,
                last_seen_at = ?4
             WHERE id = ?5",
            params![plan.session_id, plan.tmux_target, pane_pid, now_s, peer_id],
        );

        let _ = log_event(
            conn,
            "peer.auto_restart",
            peer_id,
            &format!(
                "Watchdog auto-restarted {peer_id} after unexpected exit (attempt #{}, resumed={})",
                recent_restarts + 1,
                plan.resumed
            ),
            Some(&serde_json::json!({
                "peer_id": peer_id,
                "attempt": recent_restarts + 1,
                "account_id": active_acc_id,
                "resumed": plan.resumed,
            })),
        );

        // Send post-start commands & crash-recovery kickoff asynchronously so collector loop never stalls.
        // Strictly pinned to the exact spawned pane, PID, start_ticks, and target identity (#145 R4 I14).
        let prompt = build_kickoff_prompt(conn, peer_id, KickoffKind::CrashRecovery);
        let bg_cli = plan.cli.clone();
        let bg_target_label = plan.tmux_target.clone();
        let bg_post = peer_cfg.post_start_commands.clone();
        let bg_timeout = ws.config.watchdog.ready_timeout_secs.max(5);
        let (bg_ws, bg_peer) = (ws.clone(), peer_id.clone());
        if let Some((started_pane, started_ticks)) = started_pinned {
            spawn_tmux_worker(move || {
                let bg_ready_wait = Duration::from_secs(bg_timeout).max(RECOVERY_INPUT_WAIT);
                let ready = wait_until_pane_ready_for_pane(
                    &started_pane,
                    started_ticks,
                    &bg_cli,
                    bg_ready_wait,
                );
                if test_tmux_worker_stopped() { return; }
                let began = std::time::Instant::now();
                let mut conn = crate::db::open_workspace_db(&bg_ws);
                while !test_tmux_worker_stopped() && conn.is_err() && began.elapsed() < RECOVERY_INPUT_WAIT {
                    thread::sleep(Duration::from_secs(1));
                    conn = crate::db::open_workspace_db(&bg_ws);
                }
                match conn {
                    Ok(conn) => {
                        if !ready && is_known_cli(&bg_cli) {
                            log_prompt_not_sent(&bg_ws, &conn, &bg_peer);
                            return;
                        }
                        let lines = bg_post.iter().chain(std::iter::once(&prompt));
                        for (i, line) in lines.enumerate() {
                            if i > 0 {
                                thread::sleep(Duration::from_millis(800));
                                let _ = wait_until_pane_ready_for_pane(
                                    &started_pane,
                                    started_ticks,
                                    &bg_cli,
                                    Duration::from_secs(12),
                                );
                            }
                            // Each line is tried once. This thread stops if the process or target
                            // identity changes, regardless of operator-control history (#145 R4 I14).
                            let Some(_guard) = wait_to_type_after_start_for_pane(
                                &bg_ws,
                                &conn,
                                &bg_peer,
                                &bg_cli,
                                &started_pane,
                                started_ticks,
                                respawned_at,
                                RECOVERY_INPUT_WAIT,
                            ) else {
                                log_prompt_not_sent(&bg_ws, &conn, &bg_peer);
                                break;
                            };
                            if is_known_cli(&bg_cli)
                                && !capture_pane_for_pane(&started_pane, 0)
                                    .is_ok_and(|s| screen_is_ready_for_startup(&bg_cli, &s))
                            {
                                log_prompt_not_sent(&bg_ws, &conn, &bg_peer);
                                break;
                            }
                            if let Ok(Some(_)) | Err(_) = send_tmux_line_recovery_guarded(
                                &started_pane,
                                started_ticks,
                                &bg_target_label,
                                line,
                            ) {
                                log_prompt_not_sent(&bg_ws, &conn, &bg_peer);
                                break;
                            }
                        }
                    }
                    Err(_) => crate::db::append_swarm_log(&bg_ws, "WARN", "startup-message", &format!("{bg_peer}'s startup message was not sent: its database could not be opened")),
                }
            });
        } else {
            log_prompt_not_sent(ws, conn, peer_id);
        }

        if peer_id != &ws.config.project.master {
            let _ = crate::mail::send_mail(
                ws,
                conn,
                crate::mail::SendMailInput {
                    from_peer: crate::mail::SYSTEM_SENDER,
                    to_target: "master",
                    kind: "alert",
                    priority: "high",
                    subject: &format!("Watchdog auto-restarted {peer_id} after unexpected exit"),
                    body: &format!(
                        "Peer `{peer_id}` exited unexpectedly and was automatically relaunched with `--resume` on account `{active_acc_id}` (attempt #{}). A crash-recovery prompt has been sent so it checks running durable jobs and interrupted subagents.",
                        recent_restarts + 1
                    ),
                    item_id: None,
                    tier_hint: None,
                    thread_id: None,
                    artifact_path: None,
                    allow_nudge: true,
                },
            );
        }

        recovered.push(peer_id.clone());
    }

    Ok(recovered)
}

/// Relaunch an already-configured peer pane on its current active account (preserving `--resume`).
/// Returns `true` if a live tmux pane was respawned, `false` if no tmux session existed yet.
pub fn relaunch_peer_with_active_account(
    ws: &Workspace,
    conn: &Connection,
    peer_id: &str,
) -> Result<bool> {
    relaunch_peer_with_active_account_mode(ws, conn, peer_id, RelaunchMode::Manual, false)
}

/// Screen evidence bound to the exact resolved pane and live process for guarded relaunch tests.
pub(crate) struct GuardedRelaunchEvidence {
    pub pane: PaneProcess,
    pub screen: String,
}

pub(crate) enum RelaunchMode<'a> {
    /// Explicit operator switch/relaunch: errors on unowned/ambiguous panes; `kill -9` + respawn.
    Manual,
    /// Automatic cutoff failover: silently declines unowned/missing panes; immediately `kill -9` + respawn.
    AutoImmediate,
    /// Legacy idle-guarded relaunch pinned to exact captured screen evidence.
    #[cfg_attr(not(test), allow(dead_code))]
    Guarded(&'a GuardedRelaunchEvidence),
}

#[cfg(test)]
pub(crate) fn relaunch_peer_with_active_account_guarded(
    ws: &Workspace,
    conn: &Connection,
    peer_id: &str,
    evidence: Option<&GuardedRelaunchEvidence>,
) -> Result<bool> {
    let mode = match evidence {
        Some(ev) => RelaunchMode::Guarded(ev),
        None => RelaunchMode::Manual,
    };
    relaunch_peer_with_active_account_mode(ws, conn, peer_id, mode, false)
}

/// A confirmed respawn, ready for the caller's short SQLite publication transaction.
/// The actual tmux operation and lifecycle lock acquisition never need a write transaction.
pub(crate) struct AccountRelaunchReceipt {
    pub account_id: String,
    pub session_id: Option<String>,
    pub pane_pid: Option<i64>,
}

pub(crate) fn relaunch_peer_with_active_account_mode(
    ws: &Workspace,
    conn: &Connection,
    peer_id: &str,
    mode: RelaunchMode<'_>,
    fresh_session: bool,
) -> Result<bool> {
    relaunch_peer_account_mode(ws, conn, peer_id, mode, fresh_session, None, |receipt| {
        if let Some(receipt) = receipt {
            conn.execute(
                "UPDATE peers SET session_id = ?1, pane_pid = ?2, active_account_id = ?3,
                                  status = 'starting', last_seen_at = ?4 WHERE id = ?5",
                params![receipt.session_id, receipt.pane_pid, receipt.account_id, now_iso(), peer_id],
            )?;
        }
        Ok(())
    })
}

/// Relaunch using an explicit selected account without first writing it to the DB.
/// Keep the lifecycle fence until the caller publishes the result, including on a
/// missing pane (manual account selection remains allowed when nothing is running).
pub(crate) fn relaunch_peer_account_mode(
    ws: &Workspace,
    conn: &Connection,
    peer_id: &str,
    mode: RelaunchMode<'_>,
    fresh_session: bool,
    selected_account: Option<(&str, &str)>,
    publish: impl FnOnce(Option<&AccountRelaunchReceipt>) -> Result<()>,
) -> Result<bool> {
    if !conn.is_autocommit() {
        bail!("account relaunch requires an autocommit connection");
    }
    let _lifecycle_guard = acquire_peer_lifecycle_lock(ws, Duration::from_secs(15))?;
    // Recheck after waiting for the lifecycle lock, before touching the pane.
    if let Some((from, to)) = selected_account {
        crate::accounts::require_switch_source(conn, peer_id, from, to)?;
    }
    let launched = if tmux_available() {
        relaunch_peer_account_locked(ws, conn, peer_id, mode, fresh_session, selected_account.map(|(_, to)| to))?
    } else {
        None
    };
    if let Some((receipt, sessions)) = launched {
        // Respawn is irreversible. Publish the account and SQLite session identity
        // even if persisting the filesystem session marker subsequently fails.
        publish(Some(&receipt)).with_context(|| format!(
            "pane for {peer_id} respawned on {}, but database publication failed; reconcile the actual account before retrying",
            receipt.account_id
        ))?;
        sessions.save(&ws.sessions_path).with_context(|| format!(
            "pane and database for {peer_id} switched to {}, but session marker persistence failed",
            receipt.account_id
        ))?;
        Ok(true)
    } else {
        publish(None)?;
        Ok(false)
    }
}

fn relaunch_peer_account_locked(
    ws: &Workspace,
    conn: &Connection,
    peer_id: &str,
    mode: RelaunchMode<'_>,
    fresh_session: bool,
    selected_account: Option<&str>,
) -> Result<Option<(AccountRelaunchReceipt, SessionsStore)>> {
    let peer = ws
        .config
        .peers
        .get(peer_id)
        .ok_or_else(|| anyhow::anyhow!("unknown peer '{peer_id}'"))?;
    let target = ws.tmux_target_for(peer_id);
    let scoped_tag = scoped_target_tag(ws, &target);
    let (_sess, win) = ws.tmux_session_for(peer_id);
    let fail_silent = !matches!(mode, RelaunchMode::Manual);
    let pane = match resolve_exact_pane_for_workspace(ws, &target)? {
        ExactPaneLookup::Found(pane) => {
            if let Err(err) = verify_peer_pane_ownership(ws, peer_id, &pane, "relaunch") {
                if fail_silent {
                    return Ok(None);
                }
                return Err(err);
            }
            pane
        }
        ExactPaneLookup::NotFound => {
            // Automatic paths decline whoever holds the target without turning the decline into
            // an error. An explicit relaunch reports absent only if nothing unverified holds it.
            if fail_silent {
                return Ok(None);
            }
            let Some(pane_id) = unverified_target_occupant(ws, &target)? else { return Ok(None) };
            bail!("refusing to relaunch {peer_id}: pane {pane_id} in tmux target '{target}' has no verified PeerSwarm ownership");
        }
        ExactPaneLookup::Ambiguous(msg) => {
            if fail_silent {
                return Ok(None);
            }
            bail!("refusing to relaunch {peer_id}: {msg}");
        }
    };

    let mut sessions = SessionsStore::load(&ws.sessions_path);
    let active_acc_id = match selected_account {
        Some(id) => id.to_owned(),
        None => crate::accounts::active_account_id(conn, peer_id)?,
    };
    let active_acc = peer.find_account(&active_acc_id);
    // Account switches rotate to a brand-new session (`fresh_session = true`) for all CLIs
    // unless `peer.session_id` is explicitly pinned in peerswarm.toml. Same-account relaunches
    // (`fresh_session = false`) preserve `--resume` / `--continue` (and still start fresh for
    // `agy` when the target profile has no prior conversation in this worktree).
    let agy_target_session = if !fresh_session && peer.cli == "agy" && peer.session_id.is_none() {
        let home = std::env::var("HOME")
            .map(PathBuf::from)
            .unwrap_or_else(|_| PathBuf::from("/root"));
        let new_profile_dir = crate::usage::agy_profile_dir_for_account(&home, active_acc.as_ref());
        crate::usage::resolve_agy_live_root_session_id_in(&new_profile_dir, ws, peer_id)
    } else {
        None
    };
    let launch_fresh = peer.session_id.is_none()
        && (fresh_session || (peer.cli == "agy" && agy_target_session.is_none()));
    let plan = build_launch_plan(ws, peer_id, peer, active_acc.as_ref(), &mut sessions, launch_fresh);
    let shell_cmd = render_shell_command(
        ws,
        peer_id,
        peer,
        active_acc.as_ref(),
        &plan.worktree,
        &plan.argv,
    );

    let mut temp_remain_on_exit = false;
    let expectation = match mode {
        RelaunchMode::Guarded(ev) => {
            let resolved_proc = PaneProcess::from_resolved(&pane, &target);
            if pane.dead || resolved_proc != ev.pane {
                return Ok(None);
            }
            // Reobserve the same live, owned pane and refuse changed/non-idle
            // evidence. This is a readiness check, not a claim that the vendor UI
            // cannot change between capture and the identity-guarded operation.
            let Ok(current) = capture_pane_for_pane(&ev.pane, 0) else {
                return Ok(None);
            };
            if current != ev.screen || !no_work_to_interrupt_proven(conn, peer_id, &peer.cli, &current).unwrap_or(false) {
                return Ok(None);
            }
            RespawnExpectation::LivePid(ev.pane.pid)
        }
        RelaunchMode::Manual | RelaunchMode::AutoImmediate if pane.dead => {
            RespawnExpectation::MustBeDead
        }
        RelaunchMode::Manual | RelaunchMode::AutoImmediate => {
            // Immediately `kill -9` (SIGKILL) the verified peer process tree before respawning
            // the target account so old CLIs/subagents exit right away instead of stalling on
            // graceful shutdown or deferring cutoff failover. Always set `remain-on-exit on`
            // on the window first (even if config says true, the live window may not have it
            // set yet) so SIGKILL never closes the tmux pane before `respawn-pane` runs.
            let _ = tmux_cmd(&["set-window-option", "-t", &pane.window_id, "remain-on-exit", "on"]);
            if !ws.config.tmux.remain_on_exit {
                temp_remain_on_exit = true;
            }
            if let Some(verified) = capture_verified_pane_process(&pane, &target) {
                let _ = terminate_verified_pane_process(peer, &verified, true, true);
            }
            RespawnExpectation::DeadOrPid(pane.pid)
        }
    };

    let respawned = respawn_exact_pane_guarded(
        &pane,
        &target,
        expectation,
        &plan.worktree,
        &shell_cmd,
        &scoped_tag,
        win.is_none(),
        ws.config.tmux.remain_on_exit,
        ws.config.tmux.fixed_window_size(),
        &format!("{peer_id} while switching to {active_acc_id}"),
    )?;
    if temp_remain_on_exit {
        let _ = tmux_cmd(&["set-window-option", "-t", &pane.window_id, "remain-on-exit", "off"]);
    }
    if !respawned {
        // A manual selection may proceed when no pane exists, but a refused
        // respawn of an existing pane is not an absence. Keep the old account
        // rather than reporting a switch while the old pane may still run.
        if !fail_silent && selected_account.is_some() {
            bail!("account relaunch for {peer_id} was refused; selection unchanged");
        }
        return Ok(None);
    }

    // For `agy` and fresh `codex` switches, the CLI allocates its own conversation/rollout ID once
    // started, so clear `peers.session_id` in SQLite until `sync_token_usage` discovers it, while
    // keeping a session marker in `sessions.peers` so subsequent watchdog crash recovery still
    // passes `--continue` / `resume --last`. For `claude`, `--session-id` is known upfront.
    let effective_session_id: Option<String> = if peer.cli == "agy" && peer.session_id.is_none() {
        agy_target_session
    } else if launch_fresh && peer.cli == "codex" && peer.session_id.is_none() {
        None
    } else {
        Some(plan.session_id.clone())
    };

    let stored_session_marker = effective_session_id
        .clone()
        .unwrap_or_else(|| plan.session_id.clone());
    sessions
        .peers
        .insert(plan.peer_id.clone(), stored_session_marker);
    let pane_pid = pane_info(&pane.pane_id).and_then(|(dead, pid)| (!dead).then_some(pid));
    Ok(Some((AccountRelaunchReceipt {
        account_id: active_acc_id,
        session_id: effective_session_id,
        pane_pid,
    }, sessions)))
}

pub(crate) fn build_fresh_rotation_kickoff_prompt(
    cli: &str,
    peer_id: &str,
    session_name: &str,
    handoff_path: Option<&Path>,
    reason: &str,
) -> String {
    let handoff_clause = match handoff_path {
        Some(p) => format!("; read rotation handoff at `{}`", p.display()),
        None => String::new(),
    };
    let rename_clause = if cli == "agy" {
        format!(
            "; first rename this conversation to `{session_name}` via the `conversations` skill (`ConversationService/UpdateConversation` with `$ANTIGRAVITY_LS_ADDRESS`, `$ANTIGRAVITY_CSRF_TOKEN`, `$ANTIGRAVITY_CONVERSATION_ID`)"
        )
    } else {
        String::new()
    };
    format!(
        "activate peerswarm (rotated {peer_id} to fresh session `{session_name}`: {reason}{handoff_clause}{rename_clause}; run `peerswarm activate --peer {peer_id}` and `peerswarm job list --all --peer {peer_id}` to inspect unread mail, reattach to running durable jobs without duplicating them, and respawn any needed interrupted subagents)"
    )
}

pub(crate) fn build_account_switch_kickoff_prompt(
    cli: &str,
    peer_id: &str,
    from_account: &str,
    to_account: &str,
    session_name: &str,
    handoff_path: Option<&Path>,
) -> String {
    let handoff_clause = match handoff_path {
        Some(p) => format!("; read switch handoff at `{}`", p.display()),
        None => String::new(),
    };
    let rename_clause = if cli == "agy" {
        format!(
            "; first rename this conversation to `{session_name}` via the `conversations` skill (`ConversationService/UpdateConversation` with `$ANTIGRAVITY_LS_ADDRESS`, `$ANTIGRAVITY_CSRF_TOKEN`, `$ANTIGRAVITY_CONVERSATION_ID`)"
        )
    } else {
        String::new()
    };
    format!(
        "activate peerswarm (account switched {from_account} -> {to_account} for {peer_id}; fresh session `{session_name}`{handoff_clause}{rename_clause}; run `peerswarm activate --peer {peer_id}` and `peerswarm job list --all --peer {peer_id}` to inspect unread mail, reattach to running durable jobs without duplicating them, and respawn any needed interrupted subagents)"
    )
}

/// Asynchronously sends a guarded post-switch activation prompt after an account switch that
/// rotated to a fresh session. Strictly pinned to the newly respawned pane, PID, start_ticks,
/// and operator-control gates — identical to watchdog recovery.
pub(crate) fn schedule_account_switch_kickoff(
    ws: &Workspace,
    peer_id: &str,
    from_account: &str,
    to_account: &str,
    session_name: &str,
    handoff_path: Option<&Path>,
) {
    if !tmux_available() {
        return;
    }
    let Some(peer_cfg) = ws.config.peers.get(peer_id) else {
        return;
    };
    let target = ws.tmux_target_for(peer_id);
    let Some((started_pane, started_ticks)) = started_pane_for_workspace(ws, &target) else {
        return;
    };
    let respawned_at = crate::terminal::boot_ms();
    let prompt = build_account_switch_kickoff_prompt(
        &peer_cfg.cli,
        peer_id,
        from_account,
        to_account,
        session_name,
        handoff_path,
    );
    let bg_cli = peer_cfg.cli.clone();
    let bg_post = peer_cfg.post_start_commands.clone();
    let bg_timeout = ws.config.watchdog.ready_timeout_secs.max(10);
    let (bg_ws, bg_peer) = (ws.clone(), peer_id.to_string());

    spawn_tmux_worker(move || {
        let bg_ready_wait = Duration::from_secs(bg_timeout).max(RECOVERY_INPUT_WAIT);
        let ready = wait_until_pane_ready_for_pane(
            &started_pane,
            started_ticks,
            &bg_cli,
            bg_ready_wait,
        );
        if test_tmux_worker_stopped() { return; }
        let began = std::time::Instant::now();
        let mut conn = crate::db::open_workspace_db(&bg_ws);
        while !test_tmux_worker_stopped() && conn.is_err() && began.elapsed() < RECOVERY_INPUT_WAIT {
            thread::sleep(Duration::from_secs(1));
            conn = crate::db::open_workspace_db(&bg_ws);
        }
        if let Ok(conn) = conn {
            if !ready && is_known_cli(&bg_cli) {
                log_prompt_not_sent(&bg_ws, &conn, &bg_peer);
                return;
            }
            let lines = bg_post.iter().chain(std::iter::once(&prompt));
            for (i, line) in lines.enumerate() {
                if i > 0 {
                    thread::sleep(Duration::from_millis(800));
                    let _ = wait_until_pane_ready_for_pane(
                        &started_pane,
                        started_ticks,
                        &bg_cli,
                        Duration::from_secs(12),
                    );
                }
                let Some(_guard) = wait_to_type_after_start_for_pane(
                    &bg_ws,
                    &conn,
                    &bg_peer,
                    &bg_cli,
                    &started_pane,
                    started_ticks,
                    respawned_at,
                    RECOVERY_INPUT_WAIT,
                ) else {
                    log_prompt_not_sent(&bg_ws, &conn, &bg_peer);
                    break;
                };
                if is_known_cli(&bg_cli)
                    && !capture_pane_for_pane(&started_pane, 0)
                        .is_ok_and(|s| screen_is_ready_for_startup(&bg_cli, &s))
                {
                    log_prompt_not_sent(&bg_ws, &conn, &bg_peer);
                    break;
                }
                if let Ok(Some(_)) | Err(_) = send_tmux_line_recovery_guarded(
                    &started_pane,
                    started_ticks,
                    &target,
                    line,
                ) {
                    log_prompt_not_sent(&bg_ws, &conn, &bg_peer);
                    break;
                }
            }
        }
    });
}

pub fn ensure_dashboard_window(ws: &Workspace) -> Result<()> {
    if !tmux_available() {
        return Ok(());
    }
    let (sess, win) = ws.dashboard_tmux_session();
    let target = ws.dashboard_tmux_target();
    let scoped_tag = scoped_target_tag(ws, &target);
    let dead_pane = match resolve_exact_pane_for_workspace(ws, &target)? {
        ExactPaneLookup::Found(pane) => {
            if !dashboard_pane_has_ownership_proof(ws, &pane) {
                bail!(
                    "refusing to manage dashboard tmux target '{target}': pane {} lacks workspace-scoped {PEERSWARM_TARGET_OPT} tag and verified PeerSwarm dashboard ownership proof",
                    pane.pane_id
                );
            }
            if !pane.dead {
                if pane.owner_tag != scoped_tag || pane.managed_tag != scoped_tag {
                    let prior = (!pane.owner_tag.is_empty()).then_some(pane.owner_tag.as_str());
                    tag_managed_pane(
                        &pane.pane_id,
                        &pane.session_id,
                        &pane.window_id,
                        &scoped_tag,
                        win.is_none(),
                        prior,
                    )?;
                }
                return Ok(()); // already running
            }
            Some(pane)
        }
        ExactPaneLookup::NotFound => None,
        ExactPaneLookup::Ambiguous(msg) => {
            bail!("refusing to manage dashboard tmux target '{target}': {msg}");
        }
    };

    let exe = std::env::current_exe()
        .map(|p| p.display().to_string())
        .unwrap_or_else(|_| "peerswarm".to_string());
    let mut env_prefix = String::new();
    if is_test_tmux_isolation_active() {
        env_prefix.push_str(&format!(
            "unset TMUX TMUX_TMPDIR PEERSWARM_TMUX_SOCKET; export {ENV_TEST_TMUX_ISOLATION}=1; "
        ));
        if let Some((root, sock)) = current_thread_test_tmux_socket() {
            env_prefix.push_str(&format!(
                "export {ENV_TEST_TMUX_ROOT}={} {ENV_TEST_TMUX_SOCKET}={}; ",
                shell_quote(&root.display().to_string()),
                shell_quote(&sock.display().to_string())
            ));
        }
    }
    let inner = format!(
        "{env_prefix}export PEERSWARM_ROOT={}; exec {} serve --bind {} --port {}",
        shell_quote(&ws.repo_root.display().to_string()),
        shell_quote(&exe),
        shell_quote(&ws.config.dashboard.bind),
        ws.config.dashboard.port
    );
    let shell_cmd = format!("bash -lc {}", shell_quote(&inner));
    let workdir = ws.repo_root.display().to_string();

    if let Some(pane) = dead_pane {
        let respawned = respawn_exact_pane_guarded(
            &pane,
            &target,
            RespawnExpectation::MustBeDead,
            &workdir,
            &shell_cmd,
            &scoped_tag,
            win.is_none(),
            ws.config.tmux.remain_on_exit,
            None,
            "dashboard",
        )?;
        if !respawned {
            bail!(
                "refusing to respawn dashboard tmux target '{target}': pane {} changed state or identity before respawn",
                pane.pane_id
            );
        }
    } else if let Some(existing_sess) = find_exact_session(&sess)? {
        verify_session_available_for_workspace(
            ws,
            &existing_sess.session_id,
            &scoped_tag,
            win.as_deref(),
            "dashboard",
        )?;
        let _ = create_exact_window(
            &existing_sess.session_id,
            win.as_deref(),
            &workdir,
            &shell_cmd,
            &scoped_tag,
            ws.config.tmux.remain_on_exit,
            None,
            "dashboard",
        )?;
    } else {
        let _ = create_exact_session(
            &sess,
            win.as_deref(),
            &workdir,
            &shell_cmd,
            &scoped_tag,
            ws.config.tmux.remain_on_exit,
            None,
            "dashboard",
        )?;
    }
    Ok(())
}

pub fn stop_peers(
    ws: &Workspace,
    conn: &Connection,
    peer_filter: Option<&str>,
    kill_session: bool,
    force_kill: bool,
) -> Result<Vec<String>> {
    let requested_ids: Vec<String> = match peer_filter {
        Some(id) => {
            if !ws.config.peers.contains_key(id) {
                bail!("unknown peer '{}'", id);
            }
            vec![id.to_string()]
        }
        None => ws.config.peers.keys().cloned().collect(),
    };

    // Coordinate teardown with watchdog crash recovery (#145 I7) so a concurrent collector tick
    // cannot resurrect peers while a stop or shared-session teardown is in progress.
    let _lifecycle_guard = acquire_peer_lifecycle_lock(ws, Duration::from_secs(15))?;

    // Expand the affected peer set when `--kill-session` tears down a shared session (e.g.
    // `windows` layout, where all peers share one tmux session), so every peer whose window will
    // be destroyed is marked `desired_state='stopped'` atomically BEFORE killing the session (#145 I7).
    let mut ids = requested_ids.clone();
    if kill_session {
        let killed_sessions: std::collections::HashSet<String> = requested_ids
            .iter()
            .map(|id| ws.tmux_session_for(id).0)
            .collect();
        for other in ws.config.peers.keys() {
            if !ids.contains(other) && killed_sessions.contains(&ws.tmux_session_for(other).0) {
                ids.push(other.clone());
            }
        }
    }

    struct PlannedPeerStop {
        id: String,
        target: String,
        exact_pane: Option<TmuxPane>,
        verified_proc: Option<VerifiedPaneProcess>,
    }

    // 1. Validate EVERY affected peer's exact pane, ownership, and session BEFORE mutating DB or killing anything.
    let mut plans = Vec::with_capacity(ids.len());
    for id in &ids {
        let target = ws.tmux_target_for(id);
        let exact_pane = match resolve_exact_pane_for_workspace(ws, &target)? {
            ExactPaneLookup::Found(pane) => {
                verify_peer_pane_ownership(ws, id, &pane, "stop")?;
                Some(pane)
            }
            ExactPaneLookup::NotFound => {
                // Without --kill-session, a stop of a target that something unverified still holds
                // would report the peer stopped and mark it so. Refuse before any change instead.
                if !kill_session {
                    if let Some(pane_id) = unverified_target_occupant(ws, &target)? {
                        bail!("refusing to stop {id}: pane {pane_id} in tmux target '{target}' has no verified PeerSwarm ownership");
                    }
                }
                None
            }
            ExactPaneLookup::Ambiguous(msg) => {
                bail!("refusing to stop {id}: {msg}");
            }
        };
        let verified_proc = exact_pane.as_ref().and_then(|pane| capture_verified_pane_process(pane, &target));
        if exact_pane.as_ref().is_some_and(|pane| !pane.dead) && verified_proc.is_none() {
            bail!("refusing to stop {id}: live pane process could not be revalidated");
        }
        plans.push(PlannedPeerStop {
            id: id.clone(),
            target,
            exact_pane,
            verified_proc,
        });
    }

    // Also pre-validate dashboard ownership when stopping the full swarm (`peer_filter.is_none()`).
    let mut planned_dash: Option<(String, Option<TmuxPane>)> = None;
    if peer_filter.is_none() {
        let dtarget = ws.dashboard_tmux_target();
        let dash_pane = match resolve_exact_pane_for_workspace(ws, &dtarget)? {
            ExactPaneLookup::Found(pane) => {
                if !dashboard_pane_has_ownership_proof(ws, &pane) {
                    bail!(
                        "refusing to stop dashboard tmux target '{dtarget}': pane {} lacks workspace-scoped {PEERSWARM_TARGET_OPT} tag and verified PeerSwarm dashboard ownership proof",
                        pane.pane_id
                    );
                }
                Some(pane)
            }
            ExactPaneLookup::NotFound => {
                // The same as for a peer above.
                if !kill_session {
                    if let Some(pane_id) = unverified_target_occupant(ws, &dtarget)? {
                        bail!("refusing to stop dashboard tmux target '{dtarget}': pane {pane_id} has no verified PeerSwarm dashboard ownership");
                    }
                }
                None
            }
            ExactPaneLookup::Ambiguous(msg) => {
                bail!("refusing to stop dashboard tmux target '{dtarget}': {msg}");
            }
        };
        planned_dash = Some((dtarget, dash_pane));
    }

    // 2. Mark ALL affected peers `desired_state='stopped'` in ONE atomic transaction BEFORE
    //    signaling or killing any pane/session (#145 I7). Leaves `status`/`pane_pid` untouched if
    //    teardown fails.
    {
        let tx = rusqlite::Transaction::new_unchecked(conn, rusqlite::TransactionBehavior::Immediate)?;
        for plan in &plans {
            tx.execute(
                "UPDATE peers SET desired_state = 'stopped' WHERE id = ?1",
                params![plan.id],
            )?;
        }
        tx.commit()?;
    }

    // 3. Terminate/close only individually verified panes. Session-wide membership
    // cannot be proven atomically with a container kill, so never destroy the
    // container wholesale. A shared session naturally disappears only when its
    // last verified pane closes; unrelated panes remain untouched.
    let mut stale_peers = std::collections::HashSet::new();
    for plan in &plans {
        if let (Some(peer_cfg), Some(proc_ref)) =
            (ws.config.peers.get(&plan.id), plan.verified_proc.as_ref())
        {
            if !terminate_verified_pane_process(peer_cfg, proc_ref, force_kill, false) {
                stale_peers.insert(plan.id.clone());
            }
        }
    }
    for plan in &plans {
        if stale_peers.contains(&plan.id) {
            continue;
        }
        if let Some(pane) = &plan.exact_pane {
            let expected_pid = plan.verified_proc.as_ref().map(|p| p.pid);
            if !kill_exact_pane_guarded(pane, &plan.target, expected_pid, &plan.id)? {
                stale_peers.insert(plan.id.clone());
            }
        }
    }
    let mut dashboard_refused = false;
    if let Some((dtarget, dash_pane)) = planned_dash {
        if let Some(pane) = dash_pane {
            let expected_pid = (!pane.dead).then_some(pane.pid);
            dashboard_refused = !kill_exact_pane_guarded(&pane, &dtarget, expected_pid, "dashboard")?;
        }
    }

    // 4. Record dead status and audit events for all cleanly stopped peers atomically.
    let mut stopped = Vec::with_capacity(plans.len());
    {
        let tx = rusqlite::Transaction::new_unchecked(conn, rusqlite::TransactionBehavior::Immediate)?;
        for plan in &plans {
            if stale_peers.contains(&plan.id) {
                continue;
            }
            tx.execute(
                "UPDATE peers SET status = 'dead', pane_pid = NULL, waiter_pid = NULL WHERE id = ?1",
                params![plan.id],
            )?;
            log_event(
                &tx,
                "peer.stop",
                &plan.id,
                &format!("Stopped tmux target {}", plan.target),
                None,
            )?;
            stopped.push(plan.id.clone());
        }
        tx.commit()?;
    }
    if !stale_peers.is_empty() {
        let mut stale_list: Vec<String> = stale_peers.into_iter().collect();
        stale_list.sort();
        bail!(
            "stop aborted for changed pane/process ({}): pane or process changed before teardown",
            stale_list.join(", ")
        );
    }
    if dashboard_refused {
        bail!("owned peers stopped; dashboard pane changed before teardown");
    }
    if kill_session {
        let mut requested_sessions: std::collections::BTreeSet<String> =
            requested_ids.iter().map(|id| ws.tmux_session_for(id).0).collect();
        if peer_filter.is_none() {
            requested_sessions.insert(ws.dashboard_tmux_session().0);
        }
        let mut retained = Vec::new();
        for session in requested_sessions {
            if find_exact_session(&session)?.is_some() {
                retained.push(session);
            }
        }
        if !retained.is_empty() {
            bail!("owned panes stopped; retained sessions without complete owned-pane teardown: {}", retained.join(", "));
        }
    }
    Ok(stopped)
}

/// Exact tmux command and qualified target for attaching/switching to a resolved pane (#145 I1).
/// Qualifies linked windows as `$session_id:@window_id` so switching never lands in a different
/// session that happens to link the same `@window_id`.
fn attach_command_for_pane(pane: &TmuxPane, inside_tmux: bool) -> (&'static str, String) {
    if inside_tmux {
        ("switch-client", format!("{}:{}", pane.session_id, pane.window_id))
    } else {
        ("attach-session", pane.session_id.clone())
    }
}

/// Select the resolved window inside its exact `$session_id` (qualified `$session_id:@window_id`
/// so a window linked into multiple sessions only changes active window in the verified session)
/// and select its exact `%pane_id` (#145 I1).
fn select_exact_pane_in_session(pane: &TmuxPane) -> Result<()> {
    let qualified_window = format!("{}:{}", pane.session_id, pane.window_id);
    let w_out = tmux_cmd(&["select-window", "-t", &qualified_window])?;
    if !w_out.status.success() {
        bail!(
            "tmux select-window -t {qualified_window} failed: {}",
            String::from_utf8_lossy(&w_out.stderr).trim()
        );
    }
    let p_out = tmux_cmd(&["select-pane", "-t", &pane.pane_id])?;
    if !p_out.status.success() {
        bail!(
            "tmux select-pane -t {} failed: {}",
            pane.pane_id,
            String::from_utf8_lossy(&p_out.stderr).trim()
        );
    }
    Ok(())
}

pub fn attach_peer(ws: &Workspace, peer_id: Option<&str>) -> Result<()> {
    let target_peer = peer_id.unwrap_or(&ws.config.project.master);
    let target = ws.tmux_target_for(target_peer);
    let pane = require_exact_pane_for_workspace(ws, &target)
        .with_context(|| format!("cannot attach to {target_peer} (is the swarm launched?)"))?;
    // Propagate selection failure instead of continuing to attach to an unrelated active window (#145 R4 I3).
    select_exact_pane_in_session(&pane)
        .with_context(|| format!("cannot select resolved pane {} for {target_peer}", pane.pane_id))?;
    let inside_tmux = if is_test_tmux_isolation_active() {
        false
    } else {
        std::env::var("TMUX")
            .map(|v| !v.trim().is_empty())
            .unwrap_or(false)
    };
    let (subcmd, exact_id) = attach_command_for_pane(&pane, inside_tmux);
    let qualified_window = format!("{}:{}", pane.session_id, pane.window_id);
    // Re-select the exact resolved window and pane in the same tmux invocation right before
    // attaching/switching so if the pane closed or another window became active, attach aborts (#145 R4 I3).
    let status = build_tmux_command()?
        .args([
            "select-window",
            "-t",
            &qualified_window,
            ";",
            "select-pane",
            "-t",
            &pane.pane_id,
            ";",
            subcmd,
            "-t",
            &exact_id,
        ])
        .status()
        .with_context(|| format!("failed running tmux {subcmd}"))?;
    if !status.success() {
        bail!(
            "tmux {subcmd} -t {} ({}) failed (is the swarm launched?)",
            target,
            exact_id
        );
    }
    Ok(())
}

/// Stream `peerswarm.state/work/swarm.log` cleanly in the foreground (used by `peerswarm logs`
/// and `peerswarm launch --follow` so the launcher acts as a dedicated non-TUI logging console).
pub fn stream_swarm_logs(ws: &Workspace, lines: usize, follow: bool) -> Result<()> {
    use std::io::{Read, Seek, SeekFrom, Write};

    for line in crate::db::read_swarm_log_tail(ws, lines) {
        println!("{line}");
    }
    let _ = std::io::stdout().flush();
    if !follow {
        return Ok(());
    }

    println!(
        "--- Following {} (Ctrl-C to detach console; swarm keeps running in background) ---",
        ws.swarm_log_path.display()
    );
    let _ = std::io::stdout().flush();

    let mut offset: u64 = std::fs::metadata(&ws.swarm_log_path)
        .map(|m| m.len())
        .unwrap_or(0);
    loop {
        if let Ok(meta) = std::fs::metadata(&ws.swarm_log_path) {
            let len = meta.len();
            if len < offset {
                offset = 0; // rotated
            }
            if len > offset {
                if let Ok(mut f) = std::fs::File::open(&ws.swarm_log_path) {
                    if f.seek(SeekFrom::Start(offset)).is_ok() {
                        let mut chunk = String::new();
                        if f.read_to_string(&mut chunk).is_ok() {
                            offset += chunk.len() as u64;
                            print!("{chunk}");
                            let _ = std::io::stdout().flush();
                        }
                    }
                }
            }
        }
        thread::sleep(Duration::from_millis(400));
    }
}

pub fn pane_info(target: &str) -> Option<(bool, i64)> {
    match resolve_exact_pane(target).ok()? {
        ExactPaneLookup::Found(pane) => Some((pane.dead, pane.pid)),
        ExactPaneLookup::NotFound | ExactPaneLookup::Ambiguous(_) => None,
    }
}

/// Capture pane text AND verify `identity` (plus optional live `expected_pid`) in ONE atomic tmux
/// command queue (`capture-pane ; display-message`), discarding the capture on any mismatch
/// (#145 R4 I5/I7).
fn capture_pane_with_identity(
    identity: &PaneIdentity,
    expected_pid: Option<i64>,
    lines: usize,
) -> Result<String> {
    if !is_tmux_pane_id(&identity.id) {
        bail!("invalid tmux pane id '{}'", identity.id);
    }
    let start = format!("-{lines}");
    let mark = format!("ps-cap-{}", uuid::Uuid::new_v4().simple());
    let meta_fmt = format!(
        "{mark}\x1e#{{pane_id}}{s}#{{session_name}}{s}#{{window_name}}{s}#{{{PEERSWARM_TARGET_OPT}}}{s}#{{{PEERSWARM_MANAGED_OPT}}}{s}#{{pane_dead}}{s}#{{pane_pid}}",
        s = TMUX_FIELD_SEP
    );
    let out = tmux_cmd(&[
        "capture-pane",
        "-e",
        "-p",
        "-J",
        "-t",
        &identity.id,
        "-S",
        &start,
        ";",
        "display-message",
        "-p",
        "-t",
        &identity.id,
        &meta_fmt,
    ])?;
    if !out.status.success() {
        bail!(
            "tmux capture-pane failed for {}: {}",
            identity.id,
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    let raw = String::from_utf8_lossy(&out.stdout);
    let sep = format!("{mark}\x1e");
    let Some((captured, meta_raw)) = raw.rsplit_once(&sep) else {
        bail!("tmux capture-pane identity check returned incomplete metadata for {}", identity.id);
    };
    let meta_line = meta_raw.trim_end_matches(&['\r', '\n'][..]);
    let parts: Vec<&str> = meta_line.split(TMUX_FIELD_SEP).collect();
    if parts.len() != 7
        || !identity.matches_observed(parts[0], parts[1], parts[2], parts[3], parts[4])
    {
        bail!("tmux pane {} identity changed during capture", identity.id);
    }
    if let Some(pid) = expected_pid {
        let dead = parts[5] == "1";
        let cur_pid = parts[6].parse::<i64>().unwrap_or(-1);
        if dead || cur_pid != pid {
            bail!("tmux pane {} process changed during capture", identity.id);
        }
    }
    Ok(strip_ansi_without_dim_prompt_placeholder(captured))
}

/// Atomically capture a pinned `PaneProcess` while verifying session/window/tags + live PID in the
/// SAME tmux command queue (#145 R4 I5/I7/I8).
pub(crate) fn capture_pane_for_pane(pane: &PaneProcess, lines: usize) -> Result<String> {
    capture_pane_with_identity(&pane.identity, Some(pane.pid), lines)
}

pub fn capture_pane(target: &str, lines: usize) -> Result<String> {
    let pane = require_exact_pane(target)?;
    let identity = PaneIdentity::from_resolved(&pane, target);
    capture_pane_with_identity(&identity, None, lines)
}

pub fn capture_pane_for_workspace(ws: &Workspace, target: &str, lines: usize) -> Result<String> {
    let pane = require_exact_pane_for_workspace(ws, target)?;
    let identity = PaneIdentity::from_resolved(&pane, target);
    capture_pane_with_identity(&identity, None, lines)
}

/// Capture read-only live terminal screen preserving ANSI color escape sequences (`-e`)
/// and exact pane dimensions, validating resolved identity in the SAME tmux command queue (#145 R4 I5).
/// The time is from just before the screen is captured, after the initial lookup is known.
pub fn capture_pane_ansi(target: &str, lines: usize) -> Result<(String, String, i64, i64, chrono::DateTime<chrono::Utc>)> {
    let pane = require_exact_pane(target)?;
    capture_pane_ansi_resolved(&pane, target, lines)
}

pub(crate) fn capture_pane_ansi_for_workspace(
    ws: &Workspace,
    target: &str,
    lines: usize,
) -> Result<(String, String, i64, i64, chrono::DateTime<chrono::Utc>)> {
    let pane = require_exact_pane_for_workspace(ws, target)?;
    capture_pane_ansi_resolved(&pane, target, lines)
}

fn capture_pane_ansi_resolved(
    pane: &TmuxPane,
    target_label: &str,
    lines: usize,
) -> Result<(String, String, i64, i64, chrono::DateTime<chrono::Utc>)> {
    let identity = PaneIdentity::from_resolved(pane, target_label);
    let start = format!("-{lines}");
    let mark = format!("ps-ansi-{}", uuid::Uuid::new_v4().simple());
    let meta_fmt = format!(
        "{mark}\x1e#{{pane_id}}{s}#{{session_name}}{s}#{{window_name}}{s}#{{{PEERSWARM_TARGET_OPT}}}{s}#{{{PEERSWARM_MANAGED_OPT}}}{s}#{{pane_width}}{s}#{{pane_height}}",
        s = TMUX_FIELD_SEP
    );
    let captured_at = chrono::Utc::now();
    let out = tmux_cmd(&[
        "capture-pane",
        "-e",
        "-p",
        "-t",
        &pane.pane_id,
        "-S",
        &start,
        ";",
        "display-message",
        "-p",
        "-t",
        &pane.pane_id,
        &meta_fmt,
    ])?;
    if !out.status.success() {
        bail!(
            "tmux capture-pane -e failed for {} ({}): {}",
            target_label,
            pane.pane_id,
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    let raw = String::from_utf8_lossy(&out.stdout);
    let sep = format!("{mark}\x1e");
    let Some((ansi_part, meta_raw)) = raw.rsplit_once(&sep) else {
        bail!("tmux capture-pane -e returned incomplete identity metadata for {target_label}");
    };
    let meta_line = meta_raw.trim_end_matches(&['\r', '\n'][..]);
    let parts: Vec<&str> = meta_line.split(TMUX_FIELD_SEP).collect();
    if parts.len() != 7
        || !identity.matches_observed(parts[0], parts[1], parts[2], parts[3], parts[4])
    {
        bail!("tmux pane {} identity changed during ANSI capture for {target_label}", pane.pane_id);
    }
    let width = parts[5].parse::<i64>().unwrap_or(pane.width);
    let height = parts[6].parse::<i64>().unwrap_or(pane.height);
    let ansi = ansi_part.to_string();
    let plain = strip_ansi(&ansi);
    Ok((ansi, plain, width, height, captured_at))
}

/// One pane, its live process, and its resolved container/ownership identity (#145 R4 I4–I14).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PaneProcess {
    pub id: String,
    pub pid: i64,
    pub identity: PaneIdentity,
}

impl PaneProcess {
    pub(crate) fn from_resolved(pane: &TmuxPane, target: &str) -> Self {
        Self {
            id: pane.pane_id.clone(),
            pid: pane.pid,
            identity: PaneIdentity::from_resolved(pane, target),
        }
    }

    pub(crate) fn live_format_conditions(&self, require_not_in_mode: bool) -> Option<Vec<String>> {
        if self.pid <= 0 {
            return None;
        }
        let mut conds = self.identity.format_conditions()?;
        conds.push("#{==:#{pane_dead},0}".to_string());
        conds.push(format!("#{{==:#{{pane_pid}},{}}}", self.pid));
        if require_not_in_mode {
            conds.push("#{==:#{pane_in_mode},0}".to_string());
        }
        Some(conds)
    }
}

/// None if the pane is missing, ambiguous, dead or in copy mode (where keys go to tmux,
/// not to the CLI), or if tmux does not give a full answer.
#[cfg(test)]
pub(crate) fn pane_ready_for_keys(target: &str) -> Option<PaneProcess> {
    live_pane(target).and_then(|(pane, in_mode)| (!in_mode).then_some(pane))
}

pub(crate) fn pane_ready_for_keys_for_workspace(ws: &Workspace, target: &str) -> Option<PaneProcess> {
    live_pane_for_workspace(ws, target).and_then(|(pane, in_mode)| (!in_mode).then_some(pane))
}

/// The pane, and whether it's in copy mode. Only for finding its process: before sending keys, use `pane_ready_for_keys`.
/// None if the pane is missing, ambiguous or dead, or if tmux does not give a full answer.
#[cfg(test)]
pub(crate) fn live_pane(target: &str) -> Option<(PaneProcess, bool)> {
    let ExactPaneLookup::Found(pane) = resolve_exact_pane(target).ok()? else {
        return None;
    };
    (!pane.dead).then_some((PaneProcess::from_resolved(&pane, target), pane.in_mode))
}

pub(crate) fn live_pane_for_workspace(ws: &Workspace, target: &str) -> Option<(PaneProcess, bool)> {
    let ExactPaneLookup::Found(pane) = resolve_exact_pane_for_workspace(ws, target).ok()? else {
        return None;
    };
    (!pane.dead).then_some((PaneProcess::from_resolved(&pane, target), pane.in_mode))
}

/// Direct O(1) tmux check verifying the pinned `%pane_id` still matches its exact resolved
/// session/window/ownership tags AND is live with `pane_pid` (allowing copy mode, #145 I8/I12).
fn pane_matches_live_pid(pane: &PaneProcess) -> bool {
    if !is_tmux_pane_id(&pane.id) || pane.pid <= 0 {
        return false;
    }
    let fmt = format!(
        "#{{pane_dead}}{s}#{{pane_pid}}{s}#{{pane_id}}{s}#{{session_name}}{s}#{{window_name}}{s}#{{{PEERSWARM_TARGET_OPT}}}{s}#{{{PEERSWARM_MANAGED_OPT}}}",
        s = TMUX_FIELD_SEP
    );
    let Ok(out) = tmux_cmd(&["display-message", "-p", "-t", pane.id.as_str(), &fmt]) else {
        return false;
    };
    if !out.status.success() {
        return false;
    }
    let raw = String::from_utf8_lossy(&out.stdout);
    let line = raw.trim_end_matches(&['\r', '\n'][..]);
    let parts: Vec<&str> = line.split(TMUX_FIELD_SEP).collect();
    parts.len() == 7
        && parts[0] == "0"
        && parts[1].parse::<i64>().ok() == Some(pane.pid)
        && pane.identity.matches_observed(parts[2], parts[3], parts[4], parts[5], parts[6])
}

/// The pane's state and its visible screen, read by tmux in one call. None if
/// the pane is missing, dead, in copy mode, moved/renamed/retagged, or has another process.
pub(crate) fn screen_if_ready_for_keys(pane: &PaneProcess) -> Result<Option<String>> {
    look_if_ready(pane, &["-J"])
}

/// The same, with each screen row on its own line, as tmux counts them.
pub(crate) fn screen_rows_if_ready(pane: &PaneProcess) -> Result<Option<String>> {
    look_if_ready(pane, &[])
}

fn look_if_ready(pane: &PaneProcess, options: &[&str]) -> Result<Option<String>> {
    let fmt = format!(
        "#{{pane_in_mode}}{s}#{{pane_dead}}{s}#{{pane_pid}}{s}#{{pane_id}}{s}#{{session_name}}{s}#{{window_name}}{s}#{{{PEERSWARM_TARGET_OPT}}}{s}#{{{PEERSWARM_MANAGED_OPT}}}",
        s = TMUX_FIELD_SEP
    );
    let mut args = vec![
        "display-message",
        "-p",
        "-t",
        pane.id.as_str(),
        &fmt,
        ";",
        "capture-pane",
        "-e",
        "-p",
        "-t",
        pane.id.as_str(),
        "-S",
        "-0",
    ];
    args.extend(options);
    let out = tmux_cmd(&args)?;
    if !out.status.success() {
        return Ok(None);
    }
    let text = String::from_utf8_lossy(&out.stdout);
    let Some((state, screen)) = text.split_once('\n') else {
        return Ok(None);
    };
    let parts: Vec<&str> = state.trim_end_matches('\r').split(TMUX_FIELD_SEP).collect();
    let ok = parts.len() == 8
        && parts[0] == "0"
        && parts[1] == "0"
        && parts[2].parse::<i64>().ok() == Some(pane.pid)
        && pane
            .identity
            .matches_observed(parts[3], parts[4], parts[5], parts[6], parts[7]);
    Ok(ok.then(|| strip_ansi_without_dim_prompt_placeholder(screen)))
}

/// A pane's visible screen and some history above it. All of it comes from one tmux command with the pane's state.
pub(crate) struct PaneLook {
    pub screen: crate::situations::Screen,
    /// The history, then the same visible rows.
    pub with_history: String,
    /// The same, with rows that tmux itself wrapped joined up again.
    pub joined: String,
}

/// None if the pane is missing, dead, in copy mode, moved/renamed/retagged (#145 R4 I13), or has
/// another process, or if tmux's answer isn't complete.
pub(crate) fn look_with_history(pane: &PaneProcess, history: usize) -> Result<Option<PaneLook>> {
    let (id, start) = (pane.id.as_str(), format!("-{history}"));
    // Random, so no screen can have it. It can't start with "-", or tmux takes it as an option.
    let mark = format!("ps-{}", uuid::Uuid::new_v4().simple());
    let fmt = format!(
        "#{{pane_in_mode}}{s}#{{pane_dead}}{s}#{{pane_pid}}{s}#{{pane_id}}{s}#{{session_name}}{s}#{{window_name}}{s}#{{{PEERSWARM_TARGET_OPT}}}{s}#{{{PEERSWARM_MANAGED_OPT}}}{s}#{{pane_width}} #{{pane_height}} #{{cursor_x}} #{{cursor_y}}",
        s = TMUX_FIELD_SEP
    );
    let out = tmux_cmd(&[
        "display-message", "-p", "-t", id, &fmt,
        ";", "capture-pane", "-p", "-t", id, "-S", "0",
        ";", "display-message", "-p", "-t", id, &mark, ";", "capture-pane", "-p", "-t", id, "-S", &start,
        ";", "display-message", "-p", "-t", id, &mark, ";", "capture-pane", "-p", "-J", "-t", id, "-S", &start,
    ])?;
    if !out.status.success() { return Ok(None); }
    let text = strip_ansi(&String::from_utf8_lossy(&out.stdout));
    let Some((state, rest)) = text.split_once('\n') else { return Ok(None); };
    let fields: Vec<&str> = state.trim_end_matches('\r').split(TMUX_FIELD_SEP).collect();
    if fields.len() != 9
        || fields[0] != "0"
        || fields[1] != "0"
        || fields[2].parse::<i64>().ok() != Some(pane.pid)
        || !pane.identity.matches_observed(fields[3], fields[4], fields[5], fields[6], fields[7])
    {
        return Ok(None);
    }
    let size: Vec<u16> = fields[8].split(' ').filter_map(|n| n.parse().ok()).collect();
    let parts: Vec<&str> = rest.split(&format!("{mark}\n")).collect();
    let (&[cols, height, cursor_x, cursor_y], &[visible, with_history, joined]) = (&size[..], &parts[..]) else { return Ok(None); };
    let rows: Vec<String> = visible.lines().map(|l| l.trim_end_matches(' ').to_string()).collect();
    let screen = crate::situations::Screen { rows, cols, height, cursor_x, cursor_y, copy_mode: false };
    let trim = |s: &str| s.lines().map(|l| l.trim_end_matches(' ')).collect::<Vec<_>>().join("\n");
    let (with_history, joined) = (trim(with_history), trim(joined));
    let n = height as usize;
    // Not `lines()`: that drops a blank last row, and then no screen that ends with one would ever match.
    let same = screen.rows.len() == n && with_history.split('\n').rev().take(n).eq(screen.rows.iter().rev().map(String::as_str));
    Ok(same.then_some(PaneLook { screen, with_history, joined }))
}

/// Rows of agy's usage screen. tmux and Rust use the same text, so it has no
/// commas, braces or "#", which mean something else in a tmux format.
pub(crate) const AGY_USAGE_HEADING: &str = "^[^ ]+ Models & Quota$";
pub(crate) const AGY_USAGE_KEYS: &str = "^  [^ ]+ Scroll .* esc Close$";
pub(crate) const AGY_EMPTY_PROMPT: &str = "^ *(>|❯)( |\u{a0})*$"; // anything else there is a draft
/// Text in agy's status row while it works, in any case. The real row starts
/// with it. Chat can quote it above the usage screen, but is indented. So it
/// counts only at the start of a row, or anywhere below the heading.
const AGY_WORK: &str = "esc(ape)? to (cancel|interrupt)|ctrl.c to interrupt";
/// The other signs in `row_shows_work`, for tmux. Rows like these, and common
/// spinners, refuse Escape anywhere, so nothing above can hide one.
const AGY_WORK_ROW: &str = "^ *(⣾|⣽|⣻|⢿|⡿|⣟|⣯|⣷|● *Agent[(]|● [[][0-9:]+[]].*running$)";
/// These count only if their first place on the screen is below the heading.
const AGY_WORK_BELOW: &str = "[1-9][0-9]* queued|edit queued messages|↓ to manage|[1-9][0-9]* commands? still running|^ *(✶|•|●|◯)+ *(Working|Thinking|Considering|Running|Waiting|Generating)";

/// A row that starts with AGY_WORK, the same as tmux checks it.
pub(crate) fn agy_status_row_shows_work(row: &str) -> bool {
    static WORK: OnceLock<Regex> = OnceLock::new();
    WORK.get_or_init(|| Regex::new(&format!("(?i)^({AGY_WORK})")).unwrap()).is_match(row)
}

/// What happened to agy's one Escape. Only `Sent` pressed a key.
#[derive(Debug, PartialEq)]
pub(crate) enum AgyEscape { Sent, Moved, Working }

/// Sends one Escape to agy's usage screen. The caller has just checked the
/// whole screen. tmux checks these again and sends the key in one command: the
/// same live pane and process, not in copy mode, and the heading, the key row
/// and the empty prompt on exactly the same rows (from 1; 0 is no such row).
/// tmux finds only the first such row, so each must be the only one. So if the
/// screen closes or moves, or its prompt gets a draft, nothing is sent. Escape
/// can cancel agy's work (TJ, item #141), so no row can start with AGY_WORK
/// or match AGY_WORK_ROW, and the first place of AGY_WORK or AGY_WORK_BELOW
/// must not be at or below the heading. Quoted chat above can hide a later one
/// from that last check only.
///
/// What is left: the rest of the screen can change after the caller's look,
/// and agy can start to work or change before it reads the key. `Working` and
/// `Moved` sent nothing. On an error it is not known, so never send another.
pub(crate) fn close_agy_usage_screen(pane: &PaneProcess, heading: usize, keys: usize, prompt: usize) -> Result<AgyEscape> {
    close_agy_usage_screen_with_guard(pane, &[], heading, keys, prompt)
}

/// Same as `close_agy_usage_screen`, plus caller-supplied tmux format conditions (such as expected
/// session, window, and ownership tags from `terminal.rs`, #145 I3) evaluated atomically inside
/// the SAME `if-shell -F` command that sends Escape.
pub(crate) fn close_agy_usage_screen_with_guard(
    pane: &PaneProcess,
    extra_conditions: &[String],
    heading: usize,
    keys: usize,
    prompt: usize,
) -> Result<AgyEscape> {
    let no_work = format!("#{{&&:#{{==:#{{C/ri:^({AGY_WORK})}},0}},#{{e|<:#{{C/ri:{AGY_WORK}|{AGY_WORK_BELOW}}},{heading}}}}}");
    let no_work = format!("#{{&&:#{{==:#{{C/ri:{AGY_WORK_ROW}}},0}},{no_work}}}");
    let refused = format!("display-message -p -t {} 'idle {no_work}'", pane.id);
    let mut conds: Vec<String> = Vec::with_capacity(extra_conditions.len() + 4);
    conds.extend(extra_conditions.iter().cloned());
    conds.push(no_work);
    conds.push(format!("#{{==:#{{C/r:{AGY_USAGE_HEADING}}},{heading}}}"));
    conds.push(format!("#{{==:#{{C/r:{AGY_USAGE_KEYS}}},{keys}}}"));
    conds.push(format!("#{{==:#{{C/r:{AGY_EMPTY_PROMPT}}},{prompt}}}"));
    let said = send_escape_if(pane, &conds, &refused)?;
    Ok(match said.as_str() { "sent" => AgyEscape::Sent, "idle 1" => AgyEscape::Moved, _ => AgyEscape::Working })
}

/// Sends one Escape, and only while `cli`'s usage screen is still open in this
/// same pane and process: its heading is shown, no empty prompt line is shown
/// (one is there whenever the screen is closed, even while the CLI works), and
/// the pane is alive and not in copy mode. tmux checks its copy of the screen
/// and sends the key in one command, so no other tmux command can come between
/// them. The CLI can still change state before it reads the key. Returns false
/// if nothing was sent. On an error it is not known, so never try again. tmux
/// gives no error for a pane that is gone: then the process ID does not match.
pub(crate) fn send_escape_to_usage_screen(cli: &str, pane: &PaneProcess) -> Result<bool> {
    // Fixed text inside a tmux format: no commas, braces or "#". Claude's empty
    // prompt is "❯" and a non-breaking space, which tmux does not trim.
    // Codex v0.174.0+ opens `/status` as an interactive tabbed modal (`>_ Session status` ...
    // `←/→ tabs ... esc close`) while historical `› <user turn>` lines can remain above it in
    // scrollback; refuse Escape if its empty/placeholder prompt or an active work footer is visible.
    let conds: Vec<String> = match cli {
        "claude" => vec![
            "#{C/r:Settings.*Status.*Usage}".into(),
            "#{==:#{C/r:^ *❯[^[:alnum:]]*(Try \".*)?$},0}".into(),
        ],
        "codex" => vec![
            "#{C/r:^ *>_ Session status}".into(),
            "#{C/r:tabs .*esc close$}".into(),
            "#{==:#{C/r:^ *›[ \u{a0}]*(Ask Codex to do anything)?[ \u{a0}]*$},0}".into(),
            "#{==:#{C/ri:esc to interrupt[)]$|← for agents .*esc to interrupt},0}".into(),
        ],
        _ => bail!("{cli} has no usage screen to close"),
    };
    Ok(send_escape_if(pane, &conds, "display-message -p refused")? == "sent")
}

/// One tmux command checks the pane, its resolved session/window/ownership tags (#145 R4 I4/I7),
/// the process, and `screen`, and sends Escape, or runs `refused` instead.
fn send_escape_if(pane: &PaneProcess, screen: &[String], refused: &str) -> Result<String> {
    let Some(base_conds) = pane.live_format_conditions(true) else {
        return Ok("refused".to_string());
    };
    let open = base_conds
        .into_iter()
        .chain(screen.iter().cloned())
        .reduce(|a, b| format!("#{{&&:{a},{b}}}"))
        .expect("conditions");
    let out = tmux_cmd(&[
        "if-shell",
        "-F",
        "-t",
        &pane.id,
        &open,
        &format!("send-keys -t {} Escape ; display-message -p sent", pane.id),
        refused,
    ])?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        if tmux_target_gone_stderr(&stderr) {
            return Ok("refused".into());
        }
        bail!("tmux could not check the usage screen: {}", stderr.trim());
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

/// Atomically check pinned `%pane_id`, `pane_pid`, session/window, ownership tags (and optionally
/// `pane_in_mode == 0`) inside tmux in the SAME `if-shell -F` command as sending literal bytes
/// (`-H <hex>`) (#145 R4 I7/I12/I14).
fn send_literal_guarded(
    pane: &PaneProcess,
    require_not_in_mode: bool,
    text: &str,
    label: &str,
) -> Result<bool> {
    let Some(conds) = pane.live_format_conditions(require_not_in_mode) else {
        return Ok(false);
    };
    let then_cmd = if text.is_empty() {
        "display-message -p __PS_NOOP__".to_string()
    } else {
        let hex: Vec<String> = text.as_bytes().iter().map(|b| format!("{b:02x}")).collect();
        format!("send-keys -t {} -H {}", pane.id, hex.join(" "))
    };
    tmux_if_guarded(&pane.id, conds, &then_cmd, false, label)
}

/// Atomically check pinned `%pane_id`, `pane_pid`, session/window, ownership tags (and optionally
/// `pane_in_mode == 0`) inside tmux in the SAME `if-shell -F` command as `send-keys <key>`
/// (#145 R4 I6/I7/I12/I14).
fn send_key_guarded(
    pane: &PaneProcess,
    require_not_in_mode: bool,
    key: &str,
    label: &str,
) -> Result<bool> {
    let Some(conds) = pane.live_format_conditions(require_not_in_mode) else {
        return Ok(false);
    };
    let then_cmd = format!("send-keys -t {} {}", pane.id, tmux_cmd_quote(key));
    tmux_if_guarded(&pane.id, conds, &then_cmd, false, label)
}

pub fn send_tmux_key(target: &str, key: &str) -> Result<()> {
    let pane = require_exact_pane(target)?;
    let proc_ref = PaneProcess::from_resolved(&pane, target);
    if !send_key_guarded(&proc_ref, false, key, target)? {
        bail!("tmux send-keys {key} refused for {target} ({}): pane or process changed", pane.pane_id);
    }
    Ok(())
}

/// Health's diagnostic for codex showing a subagent and no prompt.
const CODEX_SUBAGENT_VIEW: &str = "viewing subagent (direct input disabled)";

/// For normal nudges: codex's subagent view is open, and no prompt shows. A
/// prompt, even with a draft, means that its chat only quotes that view. The
/// keys that leave the view could change a draft, so this checks every row.
fn codex_subagent_view_proven(pane: &PaneProcess) -> bool {
    matches!(screen_if_ready_for_keys(pane), Ok(Some(screen))
        if classify_screen("codex", &screen).1.as_deref() == Some(CODEX_SUBAGENT_VIEW)
            && !screen.lines().any(|l| cli_prompt_line("codex", l)))
}

/// Detect whether a Codex TUI pane is currently focused inside a child sub-agent view
/// where direct input is disabled (`This sub-agent is controlled by its parent. Direct input is disabled.`).
pub fn is_codex_subagent_view(raw_screen: &str) -> bool {
    let cleaned = strip_ansi(raw_screen);
    let lines: Vec<&str> = cleaned
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .collect();
    let tail = lines[lines.len().saturating_sub(20)..].join("\n");
    tail.contains("This sub-agent is controlled by its parent")
        || tail.contains("Direct input is disabled")
}

/// If a Codex pane is currently viewing a read-only child sub-agent, step back to `Main`
/// via Alt+arrow agent-switching keys before sending a prompt/nudge.
/// Returns `true` if the pane is now on an interactive prompt (not a disabled sub-agent view).
pub fn ensure_codex_main_view(target: &str) -> bool {
    let Ok(pane) = require_exact_pane(target) else {
        return false;
    };
    if pane.dead {
        return false;
    }
    let proc_ref = PaneProcess::from_resolved(&pane, target);
    ensure_codex_main_view_for_pane(&proc_ref, target, false)
}

/// Navigate a caller-pinned `PaneProcess` out of Codex's read-only subagent view (#145 R4 I6/I12).
/// Uses the caller's exact resolved pane/PID/identity — never re-resolves or picks up a new PID.
pub(crate) fn ensure_codex_main_view_for_pane(
    pane: &PaneProcess,
    target_label: &str,
    require_not_in_mode: bool,
) -> bool {
    leave_codex_subagent_view_for_pane(pane, target_label, require_not_in_mode, || {
        pane_matches_live_pid(pane)
    })
}

/// `pane` MUST already be a verified exact `PaneProcess` with resolved identity. `may_press` is
/// checked just before each key, AND each actual Alt+arrow is atomically guarded inside tmux by
/// `send_key_guarded` (#145 R4 I6/I12).
fn leave_codex_subagent_view_for_pane(
    pane: &PaneProcess,
    target_label: &str,
    require_not_in_mode: bool,
    may_press: impl Fn() -> bool,
) -> bool {
    let Ok(mut screen) = capture_pane_for_pane(pane, 35) else {
        return false;
    };
    if !is_codex_subagent_view(&screen) {
        return true;
    }

    // Try Codex's agent-navigation keys (`M-Left`, `M-Up`, `M-Down`). Only keep stepping with a
    // key that actually changes the screen, stopping as soon as direct input is re-enabled.
    let keys = ["M-Left", "M-Up", "M-Down"];
    let mut key_idx = 0usize;
    for _ in 0..12 {
        if key_idx >= keys.len() {
            break;
        }
        let key = keys[key_idx];
        if !may_press() {
            return false;
        }
        match send_key_guarded(pane, require_not_in_mode, key, target_label) {
            Ok(true) => {}
            Ok(false) => return false,
            Err(_) => {
                key_idx += 1;
                continue;
            }
        }
        thread::sleep(Duration::from_millis(180));
        let Ok(next) = capture_pane_for_pane(pane, 35) else {
            return false;
        };
        if !is_codex_subagent_view(&next) {
            return true;
        }
        if next == screen {
            key_idx += 1;
        }
        screen = next;
    }
    false
}

/// Per-key safety guard for `type_line_in_pane` (#145 I8/I12, #149): keeps `force`'s screen-policy
/// override strictly separate from the live `%pane_id` + `pane_pid` + container/ownership guard.
#[derive(Clone, Copy)]
enum TypeGuard<'a> {
    /// Enforces live `%pane_id` + `pane_pid` + session/window/ownership tags atomically in tmux
    /// before literal text, Enter, and retry Enter (optionally also checking `pane_in_mode == 0`).
    PaneIdentityOnly { pane: &'a PaneProcess, require_not_in_mode: bool },
    /// Normal nudge: full screen-safety check (`screen_if_ready_for_keys`) plus atomic tmux guard.
    NormalNudge { cli: &'a str, pane: &'a PaneProcess },
}

impl<'a> TypeGuard<'a> {
    fn pane(&self) -> &'a PaneProcess {
        match self {
            Self::PaneIdentityOnly { pane, .. } | Self::NormalNudge { pane, .. } => pane,
        }
    }
    fn require_not_in_mode(&self) -> bool {
        match self {
            Self::PaneIdentityOnly { require_not_in_mode, .. } => *require_not_in_mode,
            Self::NormalNudge { .. } => true,
        }
    }
}

/// Types `text` and Enter into a resolved pane with atomic tmux-side identity & live-PID guard.
pub fn send_tmux_line(target: &str, text: &str) -> Result<()> {
    let pane = require_exact_pane(target)?;
    let proc_ref = PaneProcess::from_resolved(&pane, target);
    if type_line_in_pane(
        target,
        text,
        false,
        TypeGuard::PaneIdentityOnly {
            pane: &proc_ref,
            require_not_in_mode: false,
        },
    )?
    .is_some()
    {
        bail!("tmux send_tmux_line refused for {target} ({}): pane or process changed", pane.pane_id);
    }
    Ok(())
}

/// Types `text` and Enter into a caller-pinned `PaneProcess` with atomic tmux-side guard on every
/// keystroke (used by usage probes and budget refreshes, #145 R4 I7). Returns `Ok(true)` if both
/// text and Enter were delivered to the pinned pane/process, `Ok(false)` if refused due to pane/process change.
#[cfg(test)]
pub(crate) fn send_tmux_line_guarded(
    pane: &PaneProcess,
    target_label: &str,
    text: &str,
    require_not_in_mode: bool,
) -> Result<bool> {
    let refused = type_line_in_pane(
        target_label,
        text,
        false,
        TypeGuard::PaneIdentityOnly {
            pane,
            require_not_in_mode,
        },
    )?;
    Ok(refused.is_none())
}

/// Distinguishes an explicit refusal before text from a partially sent line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum UsageLineOutcome {
    Sent,
    NoText,
    Incomplete,
}

fn prompt_line_matches_usage_command(cli: &str, line: &str, text: &str) -> bool {
    if !cli_prompt_line(cli, line) {
        return false;
    }
    let mut chars = line.trim_start().chars();
    chars.next();
    chars.as_str().trim() == text
}

/// Confirm the exact usage command is still at the recognized prompt, not
/// an approval/question or unrelated UI content. Pure screen predicate.
fn usage_command_at_prompt(cli: &str, screen: &str, text: &str) -> bool {
    if approval_or_question_shown(screen) {
        return false;
    }
    let tail: Vec<&str> = screen
        .lines()
        .filter(|line| !line.trim().is_empty())
        .rev()
        .take(20)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect();
    if cli == "agy" {
        // agy renders its slash-command autocomplete dropdown BELOW the prompt box, and the
        // highlighted menu row also starts with `>` (e.g. `> /usage  View model quota usage`).
        // Match the boxed prompt line framed immediately between horizontal rules so the dropdown
        // never masks `> /usage`, falling back to the last prompt line only when no boxed prompt
        // is drawn (e.g. minimal fake CLIs in tests).
        if let Some(boxed_prompt) = (1..tail.len().saturating_sub(1)).rev().find(|&i| {
            cli_prompt_line("agy", tail[i])
                && is_box_rule_line(tail[i - 1])
                && is_box_rule_line(tail[i + 1])
        }) {
            return prompt_line_matches_usage_command(cli, tail[boxed_prompt], text);
        }
    }
    tail.iter()
        .rev()
        .find(|line| cli_prompt_line(cli, line))
        .is_some_and(|line| prompt_line_matches_usage_command(cli, line, text))
}

pub(crate) fn send_usage_line_guarded(
    pane: &PaneProcess,
    target_label: &str,
    cli: &str,
    text: &str,
    before: &str,
    must_be_idle: bool,
) -> Result<UsageLineOutcome> {
    let Some(current) = screen_if_ready_for_keys(pane)? else {
        return Ok(UsageLineOutcome::NoText);
    };
    let same_prompt = if must_be_idle {
        let expected = usage_read_screen(cli, before);
        expected.is_some() && usage_read_screen(cli, &current) == expected
    } else {
        current == before
    };
    if !same_prompt || approval_or_question_shown(&current) {
        return Ok(UsageLineOutcome::NoText);
    }
    if !send_literal_guarded(pane, true, text, target_label)? {
        return Ok(UsageLineOutcome::NoText);
    }
    thread::sleep(Duration::from_millis((250 + text.len() as u64).min(900)));
    let mut ready = false;
    for attempt in 0..5 {
        if attempt > 0 {
            thread::sleep(Duration::from_millis(200));
        }
        let Some(screen) = screen_if_ready_for_keys(pane)? else {
            return Ok(UsageLineOutcome::Incomplete);
        };
        if approval_or_question_shown(&screen) {
            return Ok(UsageLineOutcome::Incomplete);
        }
        if usage_command_at_prompt(cli, &screen, text) {
            ready = true;
            break;
        }
    }
    if !ready {
        return Ok(UsageLineOutcome::Incomplete);
    }
    // Identity is atomically guarded by tmux; screen readiness is a separate
    // observation and cannot promise that vendor UI never changes afterward.
    Ok(if send_key_guarded(pane, true, "Enter", target_label)? {
        UsageLineOutcome::Sent
    } else {
        UsageLineOutcome::Incomplete
    })
}


const NUDGE_REFUSED: &str = "the peer's screen changed or isn't safe to type into, so nothing was typed";
const PANE_CHANGED_BEFORE_TEXT: &str = "peer tmux pane changed before nudge could be sent";

/// Enter wasn't pressed, so these nudges don't count as sent. Nothing is retyped or cleared.
const NO_ENTER: &str = "an approval or question opened, or the pane changed, after the text was typed. Enter was not pressed, so the nudge was not sent. Check the whole screen first.";
const NO_SECOND_ENTER: &str = "an approval or question opened, or the pane changed, after Enter. The text may not be sent, and Enter was not pressed again. Check the whole screen first.";
const AGY_USAGE_NO_ENTER: &str = "agy's usage screen opened after the text was typed, so Enter was not pressed. Close the screen and check the text.";
const AGY_USAGE_NO_SECOND_ENTER: &str = "agy's usage screen opened and the text may not be sent, so Enter was not pressed again. Close the screen and check the text.";

/// Guarded startup/recovery line sender pinned to the exact spawned `PaneProcess` + `start_ticks`
/// (#145 R4 I14). For agy on launch/restart (`avoid_agy_usage = true`), also checks agy's usage
/// screen before text and Enters. Never sends unguarded keys (`TypeGuard::None` removed).
pub(crate) fn send_tmux_line_outside_usage_screen_guarded(
    cli: &str,
    pane: &PaneProcess,
    start_ticks: i64,
    target_label: &str,
    text: &str,
) -> Result<Option<&'static str>> {
    if !is_process_alive(pane.pid, start_ticks) {
        return Ok(Some(PANE_CHANGED_BEFORE_TEXT));
    }
    type_line_in_pane(
        target_label,
        text,
        cli == "agy",
        TypeGuard::PaneIdentityOnly {
            pane,
            require_not_in_mode: false,
        },
    )
}

/// Same as `send_tmux_line_outside_usage_screen_guarded` without the agy usage-screen check
/// (for crash recovery, where a resumed agy can quote the usage screen before its prompt box draws,
/// while still enforcing the exact spawned `PaneProcess`, `start_ticks`, and atomic tmux guard, #145 R4 I14).
fn send_tmux_line_recovery_guarded(
    pane: &PaneProcess,
    start_ticks: i64,
    target_label: &str,
    text: &str,
) -> Result<Option<&'static str>> {
    if !is_process_alive(pane.pid, start_ticks) {
        return Ok(Some(PANE_CHANGED_BEFORE_TEXT));
    }
    type_line_in_pane(
        target_label,
        text,
        false,
        TypeGuard::PaneIdentityOnly {
            pane,
            require_not_in_mode: false,
        },
    )
}

/// `guard` carries a verified exact `PaneProcess` (resolved BEFORE any check so nothing — including
/// another `require_exact_pane` — can come between a check and its key) and enforces:
/// - `TypeGuard::NormalNudge`: atomic `screen_if_ready_for_keys` (pane ID + PID + container/tags +
///   not copy mode + screen safety) AND atomic tmux `if-shell -F` guard on literal text, first Enter,
///   and retry Enter (#145 R4 I12).
/// - `TypeGuard::PaneIdentityOnly`: atomic tmux `if-shell -F` guard on `%pane_id` + `pane_pid` +
///   session/window/ownership tags on literal text, first Enter, and retry Enter (#145 I8/I12/I14).
fn type_line_in_pane(
    target_label: &str,
    text: &str,
    avoid_agy_usage: bool,
    guard: TypeGuard<'_>,
) -> Result<Option<&'static str>> {
    let pane = guard.pane();
    if !is_tmux_pane_id(&pane.id) {
        bail!("invalid tmux pane id '{}'", pane.id);
    }
    let require_not_in_mode = guard.require_not_in_mode();
    let usage_open = || {
        avoid_agy_usage
            && capture_pane_for_pane(pane, 0)
                .is_ok_and(|s| agy_usage_screen_may_be_open(&s))
    };
    if usage_open() {
        return Ok(Some("agy's usage screen is open, so nothing was typed. Close it first."));
    }
    // Scale settle delay with text length so Ratatui/Ink TUIs (especially Codex on long prompts)
    // finish flushing the pasted buffer before Enter arrives instead of swallowing Enter.
    let single_line = text.replace('\r', "").replace('\n', " ");
    let enter_refused = || match guard {
        TypeGuard::NormalNudge { cli: "agy" | "claude" | "codex", pane } => {
            !matches!(screen_if_ready_for_keys(pane), Ok(Some(screen)) if !approval_or_question_shown(&screen))
        }
        TypeGuard::NormalNudge { pane, .. } | TypeGuard::PaneIdentityOnly { pane, .. } => {
            !pane_matches_live_pid(pane)
        }
    };
    match guard {
        TypeGuard::NormalNudge { cli, pane } => match screen_if_ready_for_keys(pane) {
            Ok(Some(screen)) if !nudge_text_refused(cli, &screen) => {}
            _ => return Ok(Some(NUDGE_REFUSED)),
        },
        TypeGuard::PaneIdentityOnly { pane, .. } => {
            if !pane_matches_live_pid(pane) {
                return Ok(Some(PANE_CHANGED_BEFORE_TEXT));
            }
        }
    }
    if !send_literal_guarded(pane, require_not_in_mode, &single_line, target_label)? {
        let reason = match guard {
            TypeGuard::NormalNudge { .. } => NUDGE_REFUSED,
            TypeGuard::PaneIdentityOnly { .. } => PANE_CHANGED_BEFORE_TEXT,
        };
        return Ok(Some(reason));
    }
    let settle_ms = (250 + single_line.len() as u64).min(900);
    thread::sleep(Duration::from_millis(settle_ms));
    if usage_open() {
        return Ok(Some(AGY_USAGE_NO_ENTER));
    }
    if enter_refused() {
        return Ok(Some(NO_ENTER));
    }
    if !send_key_guarded(pane, require_not_in_mode, "Enter", target_label)? {
        return Ok(Some(NO_ENTER));
    }
    // Verify submission: if a non-trivial prompt is still visibly sitting unsubmitted at the
    // prompt marker after settling, send one retry Enter (prevents stuck prompts on bursty TUIs).
    // Check both the leading prefix and (for long wrapped prompts) the trailing suffix so even
    // multi-line wrapping or a clipped leading fragment is still caught.
    let trimmed = single_line.trim();
    if trimmed.len() >= 8 {
        let head_probe: String = trimmed.chars().take(24).collect();
        let tail_probe: Option<String> = (trimmed.chars().count() >= 40).then(|| {
            let tail: Vec<char> = trimmed.chars().rev().take(24).collect();
            tail.into_iter().rev().collect()
        });
        let retry_wait_ms = if trimmed.len() >= 120 { 500 } else { 350 };
        thread::sleep(Duration::from_millis(retry_wait_ms));
        // The visible screen only: scrollback holds earlier frames, and a TUI that clears the
        // screen to redraw (tmux `scroll-on-clear`) leaves the typed-but-unsent frame there.
        if let Ok(screen) = capture_pane_for_pane(pane, 0) {
            let still_unsent = active_prompt_still_holds(&screen, &head_probe)
                || tail_probe
                    .as_deref()
                    .is_some_and(|tp| active_prompt_still_holds(&screen, tp));
            if still_unsent {
                if usage_open() {
                    return Ok(Some(AGY_USAGE_NO_SECOND_ENTER));
                }
                if enter_refused() {
                    return Ok(Some(NO_SECOND_ENTER));
                }
                if !send_key_guarded(pane, require_not_in_mode, "Enter", target_label)? {
                    return Ok(Some(NO_SECOND_ENTER));
                }
            }
        }
    }
    Ok(None)
}

/// True if the active prompt — the lowest prompt block among the last 22 non-empty lines,
/// including any immediately contiguous wrapped continuation lines inside the same prompt box —
/// still holds `probe`. Only that active prompt block counts: a submitted prompt echoed higher up
/// in the chat is not unsent text, and must not get a second Enter.
/// While a question or approval shows, its choices can carry the same marks (`❯ 1. Yes`), so
/// the input prompt can't be told apart: any prompt line holding `probe` counts, and the check
/// just before the second Enter refuses it.
fn active_prompt_still_holds(screen: &str, probe: &str) -> bool {
    let is_prompt_mark = |t: &str| t.starts_with(['›', '❯']) || t.starts_with("> ") || t == ">";
    if approval_or_question_shown(screen) {
        return screen
            .lines()
            .rev()
            .filter(|l| !l.trim().is_empty())
            .take(22)
            .map(str::trim_start)
            .filter(|t| is_prompt_mark(t))
            .any(|t| t.contains(probe));
    }
    let raw_lines: Vec<&str> = screen.lines().collect();
    let mut non_empty_seen = 0usize;
    let mut lowest_prompt_idx = None;
    for (idx, line) in raw_lines.iter().enumerate().rev() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        non_empty_seen += 1;
        if non_empty_seen > 22 {
            break;
        }
        if is_prompt_mark(line.trim_start()) {
            lowest_prompt_idx = Some(idx);
            break;
        }
    }
    let Some(start) = lowest_prompt_idx else {
        return false;
    };
    let mut block = Vec::new();
    block.push(raw_lines[start].trim());
    for line in &raw_lines[start + 1..] {
        let t = line.trim();
        if t.is_empty()
            || is_box_rule_line(t)
            || is_prompt_mark(line.trim_start())
            || t.contains("Context ")
            || t.contains("bypass permissions")
            || t.contains("accept edits on")
            || t.contains("plan mode on")
            || t.contains("? for shortcuts")
            || t.contains("← for agents")
            || t.contains("esc to interrupt")
            || t.contains("esc to cancel")
        {
            break;
        }
        block.push(t);
    }
    let joined = block.join(" ");
    joined.contains(probe) || block.concat().contains(probe)
}

/// True if agy's usage screen is open, or may be. The real one, at 80x50:
///   ──────── / > / ──────── / └ Models & Quota / Account, groups, credits /
///   ↑/↓ Scroll · pgup/pgdown Page · ctrl+end Bottom · ctrl+home Top · esc Close
///   then a status row, which sometimes shows neither of agy's footers
/// No single row is known to always show: it can be scrolled, cut off or
/// loading. So any one of these counts:
/// - the heading;
/// - "esc Close" or two or more of its other keys, as whole parts of a key row;
/// - a row from its groups or credits, by its whole form, not one word;
/// - a "Loading..." row.
/// Position keeps quoted text from counting. agy's prompt box stays above this
/// screen, but below all of its chat. So only what is below the last box
/// counts. A box needs a rule on both sides, so a "> quote" is not one, and a
/// draft is inside it. If no box shows, this cannot tell, so any row counts.
/// This refuses until the box shows again. It needs no footer, and looks at
/// every row, not only the last 12. Other screens with "esc Close" also count.
pub(crate) fn agy_usage_screen_may_be_open(screen: &str) -> bool {
    static FORMS: OnceLock<[Regex; 4]> = OnceLock::new();
    let [rule, heading, body, loading] = FORMS.get_or_init(|| [
        r"^─{8,}$",
        r"^(?:└ ?)?Models & Quota$",
        concat!(
            r"^(?:GEMINI MODELS|CLAUDE AND GPT MODELS|MODEL CREDITS|(?:Weekly|Five Hour) Limit Remaining|Quota available",
            r"|\[[█░]{10,}\] \d{1,3}(?:\.\d+)?%|Refreshes in \d+[dhm].*|Models within this group: .+",
            r"|Disabled: You have hit your weekly limit.*|AI Credit Overages: .+|Available AI Credits: .+",
            r"|│Within each group, models share a weekly limit.*)$"),
        r"^(?:[⠁-⣿] *)?Loading(?:\.\.\.|…)$",
    ].map(|r| Regex::new(r).unwrap()));
    const KEYS: [&str; 4] = ["↑/↓ Scroll", "pgup/pgdown Page", "ctrl+end Bottom", "ctrl+home Top"];
    let cleaned = strip_ansi(screen);
    let lines: Vec<&str> = cleaned.lines().map(str::trim).filter(|l| !l.is_empty()).collect();
    let below_box = (1..lines.len()).rev()
        .filter(|&i| cli_prompt_line("agy", lines[i]) && rule.is_match(lines[i - 1]))
        .find_map(|i| lines[i + 1..].iter().position(|l| rule.is_match(l)).map(|n| i + n + 2));
    lines[below_box.unwrap_or(0)..].iter().any(|line| {
        let parts: Vec<&str> = line.split('·').map(str::trim).collect();
        heading.is_match(line) || body.is_match(line) || loading.is_match(line)
            || parts.contains(&"esc Close") || KEYS.iter().filter(|k| parts.contains(*k)).count() >= 2
    })
}

pub fn strip_ansi(input: &str) -> String {
    static ANSI_RE: OnceLock<Regex> = OnceLock::new();
    let re = ANSI_RE.get_or_init(|| {
        Regex::new(r"\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)|\x1b\[[0-?]*[ -/]*[@-~]|\x1b[@-_]")
            .expect("valid ANSI regex")
    });
    re.replace_all(input, "").replace('\r', "").replace('\0', "")
}

/// Update ECMA-48 SGR `dim` (faint, code `2`) state from the parameter bytes of a CSI `...m` sequence.
/// Properly skips extended color sub-parameters (`38;5;n`, `38;2;r;g;b`, `48;5;n`, `48;2;r;g;b`,
/// `58;5;n`, `58;2;r;g;b`) so an RGB mode selector `2` is never mistaken for SGR 2 (dim).
fn apply_sgr_placeholder_style(dim: &mut bool, italic: &mut bool, params: &str) {
    if params.is_empty() {
        *dim = false;
        *italic = false;
        return;
    }
    let parts: Vec<&str> = params.split(';').collect();
    let mut i = 0;
    while i < parts.len() {
        let token = parts[i];
        let has_colon = token.contains(':');
        let primary = token.split(':').next().unwrap_or("");
        if primary.is_empty() {
            *dim = false;
            *italic = false;
            i += 1;
            continue;
        }
        let Ok(code) = primary.parse::<u16>() else {
            i += 1;
            continue;
        };
        if !has_colon && matches!(code, 38 | 48 | 58) {
            match parts.get(i + 1).and_then(|s| s.parse::<u16>().ok()) {
                Some(5) => {
                    i += 3;
                    continue;
                }
                Some(2) => {
                    i += 5;
                    continue;
                }
                _ => {}
            }
        }
        match code {
            0 => {
                *dim = false;
                *italic = false;
            }
            22 => *dim = false,
            2 => *dim = true,
            23 => *italic = false,
            3 => *italic = true,
            _ => {}
        }
        i += 1;
    }
}

/// If `raw_line` is a `❯` / `›` prompt line (or Grok's boxed `│ ❯ ... │` prompt line) whose
/// entire visible text after the prompt sigil and separating whitespace is rendered as a ghost
/// suggestion — ANSI SGR 2 (dim/faint) on Claude/Codex, or SGR 2/3 (dim/italic) inside Grok's
/// prompt box — return the empty prompt line. Any real non-ghost character (user draft, partial
/// input + ghost suffix, typed `/usage`, approval option, or plain text without ANSI) returns `None`.
fn strip_dim_prompt_placeholder_line(raw_line: &str) -> Option<String> {
    let bytes = raw_line.as_bytes();
    let mut i = 0;
    let mut dim = false;
    let mut italic = false;
    let mut visible: Vec<(char, bool, bool)> = Vec::new();
    while i < bytes.len() {
        match bytes[i] {
            b'\r' | b'\0' => {
                i += 1;
            }
            0x1b => {
                if i + 1 < bytes.len() && bytes[i + 1] == b']' {
                    let mut j = i + 2;
                    let mut closed = false;
                    while j < bytes.len() {
                        if bytes[j] == 0x07 {
                            j += 1;
                            closed = true;
                            break;
                        }
                        if bytes[j] == 0x1b && j + 1 < bytes.len() && bytes[j + 1] == b'\\' {
                            j += 2;
                            closed = true;
                            break;
                        }
                        if bytes[j] == 0x1b {
                            break;
                        }
                        j += 1;
                    }
                    if closed {
                        i = j;
                        continue;
                    }
                } else if i + 1 < bytes.len() && bytes[i + 1] == b'[' {
                    let param_start = i + 2;
                    let mut j = param_start;
                    while j < bytes.len() && (0x30..=0x3f).contains(&bytes[j]) {
                        j += 1;
                    }
                    let param_end = j;
                    while j < bytes.len() && (0x20..=0x2f).contains(&bytes[j]) {
                        j += 1;
                    }
                    let inter_end = j;
                    if j < bytes.len() && (0x40..=0x7e).contains(&bytes[j]) {
                        let final_byte = bytes[j];
                        if final_byte == b'm' && param_end == inter_end {
                            if let Ok(params) = std::str::from_utf8(&bytes[param_start..param_end]) {
                                if params.bytes().all(|b| b.is_ascii_digit() || b == b';' || b == b':') {
                                    apply_sgr_placeholder_style(&mut dim, &mut italic, params);
                                }
                            }
                        }
                        i = j + 1;
                        continue;
                    }
                } else if i + 1 < bytes.len() && (0x40..=0x5f).contains(&bytes[i + 1]) {
                    i += 2;
                    continue;
                }
                visible.push(('\x1b', dim, italic));
                i += 1;
            }
            _ => {
                let ch = raw_line[i..].chars().next()?;
                visible.push((ch, dim, italic));
                i += ch.len_utf8();
            }
        }
    }

    let first_idx = visible.iter().position(|(c, _, _)| !c.is_whitespace())?;
    let first_ch = visible[first_idx].0;

    // Grok 2.x boxed prompt: `  │ ❯ \x1b[3m\x1b[38;2;88;88;88m<suggestion>\x1b[0m │`
    if first_ch == '│' {
        let last_idx = visible.iter().rposition(|(c, _, _)| !c.is_whitespace())?;
        if last_idx <= first_idx || visible[last_idx].0 != '│' {
            return None;
        }
        let inner = &visible[first_idx + 1..last_idx];
        let sigil_rel = inner.iter().position(|(c, _, _)| !c.is_whitespace())?;
        if inner[sigil_rel].0 != '❯' {
            return None;
        }
        let rest = &inner[sigil_rel + 1..];
        if !rest.first().is_some_and(|(c, _, _)| c.is_whitespace()) {
            return None;
        }
        let mut saw_non_ws = false;
        for &(ch, is_dim, is_italic) in rest {
            if !ch.is_whitespace() {
                if !(is_dim || is_italic) {
                    return None;
                }
                saw_non_ws = true;
            }
        }
        if !saw_non_ws {
            return None;
        }
        let mut out = String::new();
        for &(ch, _, _) in &visible[..=first_idx + 1 + sigil_rel] {
            out.push(ch);
        }
        out.push_str(" │");
        return Some(out);
    }

    if !matches!(first_ch, '❯' | '›') {
        return None;
    }
    let rest = &visible[first_idx + 1..];
    if !rest.first().is_some_and(|(c, _, _)| c.is_whitespace()) {
        return None;
    }
    let mut saw_non_ws = false;
    for &(ch, is_dim, _) in rest {
        if !ch.is_whitespace() {
            if !is_dim {
                return None;
            }
            saw_non_ws = true;
        }
    }
    if !saw_non_ws {
        return None;
    }
    let mut out = String::new();
    for &(ch, _, _) in &visible[..=first_idx] {
        out.push(ch);
    }
    Some(out)
}

/// Strip ANSI escape sequences from a captured tmux screen, additionally removing dim (SGR 2)
/// ghost prompt suggestions on active `❯` / `›` prompt lines (and SGR 2/3 ghost suggestions
/// inside Grok's boxed `│ ❯ ... │` prompt) within the final 24 non-empty lines. Real user drafts,
/// typed commands (`/usage`), historical turns, approval menus, and plain text without ANSI are
/// preserved verbatim.
pub(crate) fn strip_ansi_without_dim_prompt_placeholder(input: &str) -> String {
    if !input.contains('\x1b') {
        return strip_ansi(input);
    }
    let raw_lines: Vec<&str> = input.split('\n').collect();
    let mut plain_lines: Vec<String> = raw_lines.iter().map(|l| strip_ansi(l)).collect();
    let target_idx = plain_lines
        .iter()
        .enumerate()
        .rev()
        .filter(|(_, l)| !l.trim().is_empty())
        .take(24)
        .find(|(_, l)| {
            l.trim_start().starts_with(['❯', '›'])
                || grok_prompt_box_inner(l).is_some_and(|inner| inner.starts_with('❯'))
        })
        .map(|(idx, _)| idx);
    if let Some(idx) = target_idx {
        if let Some(empty_prompt) = strip_dim_prompt_placeholder_line(raw_lines[idx]) {
            plain_lines[idx] = empty_prompt;
        }
    }
    plain_lines.join("\n")
}

fn matched_line_for_offset(text: &str, byte_offset: usize) -> String {
    let clamped = byte_offset.min(text.len());
    let start = text[..clamped].rfind('\n').map(|i| i + 1).unwrap_or(0);
    let end = text[clamped..]
        .find('\n')
        .map(|i| clamped + i)
        .unwrap_or(text.len());
    let line = text[start..end].trim();
    if line.chars().count() <= 240 {
        line.to_string()
    } else {
        let cut: String = line.chars().take(239).collect();
        format!("{}…", cut.trim_end())
    }
}

pub fn compute_status_evidence_hash(evidence: Option<&str>) -> Option<String> {
    evidence
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| crate::auth::sha256_hex(s.as_bytes()))
}

pub fn is_peer_status_dismissed(
    status: &str,
    evidence_hash: Option<&str>,
    dismissed_status: Option<&str>,
    dismissed_hash: Option<&str>,
) -> bool {
    if !matches!(status, "rate_limited" | "quota_exhausted" | "error" | "asking") {
        return false;
    }
    let Some(eh) = evidence_hash.filter(|s| !s.is_empty()) else {
        return false;
    };
    dismissed_status == Some(status) && dismissed_hash == Some(eh)
}

pub fn dismiss_peer_health(
    conn: &Connection,
    peer_id: &str,
    status: &str,
    evidence_hash: &str,
) -> Result<String> {
    let st = status.trim();
    let eh = evidence_hash.trim();
    if st.is_empty() {
        bail!("status cannot be empty");
    }
    if eh.is_empty() {
        bail!("evidence_hash cannot be empty");
    }
    let at = now_iso();
    let changed = conn.execute(
        "UPDATE peers
         SET status_dismissed_status = ?1,
             status_dismissed_hash = ?2,
             status_dismissed_at = ?3
         WHERE id = ?4",
        params![st, eh, at, peer_id],
    )?;
    if changed == 0 {
        bail!("unknown peer '{peer_id}'");
    }
    Ok(at)
}

pub fn clear_peer_health_dismissal(conn: &Connection, peer_id: &str) -> Result<String> {
    let at = now_iso();
    let changed = conn.execute(
        "UPDATE peers
         SET status_dismissed_status = NULL,
             status_dismissed_hash = NULL,
             status_dismissed_at = NULL
         WHERE id = ?1",
        params![peer_id],
    )?;
    if changed == 0 {
        bail!("unknown peer '{peer_id}'");
    }
    Ok(at)
}

/// Classify raw sanitized TUI screen output for agy / claude / codex.
/// Incorporates TUI quirks observed in production (e.g. Antigravity mode redraws,
/// braille spinners, background command rows, quota vs transient 429/503 distinctions).
pub fn classify_screen(cli: &str, raw_screen: &str) -> (&'static str, Option<String>) {
    let (status, diag, _evidence) = classify_screen_with_evidence(cli, raw_screen);
    (status, diag)
}

fn clean_modal_line(line: &str) -> String {
    line.trim()
        .trim_start_matches(|c: char| matches!(c, '│' | '┃' | '|'))
        .trim()
        .to_string()
}

fn is_box_rule_line(line: &str) -> bool {
    let t = line.trim();
    !t.is_empty() && t.chars().all(|c| matches!(c, '─' | '━' | '╌' | '╍' | '═' | '-' | '=' | '·'))
}

fn truncate_evidence(s: &str) -> String {
    let trimmed = s.trim();
    if trimmed.chars().count() <= 240 {
        trimmed.to_string()
    } else {
        let cut: String = trimmed.chars().take(239).collect();
        format!("{}…", cut.trim_end())
    }
}

/// Extract the most informative single-line summary of an interactive trust/approval dialog
/// (e.g., `Adding a new directory: /path/...` or the warning block above `Do you want to proceed?`).
fn extract_asking_evidence(bottom_lines: &[&str], fallback: &str) -> String {
    // 1. Claude `--add-dir` prompt: "Adding a new directory:" followed by the path on the next line.
    for (idx, line) in bottom_lines.iter().enumerate() {
        let c = clean_modal_line(line);
        if c.to_ascii_lowercase().starts_with("adding a new directory:") {
            let rest = c["adding a new directory:".len()..].trim();
            if !rest.is_empty() {
                return truncate_evidence(&c);
            }
            if let Some(next) = bottom_lines.get(idx + 1).map(|l| clean_modal_line(l)) {
                if !next.is_empty() && !is_box_rule_line(&next) {
                    return truncate_evidence(&format!("Adding a new directory: {next}"));
                }
            }
            return truncate_evidence(&c);
        }
    }

    // 2. Claude Bash/tool safety prompt: capture the reason lines directly above "Do you want to proceed?".
    if let Some(proceed_idx) = bottom_lines
        .iter()
        .rposition(|l| clean_modal_line(l).to_ascii_lowercase().contains("do you want to proceed?"))
    {
        let mut reason_parts: Vec<String> = Vec::new();
        let mut i = proceed_idx;
        while i > 0 && reason_parts.len() < 3 {
            i -= 1;
            let raw = bottom_lines[i];
            if is_box_rule_line(raw) {
                break;
            }
            let c = clean_modal_line(raw);
            if c.is_empty() {
                break;
            }
            reason_parts.push(c);
        }
        reason_parts.reverse();
        if !reason_parts.is_empty() {
            let joined = reason_parts.join(" ");
            return truncate_evidence(&joined);
        }
    }

    truncate_evidence(&clean_modal_line(fallback))
}

/// The first and last rows of an approval prompt: the solid line above it, and its question. None if either one isn't
/// there. This only finds a prompt's edges. It never decides whether there is one (item #153).
pub(crate) fn prompt_rows(lines: &[&str]) -> Option<(usize, usize)> {
    let shown: Vec<usize> = (0..lines.len()).filter(|&i| !lines[i].trim().is_empty()).collect();
    let question = shown.iter().rev().take(14).copied()
        .find(|&i| clean_modal_line(lines[i]).to_ascii_lowercase().contains("do you want to proceed?"))?;
    let solid = |l: &str| l.trim().chars().count() >= 20 && l.trim().chars().all(|c| matches!(c, '─' | '━' | '═'));
    let top = (0..question).rev().find(|&i| solid(lines[i]))?;
    Some((top, question))
}

/// Rows can be left out of a prompt, and scrolling or resizing it can change which ones.
pub(crate) fn prompt_may_be_cut(rows: &[&str]) -> bool {
    rows.iter().any(|l| l.contains('…') || l.contains("...") || l.to_ascii_lowercase().contains("more line"))
}

/// All the text between a prompt's edges, so two prompts with the same reason can be told apart. It has no spaces,
/// frames or lines, so wrapping it differently doesn't change it. The choices and their cursor are below the question,
/// so they aren't in it. None if an edge isn't visible, or if rows may be left out.
pub(crate) fn whole_prompt(screen: &str) -> Option<String> {
    let cleaned = strip_ansi(screen);
    let lines: Vec<&str> = cleaned.lines().collect();
    let (top, question) = prompt_rows(&lines)?;
    if prompt_may_be_cut(&lines[top..]) { return None; }
    let frame = |c: char| c.is_whitespace() || matches!(c, '│' | '┃' | '|');
    let text = lines[top + 1..=question].iter().filter(|l| !is_box_rule_line(l))
        .flat_map(|l| l.trim_matches(frame).chars()).filter(|c| !c.is_whitespace()).collect();
    Some(text)
}

/// Detect active interactive trust/approval modals sitting at the bottom of the pane.
/// Checked before `busy_re` because modal footers like `Enter to confirm · Esc to cancel`
/// and `Esc to cancel · Tab to amend` contain `Esc to cancel`, which otherwise trips `busy_re`.
fn detect_active_approval_modal(bottom_lines: &[&str]) -> Option<String> {
    let bottom = bottom_lines.join("\n");
    let lower_tail = bottom_lines[bottom_lines.len().saturating_sub(10)..].join("\n");

    static STRONG_MODAL_RE: OnceLock<Regex> = OnceLock::new();
    let strong_re = STRONG_MODAL_RE.get_or_init(|| {
        Regex::new(r"(?i)do you trust the contents|quick safety check|yes,\s*i trust this folder|enter to confirm\s*[·|]\s*esc to cancel|esc to cancel\s*[·|]\s*tab to amend").unwrap()
    });
    if let Some(m) = strong_re.find(&bottom) {
        let line = matched_line_for_offset(&bottom, m.start());
        return Some(extract_asking_evidence(bottom_lines, &line));
    }

    static MENU_CHOICE_RE: OnceLock<Regex> = OnceLock::new();
    let menu_re = MENU_CHOICE_RE.get_or_init(|| {
        Regex::new(r"(?im)(?:^\s*[❯›>]\s*(?:1\.\s*yes\b|yes\b|no,\s*exit\b)|^\s*yes,\s*add it\b|^\s*1\.\s*yes\b.*\n\s*2\.\s*no\b|^\s*[❯›>]\s*1\.\s*yes\b|enter to confirm|tab to amend)").unwrap()
    });
    let has_menu = menu_re.is_match(&lower_tail);

    static CONTEXT_MODAL_RE: OnceLock<Regex> = OnceLock::new();
    let ctx_re = CONTEXT_MODAL_RE.get_or_init(|| {
        Regex::new(r"(?i)do you want to proceed\?|adding a new directory:|is this a directory you created or one you trust\?|allow once|allow for this session|always allow").unwrap()
    });
    if has_menu {
        if let Some(m) = ctx_re.find(&bottom) {
            let line = matched_line_for_offset(&bottom, m.start());
            return Some(extract_asking_evidence(bottom_lines, &line));
        }
    }

    None
}

/// Same as `classify_screen`, also returning the exact matched diagnostic line (`status_evidence`)
/// whenever status is `rate_limited`, `quota_exhausted`, `error`, or `asking` (Ask #16).
pub fn classify_screen_with_evidence(
    cli: &str,
    raw_screen: &str,
) -> (&'static str, Option<String>, Option<String>) {
    classify_screen_inner(cli, raw_screen, true)
}

fn classify_screen_inner(cli: &str, raw_screen: &str, detect_limits: bool) -> (&'static str, Option<String>, Option<String>) {
    let cleaned = strip_ansi(raw_screen);
    let lines: Vec<&str> = cleaned
        .lines()
        .map(str::trim_end)
        .filter(|l| !l.trim().is_empty())
        .collect();
    if lines.is_empty() {
        return ("starting", Some("empty pane output".to_string()), None);
    }

    let tail_n = lines.len().min(30);
    let tail_lines = &lines[lines.len() - tail_n..];
    let tail = tail_lines.join("\n");
    let bottom14_lines = &lines[lines.len().saturating_sub(14)..];
    let bottom14 = bottom14_lines.join("\n");
    let bottom4 = lines[lines.len().saturating_sub(4)..].join("\n");

    if detect_limits {
    static QUOTA_CODE_RE: OnceLock<Regex> = OnceLock::new();
    let quota_code_re = QUOTA_CODE_RE.get_or_init(|| {
        // A quota diagnosis can persist an exhausted account and trigger failover.
        // Machine error tokens alone are also ordinary code/review prose;
        // require an explicit diagnostic envelope or structured JSON field.
        Regex::new(concat!(
            r"(?im)^[ \t│┃|•●■✕✖✗✘⚠⎿!]*",
            r"(?:(?:api[ \t]+)?error(?:[ \t]*\(\d{3}\))?|http(?:/\d(?:\.\d)?)?[ \t]+4\d\d|unexpected[ \t]+status[ \t]+4\d\d|429[ \t]+too[ \t]+many[ \t]+requests)[^\n]{0,80}:[^\n]*?",
            r"(?P<signal>\b(?:usage_limit_reached|insufficient_quota|invalid_api_key|resource_exhausted)\b)"
        )).unwrap()
    });
    static QUOTA_RE: OnceLock<Regex> = OnceLock::new();
    let quota_re = QUOTA_RE.get_or_init(|| {
        // The bare diagnostic branch must not treat normal assistant bullet
        // markers as provider error banners. Require explicit exhausted/low
        // wording (not a mention of a spending limit or credit balance).
        Regex::new(concat!(
            r"(?im)^(?:[ \t│┃|•●■✕✖✗✘⚠⎿!]*(?:api[ \t]+error|error)(?:[ \t]*\(\d{3}\))?:[ \t]*(?:\d{3}[ \t]+)?|[ \t│┃|■✕✖✗✘⚠⎿!]*)",
            r"(?P<signal>\b(?:",
            r"(?:you(?:['’]ve|[ \t]+have)?[ \t]+)?(?:reached|hit|exceeded)[ \t]+(?:your[ \t]+(?:weekly[ \t]+|usage[ \t]+|spending[ \t]+)?(?:limit|cap)|(?:weekly|usage|spending)[ \t]+limit|spending[ \t]+cap)\b|",
            r"(?:you[ \t]+(?:have[ \t]+)?(?:exhausted[ \t]+your[ \t]+capacity|exceeded[ \t]+your[ \t]+current[ \t]+quota))\b|",
            r"(?:your[ \t]+)?(?:(?:weekly|usage)[ \t]+(?:quota[ \t]+)?limit|spending[ \t]+(?:cap|limit)|billing[ \t]+hard[ \t]+limit|quota)[: \t·—-]{1,28}(?:(?:has[ \t]+been|is)[ \t]+)?(?:reached|exceeded|exhausted|0%[ \t]*left)\b|",
            r"you(?:['’]re|[ \t]+are)[ \t]+out[ \t]+of[ \t]+(?:usage|quota|credits)\b|",
            r"out[ \t]+of[ \t]+(?:usage|quota|credits)(?:[ \t]*[.!:,·—-]|[ \t]*$)|",
            r"(?:your[ \t]+)?credit[ \t]+balance[ \t]+(?:is[ \t]+)?(?:too[ \t]+low|insufficient|exhausted|zero)\b|",
            r"authentication[ \t]+failed\b|(?:you(?:['’]re|[ \t]+are)[ \t]+)?not[ \t]+signed[ \t]+in\b|",
            r"please[ \t]+(?:log[ \t]*in|sign[ \t]+in)\b|(?:your[ \t]+)?session[ \t]+expired\b",
            r"))"
        )).unwrap()
    });
    if let Some(captures) = quota_code_re.captures(&tail).or_else(|| quota_re.captures(&tail)) {
        let m = captures.name("signal").expect("quota signal capture");
        let ev = matched_line_for_offset(&tail, m.start());
        return (
            "quota_exhausted",
            Some(format!("detected limit/auth error: {}", m.as_str())),
            Some(ev),
        );
    }
    // A standalone JSON error is a real supported provider form, but a
    // source-code fragment ending in a comma/parenthesis is not. Validate the
    // complete object instead of substring matching quoted example fields.
    for line in tail_lines {
        let raw = line.trim_matches(|c: char| c.is_whitespace() || matches!(c, '│' | '┃' | '|'));
        if !raw.starts_with('{') || !raw.ends_with('}') { continue; }
        let Ok(value) = serde_json::from_str::<serde_json::Value>(raw) else { continue; };
        let matches_code = |v: &serde_json::Value| v.as_str().is_some_and(|code| {
            ["usage_limit_reached", "insufficient_quota", "invalid_api_key", "resource_exhausted"]
                .iter().any(|expected| code.eq_ignore_ascii_case(expected))
        });
        if ["code", "type", "error", "status"].iter().any(|field| {
            matches_code(&value[*field]) || matches_code(&value["error"][*field])
        }) {
            return ("quota_exhausted", Some("structured provider limit/auth error".into()),
                Some(matched_line_for_offset(line, 0)));
        }
    }

    static RATE_RE: OnceLock<Regex> = OnceLock::new();
    let rate_re = RATE_RE.get_or_init(|| {
        // Require a line-start provider error envelope (matching QUOTA_CODE_RE / QUOTA_RE)
        // so ordinary assistant prose mentioning external services (e.g. "The Colab G4 retry
        // returned HTTP 503 again before allocation.") never false-positives as `rate_limited`.
        Regex::new(concat!(
            r"(?im)^(?:",
            // Explicit API/Error/Warning/Stream envelope (may follow bullet or diagnostic glyph)
            r"[ \t│┃|•●■✕✖✗✘⚠⎿!]*(?:(?:(?:api|stream|request)[ \t]+)?error(?:[ \t]*\(\d{3}\))?|warning|stream[ \t]+disconnected[^\n:]{0,40}):[ \t]*(?:",
            r"(?:unexpected[ \t]+status[ \t]+)?(?:http(?:/\d(?:\.\d)?)?[ \t]+)?(?:429|503)\b|",
            r"\{[^\n]{0,80}\x22(?:code|status|status_?code)\x22[ \t]*:[ \t]*\x22?(?:429|503)\b|",
            r"eligibility[ \t]+check[ \t]+failed:[ \t]*UNAVAILABLE\b|",
            r"(?:you(?:'ve[ \t]+been|[ \t]+are|[ \t]+hit[ \t]+your)[ \t]+|the[ \t]+model[ \t]+is[ \t]+|model[ \t]+is[ \t]+)?",
            r"(?:rate[ -]*limit(?:ed|[ \t]+exceeded|[ \t]+reached|[ \t]+error)|(?:you(?:'ve)?[ \t]+)?hit[ \t]+your[ \t]+rate[ \t]+limit|at[ \t]+capacity|overloaded|too[ \t]+many[ \t]+requests)\b",
            r")",
            r"|",
            // Bare line-start provider diagnostic (excludes assistant bullets `•`/`●` and wrapped prose)
            r"[ \t│┃|■✕✖✗✘⚠⎿!]*(?:",
            r"(?:unexpected[ \t]+status[ \t]+)?(?:http(?:/\d(?:\.\d)?)?[ \t]+)?(?:429[ \t]+too[ \t]+many[ \t]+requests|503[ \t]+service[ \t]+unavailable)\b|",
            r"(?:unexpected[ \t]+status[ \t]+|http(?:/\d(?:\.\d)?)?[ \t]+)(?:429|503)(?:[ \t]*[:(]|[ \t]*$)|",
            r"eligibility[ \t]+check[ \t]+failed:[ \t]*UNAVAILABLE\b|",
            r"(?:you(?:'ve[ \t]+been|[ \t]+are|[ \t]+hit[ \t]+your)[ \t]+|the[ \t]+model[ \t]+is[ \t]+|model[ \t]+is[ \t]+)?",
            r"(?:rate[ -]*limit(?:ed(?:[ \t]*[.!:,]|[ \t]*$)|[ \t]+(?:exceeded|reached|error)\b)|(?:you(?:'ve)?[ \t]+)?hit[ \t]+your[ \t]+rate[ \t]+limit\b|at[ \t]+capacity\b|overloaded(?:[ \t]*[.!:,]|[ \t]*$)|too[ \t]+many[ \t]+requests\b)",
            r")",
            r")"
        )).unwrap()
    });
    if let Some(m) = rate_re.find(&tail) {
        let ev = matched_line_for_offset(&tail, m.start());
        return (
            "rate_limited",
            Some(format!("detected transient capacity/rate limit: {}", m.as_str())),
            Some(ev),
        );
    }
    }

    // Check active interactive trust/approval dialogs BEFORE `busy_re`, because Claude's
    // confirmation footers (`Enter to confirm · Esc to cancel`, `Esc to cancel · Tab to amend`)
    // contain `Esc to cancel` which would otherwise misclassify a blocked prompt as `busy`.
    if let Some(ev) = detect_active_approval_modal(bottom14_lines) {
        return (
            "asking",
            Some(format!("waiting on interactive trust/approval prompt: {ev}")),
            Some(ev),
        );
    }

    static PROMPT_RE: OnceLock<Regex> = OnceLock::new();
    let prompt_re = PROMPT_RE.get_or_init(|| {
        Regex::new(r#"^\s*(?:>\s*$|[❯›](?:[\s\u{a0}]*|[\s\u{a0}]+(?:Try\s+"|Ask\s+Codex).*)$)"#)
            .unwrap()
    });
    let has_claude_footer_below = |idx: usize| {
        lines[idx + 1..].iter().any(|l| {
            l.contains("bypass permissions")
                || l.contains("accept edits on")
                || l.contains("plan mode on")
                || l.contains("shift+tab")
                || l.contains("to manage")
        })
    };
    let has_agy_footer_below = |idx: usize| {
        lines[idx + 1..].iter().any(|l| {
            l.contains("? for shortcuts")
                || l.contains("subagent")
                || l.contains("/agents")
                || l.contains("● Agent(")
        })
    };
    let has_grok_footer_below = |idx: usize| {
        lines[idx + 1..].iter().any(|l| {
            let t = l.trim();
            (t.starts_with('╰') && t.ends_with('╯'))
                || t.contains("Shift+Tab:mode")
                || t.contains("Ctrl+x:shortcuts")
                || t.contains("Grok Build")
        })
    };
    let prompt_scan_start = lines.len().saturating_sub(12);
    let deep_scan_start = lines.len().saturating_sub(24);
    let mut prompt_at = if cli == "grok" {
        (deep_scan_start..lines.len())
            .rev()
            .find(|&i| cli_prompt_line("grok", lines[i]) && has_grok_footer_below(i))
    } else {
        (prompt_scan_start..lines.len())
            .rev()
            .find(|&i| prompt_re.is_match(lines[i]))
    };
    // When Claude or Agy displays many helper/subagent rows below its prompt, the prompt line
    // can sit 13-24 non-empty lines above the bottom of the pane.
    if prompt_at.is_none() && cli != "grok" && deep_scan_start < prompt_scan_start {
        prompt_at = (deep_scan_start..prompt_scan_start).rev().find(|&i| {
            prompt_re.is_match(lines[i])
                && match cli {
                    "claude" => has_claude_footer_below(i),
                    "agy" => has_agy_footer_below(i),
                    _ => false,
                }
        });
    }
    // Codex renders its prompt (`› ...`) directly above its status bar (`Context N% left`);
    // even if draft/unsent text sits on the prompt line, treat it as an active prompt (not "starting").
    if prompt_at.is_none() && cli == "codex" && bottom4.contains("Context ") && bottom4.contains("% left") {
        prompt_at = (prompt_scan_start..lines.len())
            .rev()
            .find(|&i| lines[i].trim_start().starts_with('›'));
    }
    // Claude Code renders dim ghost prompt suggestions after `❯` (e.g. `❯ add git branch...`)
    // above its status footer (`bypass permissions` / `shift+tab` / `to manage`). When multiple
    // helper rows (`● main`, `◯ general-purpose ...`) sit below the status footer, the footer is
    // pushed above `bottom4`, so verify the footer anywhere below the `❯` prompt line.
    if prompt_at.is_none() && cli == "claude" {
        prompt_at = (deep_scan_start..lines.len())
            .rev()
            .find(|&i| lines[i].trim_start().starts_with('❯') && has_claude_footer_below(i));
    }

    static SPINNER_RE: OnceLock<Regex> = OnceLock::new();
    // Real Braille spinners are a single Braille glyph followed by whitespace (e.g. `⠋ Working...`),
    // never multi-glyph Braille ASCII art such as Codex's fresh-session splash logo (`⠈⢿⣿⣿⣦⡀...`).
    let spinner_re = SPINNER_RE.get_or_init(|| Regex::new(r"^\s*[⠁-⣿](?:\s|$)").unwrap());
    static BUSY_RE: OnceLock<Regex> = OnceLock::new();
    let busy_re = BUSY_RE.get_or_init(|| {
        Regex::new(&format!(
            r"(?i)esc to (?:cancel|interrupt)|escape to interrupt|ctrl\+c to interrupt|ctrl\+c:cancel|{QUEUED_WORK_RE}|edit queued messages|\b[1-9][0-9]* commands? still running\b|^\s*[⠀-⣿]*(?:Waiting for (?:response|subagent)|Thinking|Working|Responding|Running command|Loading|Churning|Brewing|Reasoning)"
        ))
        .unwrap()
    });
    static AGY_BG_RE: OnceLock<Regex> = OnceLock::new();
    let agy_bg_re = AGY_BG_RE
        .get_or_init(|| Regex::new(r"^\s*● \[[0-9]{1,2}:[0-9]{2}:[0-9]{2}\] .*\brunning$").unwrap());

    let spinner_window_start = prompt_at.map(|p| p.saturating_sub(8)).unwrap_or_else(|| lines.len().saturating_sub(6));
    let has_spinner = lines[spinner_window_start..]
        .iter()
        .any(|l| !(cli == "grok" && is_grok_bg_subagent_row(l)) && spinner_re.is_match(l));
    let has_agy_bg = cli == "agy"
        && prompt_at
            .map(|p| lines[p + 1..].iter().any(|l| agy_bg_re.is_match(l)))
            .unwrap_or(false);
    // When helper rows push Claude's/Agy's status bar above `bottom4`, `esc to interrupt` /
    // `esc to cancel` lives on the status bar below `prompt_at`; skip `◯` / `● Agent(` helper rows
    // in both footer and `bottom4` scans so arbitrary helper task titles (e.g. "1 queued merge")
    // cannot false-trigger `busy_re`.
    let is_helper_row = |l: &str| {
        let t = l.trim_start();
        t.starts_with('◯') || t.starts_with("● Agent(")
    };
    let has_footer_busy = prompt_at
        .map(|p| lines[p + 1..].iter().any(|l| !is_helper_row(l) && busy_re.is_match(l)))
        .unwrap_or(false);
    let has_bottom_busy = lines[lines.len().saturating_sub(4)..]
        .iter()
        .any(|l| !is_helper_row(l) && busy_re.is_match(l));
    // Codex >= 0.179 wraps its `›` prompt in two horizontal rule lines above a 3-line
    // status bar (plus an optional `└ Tip:` line), pushing `• Working (2m 29s • esc to interrupt)`
    // to line n-8 — above both `prompt_at` and `bottom4`. Match only Codex's exact status-row
    // ending (same rule as `nudge_danger`) so assistant prose bullets like `• Waiting...` never trip it.
    let has_codex_status_busy = cli == "codex"
        && lines[lines.len().saturating_sub(14)..]
            .iter()
            .any(|l| codex_status_row_working(l));
    let has_grok_status_busy = cli == "grok"
        && lines[lines.len().saturating_sub(14)..]
            .iter()
            .any(|l| grok_main_turn_working(l));

    if has_spinner || has_agy_bg || has_footer_busy || has_bottom_busy || has_codex_status_busy || has_grok_status_busy {
        return ("busy", None, None);
    }

    static TRUST_RE: OnceLock<Regex> = OnceLock::new();
    let trust_re = TRUST_RE.get_or_init(|| {
        Regex::new(r"(?i)permission required|allow this tool|approve\?|press enter to confirm").unwrap()
    });
    if let Some(m) = trust_re.find(&bottom14) {
        let ev = extract_asking_evidence(bottom14_lines, &matched_line_for_offset(&bottom14, m.start()));
        return (
            "asking",
            Some(format!("waiting on interactive trust/approval prompt: {ev}")),
            Some(ev),
        );
    }

    if prompt_at.is_some() {
        // Not idle, but not crashed either. Only a screen that would be idle changes, so work still shows as busy.
        if cli == "agy" && agy_usage_screen_may_be_open(&cleaned) {
            return ("starting", Some("agy's usage screen is open, or may be".to_string()), None);
        }
        return ("idle", None, None);
    }

    // Codex viewing a finished child sub-agent has direct input disabled (no `›` prompt shown),
    // but the coordinator pane itself is not starting/busy — classify as idle with diagnostic so
    // `maybe_nudge_peer` can switch back to Main before delivering mail.
    if cli == "codex" && is_codex_subagent_view(&cleaned) {
        return (
            "idle",
            Some(CODEX_SUBAGENT_VIEW.to_string()),
            None,
        );
    }

    ("starting", Some("no prompt or busy indicator matched".to_string()), None)
}

pub fn get_peer_record(conn: &Connection, peer_id: &str) -> Result<PeerRecord> {
    conn.query_row(
        "SELECT id, vendor, role, status, breaker_state, breaker_reason, breaker_tripped_at,
                session_id, tmux_target, pane_pid, waiter_pid, waiter_start_ticks,
                last_heartbeat_at, last_seen_at, last_nudge_at, nudge_count, active_item_id,
                active_account_id, desired_state, schedule_state, schedule_note,
                restart_count, last_restart_at, status_evidence,
                status_dismissed_status, status_dismissed_hash, status_dismissed_at, note
         FROM peers WHERE id = ?1",
        params![peer_id],
        |r| {
            Ok(PeerRecord {
                id: r.get(0)?,
                vendor: r.get(1)?,
                role: r.get(2)?,
                status: r.get(3)?,
                breaker_state: r.get(4)?,
                breaker_reason: r.get(5)?,
                breaker_tripped_at: r.get(6)?,
                session_id: r.get(7)?,
                tmux_target: r.get(8)?,
                pane_pid: r.get(9)?,
                waiter_pid: r.get(10)?,
                waiter_start_ticks: r.get(11)?,
                last_heartbeat_at: r.get(12)?,
                last_seen_at: r.get(13)?,
                last_nudge_at: r.get(14)?,
                nudge_count: r.get(15)?,
                active_item_id: r.get(16)?,
                active_account_id: r.get(17)?,
                desired_state: r.get(18)?,
                schedule_state: r.get(19)?,
                schedule_note: r.get(20)?,
                restart_count: r.get(21)?,
                last_restart_at: r.get(22)?,
                status_evidence: r.get(23)?,
                status_dismissed_status: r.get(24)?,
                status_dismissed_hash: r.get(25)?,
                status_dismissed_at: r.get(26)?,
                note: r.get(27)?,
            })
        },
    )
    .optional()?
    .ok_or_else(|| anyhow::anyhow!("peer '{}' not found", peer_id))
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum BreakerTransition {
    Open { reason: String, newly_opened: bool },
    AutoClosed,
    Unchanged,
}

#[allow(clippy::too_many_arguments)]
fn evaluate_circuit_breaker(
    current_state: &str,
    desired_state: &str,
    status: &str,
    diagnostic: Option<&str>,
    pane_alive: bool,
    waiter_alive: bool,
    waking_unacked_count: i64,
    oldest_unacked_age_secs: Option<i64>,
    max_unacked_depth: i64,
    max_unacked_age_secs: i64,
) -> BreakerTransition {
    let trip_reason: Option<String> = if status == "quota_exhausted" {
        Some(
            diagnostic
                .map(str::to_string)
                .unwrap_or_else(|| "quota or auth exhausted".to_string()),
        )
    } else if !pane_alive && !waiter_alive {
        Some("peer tmux pane is not running".to_string())
    } else if waking_unacked_count >= max_unacked_depth {
        Some(format!(
            "unacked inbox depth {} >= threshold {}",
            waking_unacked_count, max_unacked_depth
        ))
    } else if let Some(age) = oldest_unacked_age_secs {
        if age >= max_unacked_age_secs && status != "busy" {
            Some(format!(
                "oldest unacked message is {}s old (>= {}s) while peer is {}",
                age, max_unacked_age_secs, status
            ))
        } else {
            None
        }
    } else {
        None
    };

    if let Some(reason) = trip_reason {
        BreakerTransition::Open {
            reason,
            newly_opened: current_state != "open",
        }
    } else if current_state == "open"
        && desired_state != "crashed"
        && matches!(status, "idle" | "busy" | "waiting" | "asking")
    {
        // Auto-recover once every trip condition has cleared (live pane/waiter, queue depth &
        // age back under limits, not quota_exhausted) and the peer is in a recognized live state.
        // Blank/unrecognized (`starting`) and `rate_limited` screens never clear an open breaker.
        BreakerTransition::AutoClosed
    } else {
        BreakerTransition::Unchanged
    }
}

pub fn probe_peer_health(ws: &Workspace, conn: &Connection, peer_id: &str) -> Result<PeerHealth> {
    Ok(probe_peer_health_and_screen(ws, conn, peer_id)?.0)
}

/// `probe_peer_health`, and the screen it used. None if it couldn't read it. Then its status says nothing about a prompt.
pub(crate) fn probe_peer_health_and_screen(ws: &Workspace, conn: &Connection, peer_id: &str) -> Result<(PeerHealth, Option<String>)> {
    let peer_cfg = ws
        .config
        .peers
        .get(peer_id)
        .ok_or_else(|| anyhow::anyhow!("unknown peer '{}'", peer_id))?;
    let rec = get_peer_record(conn, peer_id)?;
    let target = rec
        .tmux_target
        .clone()
        .unwrap_or_else(|| ws.tmux_target_for(peer_id));

    let waiter_alive = match (rec.waiter_pid, rec.waiter_start_ticks) {
        (Some(pid), Some(ticks)) => is_process_alive(pid, ticks),
        (Some(pid), None) => is_process_alive(pid, 0),
        _ => false,
    };

    let unacked_count: i64 = conn.query_row(
        "SELECT COUNT(*) FROM messages WHERE to_peer = ?1 AND acked_at IS NULL",
        params![peer_id],
        |r| r.get(0),
    )?;
    let (waking_unacked_count, oldest_created): (i64, Option<String>) = conn.query_row(
        &format!(
            "SELECT COUNT(*), MIN(created_at) FROM messages WHERE to_peer = ?1 AND acked_at IS NULL AND read_at IS NULL AND {}",
            crate::mail::SQL_WAKING_MAIL_PREDICATE
        ),
        params![peer_id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    let oldest_unacked_age_secs = oldest_created
        .as_deref()
        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
        .map(|dt| (chrono::Utc::now() - dt.with_timezone(&chrono::Utc)).num_seconds().max(0));

    let mut screen_read = None;
    let mut proven_dead = false;
    let (pane_alive, pane_pid, child_count, mut status, mut diagnostic, mut status_evidence) =
        match resolve_exact_pane_for_workspace(ws, &target) {
            Ok(ExactPaneLookup::Found(pane)) => {
                if pane.dead {
                    proven_dead = true;
                    (
                        false,
                        Some(pane.pid),
                        0,
                        "dead".to_string(),
                        Some("tmux pane exited".to_string()),
                        None,
                    )
                } else {
                    let started = read_proc_stat(pane.pid).map(|s| s.start_ticks);
                    let tree = process_tree(pane.pid);
                    let children = tree.len().saturating_sub(1);
                    let pane_proc = PaneProcess::from_resolved(&pane, &target);
                    // Atomically capture screen AND verify session/window/tags + live PID in one
                    // tmux command queue (#145 R4 I5). Also check start_ticks so PID reuse is caught.
                    let screen = if started.is_some_and(|ticks| is_process_alive(pane.pid, ticks)) {
                        capture_pane_for_pane(&pane_proc, 120)
                    } else {
                        Err(anyhow::anyhow!("the pane's process changed before its screen was read"))
                    };
                    screen_read = screen.ok();
                    let (cls, diag, ev) = classify_screen_with_evidence(
                        &peer_cfg.cli,
                        screen_read.as_deref().unwrap_or_default(),
                    );
                    (true, Some(pane.pid), children, cls.to_string(), diag, ev)
                }
            }
            Ok(ExactPaneLookup::Ambiguous(msg)) => {
                proven_dead = rec.pane_pid.is_some_and(|pid| !is_process_alive(pid, 0));
                (
                    false,
                    None,
                    0,
                    "dead".to_string(),
                    Some(msg),
                    None,
                )
            }
            Ok(ExactPaneLookup::NotFound) => {
                // tmux may only have failed to answer, so this alone doesn't prove that the process ended.
                proven_dead = rec.pane_pid.is_some_and(|pid| !is_process_alive(pid, 0));
                (
                    false,
                    None,
                    0,
                    "dead".to_string(),
                    Some("tmux target not running".to_string()),
                    None,
                )
            }
            Err(err) => {
                proven_dead = rec.pane_pid.is_some_and(|pid| !is_process_alive(pid, 0));
                (
                    false,
                    None,
                    0,
                    "dead".to_string(),
                    Some(format!("tmux lookup failed: {err}")),
                    None,
                )
            }
        };

    if waiter_alive && !matches!(status.as_str(), "quota_exhausted" | "rate_limited" | "asking") {
        status = "waiting".to_string();
        status_evidence = None;
        if !pane_alive {
            // Peer may be running outside tmux in tests or direct CLI invocation
            diagnostic = Some("active peerswarm wait process detected".to_string());
        }
    }

    // Redact status_evidence before storing so DB & snapshot hashes always match and never leak secrets (Ask #16).
    let stored_evidence: Option<String> =
        if matches!(status.as_str(), "rate_limited" | "quota_exhausted" | "error" | "asking") {
            let raw_ev = status_evidence.or_else(|| diagnostic.clone());
            raw_ev.map(|s| crate::sessions::redact_secrets_for_workspace(ws, &s))
        } else if matches!(status.as_str(), "idle" | "busy" | "waiting") {
            None
        } else {
            None
        };
    let evidence_hash = compute_status_evidence_hash(stored_evidence.as_deref());
    // Clear stale health dismissal when the peer recovers or transitions away from the dismissed
    // status so a future recurrence of the same diagnostic surfaces cleanly (Review #56 N3).
    // A check that couldn't read the screen can't tell if a dismissed prompt is gone, unless its process has ended.
    let prompt_unknown = rec.status_dismissed_status.as_deref() == Some("asking") && screen_read.is_none() && !proven_dead;
    let clear_dismissal = !prompt_unknown
        && (matches!(status.as_str(), "idle" | "busy" | "waiting")
            || rec
                .status_dismissed_status
                .as_deref()
                .map(|s| s != status.as_str())
                .unwrap_or(false));
    let status_dismissed = if clear_dismissal {
        false
    } else {
        is_peer_status_dismissed(
            &status,
            evidence_hash.as_deref(),
            rec.status_dismissed_status.as_deref(),
            rec.status_dismissed_hash.as_deref(),
        )
    };

    // Circuit-breaker evaluation: prevent hammer-spamming dead, out-of-budget, or overwhelmed peers
    let mut breaker_state = rec.breaker_state.clone();
    let mut breaker_reason = rec.breaker_reason.clone();
    let mut breaker_tripped_at = rec.breaker_tripped_at.clone();

    match evaluate_circuit_breaker(
        &breaker_state,
        &rec.desired_state,
        &status,
        diagnostic.as_deref(),
        pane_alive,
        waiter_alive,
        waking_unacked_count,
        oldest_unacked_age_secs,
        ws.config.health.max_unacked_depth,
        ws.config.health.max_unacked_age_secs,
    ) {
        BreakerTransition::Open {
            reason,
            newly_opened,
        } => {
            if newly_opened {
                breaker_state = "open".to_string();
                breaker_tripped_at = Some(now_iso());
                let _ = log_event(
                    conn,
                    "peer.breaker_open",
                    peer_id,
                    &format!("Circuit breaker opened for {peer_id}: {reason}"),
                    None,
                );
            }
            breaker_reason = Some(reason);
        }
        BreakerTransition::AutoClosed => {
            // Auto-recover breaker once every open condition has cleared
            breaker_state = "closed".to_string();
            breaker_reason = None;
            breaker_tripped_at = None;
            let _ = log_event(
                conn,
                "peer.breaker_closed",
                peer_id,
                &format!("Circuit breaker auto-closed for {peer_id} (status={status})"),
                None,
            );
        }
        BreakerTransition::Unchanged => {}
    }

    if clear_dismissal && rec.status_dismissed_status.is_some() {
        conn.execute(
            "UPDATE peers SET
                status = ?1,
                pane_pid = ?2,
                breaker_state = ?3,
                breaker_reason = ?4,
                breaker_tripped_at = ?5,
                status_evidence = ?6,
                status_dismissed_status = NULL,
                status_dismissed_hash = NULL,
                status_dismissed_at = NULL,
                last_seen_at = ?7
             WHERE id = ?8",
            params![
                status,
                pane_pid,
                breaker_state,
                breaker_reason,
                breaker_tripped_at,
                stored_evidence,
                now_iso(),
                peer_id
            ],
        )?;
    } else {
        conn.execute(
            "UPDATE peers SET
                status = ?1,
                pane_pid = ?2,
                breaker_state = ?3,
                breaker_reason = ?4,
                breaker_tripped_at = ?5,
                status_evidence = ?6,
                last_seen_at = ?7
             WHERE id = ?8",
            params![
                status,
                pane_pid,
                breaker_state,
                breaker_reason,
                breaker_tripped_at,
                stored_evidence,
                now_iso(),
                peer_id
            ],
        )?;
    }

    Ok((PeerHealth {
        id: peer_id.to_string(),
        vendor: peer_cfg.vendor.clone(),
        role: rec.role,
        cli: peer_cfg.cli.clone(),
        model: peer_cfg.model.clone(),
        supported_tiers: peer_cfg.effective_supported_tiers(),
        active_account_id: rec.active_account_id,
        desired_state: rec.desired_state,
        schedule_state: rec.schedule_state,
        schedule_note: rec.schedule_note,
        restart_count: rec.restart_count,
        last_restart_at: rec.last_restart_at,
        tmux_target: target,
        pane_alive,
        pane_pid,
        child_count,
        waiter_alive,
        status,
        breaker_state,
        breaker_reason,
        unacked_count,
        waking_unacked_count,
        oldest_unacked_age_secs,
        oldest_unacked_created_at: oldest_created,
        last_heartbeat_at: rec.last_heartbeat_at,
        last_nudge_at: rec.last_nudge_at,
        nudge_count: rec.nudge_count,
        active_item_id: rec.active_item_id,
        diagnostic,
        status_evidence: stored_evidence,
        status_evidence_hash: evidence_hash,
        status_dismissed,
    }, screen_read))
}

pub fn probe_all_peers(ws: &Workspace, conn: &Connection) -> Result<Vec<PeerHealth>> {
    let mut out = Vec::new();
    for id in ws.config.peers.keys() {
        out.push(probe_peer_health(ws, conn, id)?);
    }
    Ok(out)
}

/// Holds a peer's input lock. Dropping it unlocks the file, not just closes it.
/// A child process that another thread is starting has a copy of the file until
/// it runs its program. Closing alone would keep the lock until then (#148).
pub(crate) struct PeerInputGuard(std::fs::File);

impl Drop for PeerInputGuard {
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}

pub(crate) const INPUT_BUSY: &str = "something else is typing in this terminal";
pub(crate) const OPERATOR_IN_CONTROL: &str = "the operator has control of this terminal";
pub(crate) const CONTROL_UNREADABLE: &str = "PeerSwarm couldn't read whether the operator is using this terminal, so nothing was typed this time";
/// For callers that can't say which of the three it was.
pub(crate) const INPUT_REFUSED: &str = "something else is typing in this terminal, or the operator has control of it";

pub(crate) const UNSENT_TEXT: &str = "the operator may have unsent text in this terminal, so this waits, for up to 10 minutes after they last typed";

/// For everything that types by itself: the input lock, but not while the operator has control of
/// this peer's terminal (item #161). Control can only start under this lock, so none can start until
/// the guard is dropped, and one check covers every key sent before then. If it can't be read, only
/// this attempt is refused, and the caller tries again as usual. The inner error is the reason.
pub(crate) fn peer_input_lock_or_why(ws: &Workspace, conn: &Connection, peer_id: &str) -> Result<std::result::Result<PeerInputGuard, &'static str>> {
    let Some(guard) = try_raw_peer_input_lock(ws, peer_id)? else { return Ok(Err(INPUT_BUSY)) };
    Ok(match crate::terminal::operator_has_control(conn, peer_id) {
        Ok(false) => Ok(guard),
        Ok(true) => Err(OPERATOR_IN_CONTROL),
        Err(_) => Err(CONTROL_UNREADABLE),
    })
}

/// `peer_input_lock_or_why` without the reason.
pub(crate) fn try_peer_input_lock(ws: &Workspace, conn: &Connection, peer_id: &str) -> Result<Option<PeerInputGuard>> {
    Ok(peer_input_lock_or_why(ws, conn, peer_id)?.ok())
}

/// `try_peer_input_lock`, but waits up to `limit` (item #161). Launch, restart and crash recovery
/// hold it for each text and its Enters, never while a CLI starts.
fn wait_for_peer_input(ws: &Workspace, conn: &Connection, peer_id: &str, limit: Duration) -> Option<PeerInputGuard> {
    let started = std::time::Instant::now();
    loop {
        if test_tmux_worker_stopped() { return None; }
        if let Ok(Some(guard)) = try_peer_input_lock(ws, conn, peer_id) {
            return Some(guard);
        }
        if started.elapsed() >= limit {
            return None;
        }
        thread::sleep(Duration::from_millis(200));
    }
}

/// How long a person's launch or restart waits to type.
const START_INPUT_WAIT: Duration = Duration::from_secs(120);
/// How long crash recovery waits for the operator to finish and the prompt to be idle.
const RECOVERY_INPUT_WAIT: Duration = Duration::from_secs(30 * 60);

/// Waits to type a line into a CLI that was started at `started` (from `terminal::boot_ms`). If the
/// operator has had control since then, they may have left a draft or an approval, and Enter could
/// send it. Then this also needs the same process `started_as` and an idle, empty prompt, checked
/// under the lock. If they haven't, it only takes the lock, so nothing else changes. None means it
/// gave up: type nothing, and never try that line again.
/// Waits until the operator isn't controlling `peer_id`. Whenever `started_as` is `Some((pid, ticks))`,
/// ALWAYS verifies that the exact original process is still alive in `target`, regardless of
/// operator-control history (#145 R4 I14). If the operator had control since `started`, also
/// requires an idle, empty prompt checked under the lock. None means give up: type nothing.
#[cfg(test)]
pub(crate) fn wait_to_type_after_start(
    ws: &Workspace, conn: &Connection, peer_id: &str, cli: &str, target: &str,
    started: i64, started_as: Option<(i64, i64)>, limit: Duration,
) -> Option<PeerInputGuard> {
    let began = std::time::Instant::now();
    let same_process = || match started_as {
        Some((pid, ticks)) => pane_info(target) == Some((false, pid)) && is_process_alive(pid, ticks),
        None => true,
    };
    while let Some(guard) = wait_for_peer_input(ws, conn, peer_id, limit.saturating_sub(began.elapsed())) {
        if !same_process() {
            return None;
        }
        match crate::terminal::operator_had_control_since(conn, peer_id, started) {
            Ok(false) => return Some(guard),
            Ok(true) if started_as.is_none() => return None,
            Ok(true) if capture_pane_for_workspace(ws, target, 0).is_ok_and(|s| classify_screen(cli, &s).0 == "idle" && screen_has_empty_prompt(cli, &s)) => return Some(guard),
            _ => drop(guard), // not idle, or it can't be known: look again
        }
        if began.elapsed() >= limit {
            return None;
        }
        thread::sleep(Duration::from_secs(1));
    }
    None
}

/// Workspace- and identity-pinned startup/recovery input wait (#145 R4 I14): ALWAYS enforces the
/// original `PaneProcess` (pane ID, session/window, ownership tags, live PID) AND `start_ticks`
/// on every dispatch, independent of operator-control history.
#[allow(clippy::too_many_arguments)]
pub(crate) fn wait_to_type_after_start_for_pane(
    ws: &Workspace,
    conn: &Connection,
    peer_id: &str,
    cli: &str,
    pane: &PaneProcess,
    start_ticks: i64,
    started: i64,
    limit: Duration,
) -> Option<PeerInputGuard> {
    let began = std::time::Instant::now();
    let same_process = || pane_matches_live_pid(pane) && is_process_alive(pane.pid, start_ticks);
    while let Some(guard) = wait_for_peer_input(ws, conn, peer_id, limit.saturating_sub(began.elapsed())) {
        if !same_process() {
            return None;
        }
        match crate::terminal::operator_had_control_since(conn, peer_id, started) {
            Ok(false) => return Some(guard),
            Ok(true)
                if capture_pane_for_pane(pane, 0)
                    .is_ok_and(|s| classify_screen(cli, &s).0 == "idle" && screen_has_empty_prompt(cli, &s)) =>
            {
                return Some(guard)
            }
            _ => drop(guard),
        }
        if began.elapsed() >= limit {
            return None;
        }
        thread::sleep(Duration::from_secs(1));
    }
    None
}

/// Resolve the newly spawned peer pane, its live PID, its container/ownership identity, and its
/// OS `start_ticks` (#145 R4 I14).
pub(crate) fn started_pane_for_workspace(ws: &Workspace, target: &str) -> Option<(PaneProcess, i64)> {
    let (pane, _) = live_pane_for_workspace(ws, target)?;
    let ticks = crate::proc_util::read_proc_stat(pane.pid)?.start_ticks;
    (pane_matches_live_pid(&pane) && is_process_alive(pane.pid, ticks)).then_some((pane, ticks))
}

/// Bind the immediate post-spawn observation to the pane ID returned by launch,
/// and require that the workspace still resolves that exact pane.
fn started_pane_for_workspace_with_id(
    ws: &Workspace,
    target: &str,
    launched_id: &str,
) -> Option<(PaneProcess, i64)> {
    let (pane, ticks) = started_pane_for_workspace(ws, target)?;
    (pane.id == launched_id).then_some((pane, ticks))
}

/// The pane's process and its start time, for `wait_to_type_after_start` tests.
#[cfg(test)]
pub(crate) fn started_process(target: &str) -> Option<(i64, i64)> {
    let (_, pid) = pane_info(target).filter(|(dead, _)| !dead)?;
    crate::proc_util::read_proc_stat(pid).map(|s| (pid, s.start_ticks))
}

/// Says outside the command's own output that a startup message wasn't sent. It has no prompt text.
fn log_prompt_not_sent(ws: &Workspace, conn: &Connection, peer_id: &str) {
    let summary = format!(
        "{peer_id}'s startup message was not sent, and won't be tried again: {INPUT_REFUSED}, or it wasn't at an empty prompt afterwards. When its prompt is free, run `peerswarm nudge --peer {peer_id} --message \"activate peerswarm\"`"
    );
    let _ = log_event(conn, "peer.prompt_not_sent", peer_id, &summary, None);
    crate::db::append_swarm_log(ws, "WARN", "startup-message", &summary);
}

/// Serialize cooperating PeerSwarm input actions across processes. Keep the
/// file itself (never unlink a live lock); dropping the guard releases it.
/// Only the operator's own keys use this directly. Everything else uses `try_peer_input_lock`.
pub(crate) fn try_raw_peer_input_lock(ws: &Workspace, peer_id: &str) -> Result<Option<PeerInputGuard>> {
    use sha2::{Digest, Sha256};
    if !ws.config.peers.contains_key(peer_id) {
        bail!("unknown peer '{peer_id}'");
    }
    let dir = ws.state_dir.join("work").join("peer-input-locks");
    std::fs::create_dir_all(&dir)?;
    let path = dir.join(format!("{:x}.lock", Sha256::digest(peer_id.as_bytes())));
    let file = std::fs::OpenOptions::new().read(true).write(true).create(true).truncate(false).open(path)?;
    match file.try_lock() {
        Ok(()) => Ok(Some(PeerInputGuard(file))),
        Err(std::fs::TryLockError::WouldBlock) => Ok(None),
        Err(std::fs::TryLockError::Error(e)) => Err(e.into()),
    }
}

pub(crate) fn peer_has_background_work(conn: &Connection, peer_id: &str, screen: &str) -> Result<bool> {
    let active: i64 = conn.query_row(
        "SELECT COUNT(*) FROM subagents WHERE peer_id=?1 AND status='running'",
        params![peer_id], |r| r.get(0),
    )?;
    static BACKGROUND_RE: OnceLock<Regex> = OnceLock::new();
    let marker = BACKGROUND_RE.get_or_init(|| Regex::new(r"(?i)(?:\b[1-9]\d*[ \t]+(?:background[ \t]+(?:tasks?|agents?)|subagents?(?:\(s\))?|(?:local[ \t]+)?agents?|shells?|monitors?)\b|\bsubagents[ \t]+[1-9]\d*\b|subagent running:)").unwrap());
    // Blank rows do not count: a tall window can have many below the footer.
    Ok(active > 0 || screen.lines().rev().filter(|l| !l.trim().is_empty()).take(12).any(|l| {
        // Claude's `· ← 1 agent` footer pill is its cross-session FleetNudgeStore switcher
        // hint (not an in-session background subagent, which renders `N background tasks`,
        // `N local agents`, `N shells`, or `↓ to manage` + `● main` helper rows).
        if l.contains("bypass permissions on") || l.contains("accept edits on") || l.contains("plan mode on") {
            marker.is_match(&l.replace("· ← 1 agent", ""))
        } else {
            marker.is_match(l)
        }
    }))
}

pub(crate) fn grok_prompt_box_inner(line: &str) -> Option<&str> {
    let t = line.trim();
    let inner = t.strip_prefix('│')?.strip_suffix('│')?;
    Some(inner.trim())
}

/// True when a Grok pane row is a background-subagent list entry (`⋅ Subagent <title> ... 30m02s`
/// or `⁙ Subagent <title> ... 4s`). When Grok's main coordinator turn has finished (`Worked for ...`,
/// no `Ctrl+c:cancel`), these rows sit directly above the idle `│ ❯ │` prompt while background
/// subagents continue running.
fn is_grok_bg_subagent_row(line: &str) -> bool {
    let mut parts = line.split_whitespace();
    let Some(_glyph) = parts.next() else {
        return false;
    };
    parts.next() == Some("Subagent")
}

/// True ONLY when Grok's main coordinator turn is actively executing (blocks mail nudges).
fn grok_main_turn_working(line: &str) -> bool {
    let t = line.trim();
    let lower = t.to_ascii_lowercase();
    lower.contains("ctrl+c:cancel")
        || lower.contains("waiting for response")
        || lower.contains("waiting for subagent")
        || t.ends_with("[stop]")
}

/// True when Grok has active main-turn work OR visible running background subagents
/// (used by strict `idle_footer_proven` to refuse account switches / session rotations).
fn grok_row_shows_work(line: &str) -> bool {
    if grok_main_turn_working(line) || is_grok_bg_subagent_row(line) {
        return true;
    }
    let t = line.trim();
    let lower = t.to_ascii_lowercase();
    lower.contains("subagent running:")
        || (t.contains("Subagents ")
            && t.split("Subagents ")
                .nth(1)
                .and_then(|rest| rest.split_whitespace().next())
                .and_then(|n| n.parse::<u32>().ok())
                .is_some_and(|n| n > 0))
}

pub(crate) fn screen_has_empty_prompt(cli: &str, screen: &str) -> bool {
    screen.lines().rev().filter(|l| !l.trim().is_empty()).take(24)
        .find(|l| cli_prompt_line(cli, l))
        .is_some_and(|line| {
            let line = line.trim();
            match cli {
                "claude" => line == "❯" || line.strip_prefix('❯').is_some_and(|s| {
                    let s = s.trim();
                    s.starts_with("Try \"") && s.ends_with('"')
                }),
                "codex" => line == "›" || line == "› Ask Codex to do anything",
                "agy" => matches!(line, "❯" | ">"),
                "grok" => grok_prompt_box_inner(line).is_some_and(|inner| inner == "❯"),
                _ => false,
            }
        })
}

pub(crate) fn cli_prompt_line(cli: &str, line: &str) -> bool {
    let line = line.trim_start();
    match cli {
        "claude" => line.starts_with('❯'),
        "codex" => line.starts_with('›'),
        "agy" => line.starts_with(['❯', '>']),
        "grok" => grok_prompt_box_inner(line).is_some_and(|inner| inner.starts_with('❯')),
        _ => false,
    }
}

/// A blank prompt is not proof that a peer has no active background work.
/// Accept only recognized complete idle footers; unknown/cut-off UI fails
/// closed rather than guessing whether an automatic action is safe.
pub(crate) fn idle_footer_proven(cli: &str, screen: &str) -> bool {
    if !screen_has_empty_prompt(cli, screen) { return false; }
    let lines: Vec<&str> = screen.lines().filter(|l| !l.trim().is_empty()).collect();
    let Some(prompt) = lines.iter().rposition(|l| cli_prompt_line(cli, l)) else { return false; };
    let mut footer: Vec<&str> = lines[prompt + 1..].iter().map(|l| l.trim())
        .filter(|l| !l.chars().all(|c| matches!(c, '─' | '━' | '┄' | '╌' | ' '))).collect();
    if cli == "claude" {
        // Claude renders an optional right-aligned billing-mode badge (`usage credits`,
        // `Now using usage credits`, etc.) either trailing on the permissions line or
        // wrapped onto a single standalone footer line immediately below it.
        if footer.len() >= 2 && is_claude_usage_credits_badge(footer[footer.len() - 1]) {
            footer.pop();
        } else if let Some(last) = footer.last_mut() {
            *last = strip_claude_trailing_usage_credits_badge(last);
        }
    }
    // Claude's optional custom statusLine prints `user@host:/cwd` above the
    // permissions bar and truncates long worktree paths at 80 cols with `…`.
    // Allow `…` only on that standalone absolute-path CWD line, never on the
    // permissions/status footer itself.
    let is_claude_cwd = |l: &str| {
        !l.contains(char::is_whitespace) && !l.contains('·') && l.contains('@') && l.contains(":/")
    };
    let checked_footer = if cli == "claude" && footer.len() >= 2 && is_claude_cwd(footer[0]) {
        &footer[1..]
    } else {
        &footer[..]
    };
    if footer.is_empty() || checked_footer.iter().any(|l| l.ends_with('…') || l.ends_with('·')) && cli != "codex" {
        return false;
    }
    let footer = if cli == "codex" {
        footer.into_iter().fold(String::new(), |mut out, line| {
            if !out.is_empty() { out.push_str(if out.ends_with('·') { " " } else { " · " }); }
            out.push_str(line);
            out
        })
    } else { footer.join(" ") };
    let pieces: Vec<&str> = footer.split('·').map(str::trim).collect();
    match cli {
        "claude" => {
            // Optional cwd line precedes the permissions footer. Do not
            // accept arbitrary suffixes/counters, including interrupt cues.
            let mode = pieces[0].split_whitespace().collect::<Vec<_>>();
            let first = mode.iter().position(|s| s.starts_with('⏵') || *s == "bypass" || *s == "accept" || *s == "plan" || *s == "?");
            let Some(first) = first else { return false; };
            let cwd_ok = mode[0].contains('@') && mode[0].contains(":/");
            if first > 1 || (first == 1 && !cwd_ok) { return false; }
            let mode = mode[first..].join(" ");
            let mode = mode.trim_start_matches('⏵').trim();
            let known = ["bypass permissions on", "accept edits on", "plan mode on", "? for shortcuts"]
                .iter().any(|m| mode == *m || mode == format!("{m} (shift+tab to cycle)"));
            known && pieces[1..].iter().all(|piece| {
                *piece == "shift+tab to cycle" || *piece == "? for shortcuts"
                    || *piece == "← 1 agent" || *piece == "← for agents"
                    || piece.strip_prefix('⧉').is_some_and(|n| n.trim().parse::<u32>().is_ok())
                    || (!piece.contains('…') && is_claude_named_pane_badge(piece))
            })
        }
        "agy" => {
            static MODEL: OnceLock<Regex> = OnceLock::new();
            // agy 1.5.x renders `Gemini 4 Neon` + `0 subagent(s)`; agy 1.6.6+ drops the
            // version number (`Gemini Neon`) and pluralizes (`0 subagents`).
            MODEL.get_or_init(|| Regex::new(r"^\? for shortcuts\s+Gemini(?:\s+\d+(?:\.\d+)?)?\s+(?:Neon|Carbon|Hydrogen)$").unwrap()).is_match(pieces[0])
                && pieces[1..].iter().all(|piece| matches!(*piece, "low" | "medium" | "high" | "xhigh" | "max" | "0 subagent(s)" | "0 subagents"))
        }
        "codex" => {
            static MODEL: OnceLock<Regex> = OnceLock::new();
            if !MODEL.get_or_init(|| Regex::new(r"(?i)^gpt-[a-z0-9.-]+(?:\s+(?:low|medium|high|xhigh|max|ultra))?$").unwrap()).is_match(pieces[0]) || footer.contains('…') || footer.ends_with('·') {
                return false;
            }
            let mut context = false;
            static USAGE_PIECE: OnceLock<Regex> = OnceLock::new();
            let usage = USAGE_PIECE.get_or_init(|| Regex::new(r"(?i)^(?:(?:context|weekly|5h|session)\s+\d+(?:\.\d+)?%\s+left|\d+(?:\.\d+)?[kmbt]?\s+(?:used|out)|⚠\s*\d+\s+warnings?(?:\s+.*)?|main\s+\[[^\]]+\])$").unwrap());
            let safe = pieces[1..].iter().all(|piece| {
                if piece.starts_with("Context ") { context = true; }
                usage.is_match(piece) || piece.starts_with("~/") || piece.starts_with('/')
                    || matches!(*piece, "← for agents" | "? for shortcuts" | "f2 to view")
                    || piece.starts_with("? for shortcuts ") && piece.contains("⚠")
            });
            safe && context
        }
        "grok" => {
            let below: Vec<&str> = lines[prompt + 1..].iter().map(|l| l.trim()).collect();
            let has_box_bottom = below.iter().any(|l| l.starts_with('╰') && l.ends_with('╯'));
            let has_idle_bar = below.iter().any(|l| {
                (l.contains("Shift+Tab:mode") && l.contains("Ctrl+x:shortcuts"))
                    || (l.contains("Grok Build") && l.contains("[unified]"))
            });
            let has_busy_bar = below.iter().any(|l| grok_row_shows_work(l));
            let above_recent = &lines[prompt.saturating_sub(12)..prompt];
            let has_above_work = above_recent.iter().any(|l| grok_row_shows_work(l));
            has_box_bottom && has_idle_bar && !has_busy_bar && !has_above_work
        }
        _ => false,
    }
}

/// For account switching and relaunch ONLY. They restart the CLI, which ends
/// everything it is running, so any helper, shell, monitor or other background
/// work refuses, as does anything not recognized. To read usage, use
/// `usage_read_screen`, which never restarts anything.
pub(crate) fn no_work_to_interrupt_proven(conn: &Connection, peer_id: &str, cli: &str, screen: &str) -> Result<bool> {
    Ok(main_task_idle_proven(cli, screen) && !claude_may_be_working(cli, screen) && !peer_has_background_work(conn, peer_id, screen)?)
}

/// For switching and relaunch ONLY. Claude's footer can miss "esc to interrupt"
/// while it works, so look above its prompt for work too (item #142):
/// - a "✻" line with "…", or a spinner's timer, refuses anywhere on the screen;
/// - any other sign of work that `usage_read_screen` knows, and any other "✻"
///   line, refuses unless a finished line is below it. A running spinner is
///   below the last finished line, so older output can't block a switch forever.
/// That includes "✻ Waiting for 3 background agents to finish". It also refuses
/// in the last 12 lines that are not blank (`peer_has_background_work`), even
/// with a finished line below it: that line may be for a newer turn, and does
/// not show that those agents finished. This only adds reasons to refuse. The
/// finished forms are wider than for reading usage ("5m", hours), because here
/// they only decide where older output starts. They are never a sign of idle.
/// Intentional fail-closed trade-off: if a turn stops for quota/login without
/// printing a finished line and a tool/bullet line ending in "…" (such as
/// "● Reading file…" or "⎿  Running…") remains above the prompt, automatic
/// failover refuses, sends one alert, and leaves manual switching available.
fn claude_may_be_working(cli: &str, screen: &str) -> bool {
    if cli != "claude" { return false; }
    static FINISHED: OnceLock<Regex> = OnceLock::new();
    let finished = FINISHED.get_or_init(|| Regex::new(
        r"^✻ \p{Lu}\p{Ll}+ for (?:\d+h(?: \d+m)?(?: \d+s)?|\d+m(?: \d+s)?|\d+s)(?: · done (?:[1-9]|1[0-2]):[0-5]\d [AP]M)?$").unwrap());
    let lines: Vec<&str> = screen.lines().collect();
    let Some(prompt) = lines.iter().rposition(|l| cli_prompt_line(cli, l)) else { return true; };
    let above = &lines[..prompt];
    let [layout, timer] = claude_work_signs();
    above.iter().any(|l| timer.is_match(l) || l.trim().starts_with('✻') && l.contains('…'))
        || above.iter().rev().take_while(|l| !finished.is_match(l.trim()))
            .any(|l| l.trim().starts_with('✻') || layout.is_match(l))
}

/// The screen part shared by both checks: an empty prompt, a fully recognized
/// idle footer, and no sign of activity, approval or a codex subagent view.
fn main_task_idle_proven(cli: &str, screen: &str) -> bool {
    // Do not let a quota diagnostic short-circuit independent activity and
    // modal detection. This predicate governs terminal input/relaunch, not
    // the informational health status returned to the dashboard.
    let recent: Vec<&str> = screen.lines().filter(|l| !l.trim().is_empty()).collect();
    let recent = &recent[recent.len().saturating_sub(14)..];
    classify_screen_inner(cli, screen, false).0 == "idle"
        && !screen_has_approval_modal(screen)
        && !recent.iter().any(|l| row_shows_work(l))
        && !(cli == "codex" && is_codex_subagent_view(screen))
        && idle_footer_proven(cli, screen)
}

/// Real CLI queued-message counters appear standalone (`  2 queued`, `• 2 queued`),
/// as a delimited status pill (`· 2 queued`, `(2 queued)`, `[2 queued]`), or with
/// `message(s)` (`2 queued messages`). Do not match job/ticket IDs (`#31798 queued`)
/// or ordinary assistant prose (`RTX block 2 queued in #31768`, wrapped `  2 queued)`).
const QUEUED_WORK_RE: &str = concat!(
    r"(?:^\s*(?:[•●·↳│]\s*)?[1-9]\d* queued(?:\s+messages?)?(?:\s*(?:$|[·•|]))",
    r"|[·•|]\s*[1-9]\d* queued(?:\s+messages?)?(?:\s*(?:$|[·•|]))",
    r"|\(\s*[1-9]\d* queued(?:\s+messages?)?\s*\)",
    r"|\[\s*[1-9]\d* queued(?:\s+messages?)?\s*\])"
);

/// A row that shows work, for any CLI. It includes visible helpers and
/// background commands. A usage check removes those it allows first.
pub(crate) fn row_shows_work(row: &str) -> bool {
    static ACTIVE: OnceLock<Regex> = OnceLock::new();
    let active = ACTIVE.get_or_init(|| {
        Regex::new(&format!(
            concat!(
                r"(?i)esc(?:ape)? to (?:cancel|interrupt)|ctrl\+c to interrupt|ctrl\+c:cancel|",
                r"{queued}",
                r"|edit queued messages|↓ to manage|\b[1-9]\d* commands? still running\b|waiting for subagent|subagent running:|\[stop\]$",
                // Non-prose spinner/helper glyphs always indicate active/helper rows:
                r"|^\s*[⠁-⣿✶◯]+\s*(?:Working|Thinking|Considering|Running|Waiting|Generating|Agent\()",
                // `•` and `●` also prefix ordinary assistant prose in Codex/Claude (e.g.
                // `● Waiting on codex's confirmation before deleting.`). Match only real
                // UI shapes: `Agent(`, `Running (`, bare/parenthesized/ellipsis status rows.
                r"|^\s*[•●]+\s*(?:Agent\(|Running\s*\(|(?:Working|Thinking|Considering|Running|Waiting|Generating)(?:\s*(?:$|[…(]|\.\.\.)|.*(?:…|\.\.\.)\s*(?:\(.*)?$))",
                r"|^\s*● \[[0-9]{{1,2}}:[0-9]{{2}}:[0-9]{{2}}\].*\brunning$"
            ),
            queued = QUEUED_WORK_RE,
        ))
        .unwrap()
    });
    active.is_match(row)
}

/// For reading usage ONLY (`/usage` or `/status`), never for switching or
/// relaunch. Background work may be running: a usage read restarts nothing.
/// The main task must still be proven idle.
///
/// Returns the current screen without the background-work text it recognizes,
/// or None to refuse. Two results being equal means that nothing except that
/// text (such as a helper's timer) changed between the two screens.
pub(crate) fn usage_read_screen(cli: &str, screen: &str) -> Option<String> {
    let main = without_known_background_text(cli, screen)?;
    // An old empty prompt line would look to the Escape check like a closed usage screen, and leave it open.
    // codex shows several, and never gets Escape.
    let prompts = main.lines().filter(|l| cli_prompt_line(cli, l) && screen_has_empty_prompt(cli, l)).count();
    ((cli == "codex" || prompts == 1) && main_task_idle_proven(cli, &main) && claude_shows_no_work_above_prompt(cli, &main)
        && !feedback_question_shown(&main)).then_some(main)
}

/// agy's feedback question. It takes the place of the prompt, and a digit answers it.
pub(crate) fn feedback_question_shown(screen: &str) -> bool {
    screen.lines().rev().filter(|l| !l.trim().is_empty()).take(12)
        .any(|l| l.contains("How's the CLI experience so far? Help us improve:"))
}

/// Removes only the background-work text listed here, and only below the
/// prompt. Everything else is left for the strict idle rules to judge, so a
/// form that is not listed still refuses. To accept a new form, add its exact
/// pattern here with a test of a real screen.
fn without_known_background_text(cli: &str, screen: &str) -> Option<String> {
    let lines: Vec<&str> = screen.lines().collect();
    let prompt = lines.iter().rposition(|l| cli_prompt_line(cli, l))?;
    // For agy, a completed turn that launched a background command (e.g. `peerswarm wait`)
    // leaves a collapsed tool summary row `● Running (<cmd>...)` above the prompt box while
    // the active command moves below the prompt box as `● [HH:MM:SS] ... running`. Ignore
    // only that collapsed summary row strictly above the prompt box; active turns still fail
    // `idle_footer_proven` (`esc to cancel`) and braille-spinner checks.
    static AGY_TURN_RUNNING: OnceLock<Regex> = OnceLock::new();
    let agy_turn_running = AGY_TURN_RUNNING.get_or_init(|| Regex::new(r"^\s*● Running \(").unwrap());
    let prompt_box_top = prompt.checked_sub(1).filter(|&i| is_box_rule_line(lines[i])).unwrap_or(prompt);
    let mut out: Vec<String> = lines[..=prompt]
        .iter()
        .enumerate()
        .filter(|&(i, l)| !(cli == "agy" && i < prompt_box_top && agy_turn_running.is_match(l)))
        .map(|(_, l)| l.to_string())
        .collect();
    if cli == "claude" {
        if let Some(below) = claude_idle_with_helper_rows(&lines[prompt + 1..]) {
            out.extend(below);
            return Some(out.join("\n"));
        }
    }
    static AGY_ROW: OnceLock<Regex> = OnceLock::new();
    let agy_row = AGY_ROW.get_or_init(|| Regex::new(concat!(
        // Real rows: item #131 screen, docs/screenshots/phone-consoles.png, and 80x50 live agy panes
        // where the right-hand status column shows "Generating", a truncated status ("Genera...",
        // "Gener...", "Target ..."), or another non-asking step label followed by " · <duration>".
        r"^\s*● Agent\([^:()]+: .+\)(?: · Gemini (?:\d+(?:\.\d+)? )?(?:Neon|Carbon|Hydrogen))?\s{2,}\S[^·\r\n]* · (?:\d+h)?(?:\d+m)?\d+s$",
        // A background command, as in classify_screen.
        r"|^\s*● \[[0-9]{1,2}:[0-9]{2}:[0-9]{2}\] .*\brunning$")).unwrap());
    static AGY_ASKS: OnceLock<Regex> = OnceLock::new();
    let agy_asks = AGY_ASKS.get_or_init(|| Regex::new(r"(?i)approv|permission|your input|needs you|waiting for|\[y/n\]|confirm|question").unwrap());
    static AGY_COUNT: OnceLock<Regex> = OnceLock::new();
    // agy 1.5.x renders `3 subagent(s)`; agy 1.6.6+ renders `1 subagent` / `3 subagents` followed by `/agents`.
    let agy_count = AGY_COUNT.get_or_init(|| Regex::new(r"^(?:1 subagent|(?:[2-9]|[1-9]\d+) subagents|[1-9]\d* subagent\(s\))$").unwrap());
    // A real idle footer (item #141): "... · high · 1 task(s) · /tasks · AI Credits: 17136"
    static AGY_TASKS: OnceLock<Regex> = OnceLock::new();
    let agy_tasks = AGY_TASKS.get_or_init(|| Regex::new(r"^[1-9]\d* task\(s\)$").unwrap());
    static AGY_CREDITS: OnceLock<Regex> = OnceLock::new();
    let agy_credits = AGY_CREDITS.get_or_init(|| Regex::new(r"^AI Credits: (?:[0-9]{1,3}(?:,[0-9]{3})+|[0-9]+)$").unwrap());
    // On 80-col panes when `1 task(s) · /tasks · AI Credits: N` or `3 subagents · /agents · AI Credits: N`
    // fills the right side, agy drops `? for shortcuts` from the left (leaving leading spaces or flush-left
    // `Gemini ...`). Active turns still show `esc to cancel` on the left, so `^\s*Gemini` never matches working.
    static AGY_NARROW_FOOTER: OnceLock<Regex> = OnceLock::new();
    let agy_narrow_footer = AGY_NARROW_FOOTER.get_or_init(|| {
        Regex::new(r"^\s*Gemini(?:\s+\d+(?:\.\d+)?)?\s+(?:Neon|Carbon|Hydrogen)\s*·").unwrap()
    });
    static AGY_MORE: OnceLock<Regex> = OnceLock::new();
    let agy_more = AGY_MORE.get_or_init(|| Regex::new(r"^\s*↓ [1-9]\d* more$").unwrap());
    let mut below_prompt_box = false; // agy's rows come after the line under its prompt, so never inside a draft
    let mut seen_agy_bg_row = false;
    let mut expect_claude_credits_badge = false;
    for line in &lines[prompt + 1..] {
        if cli == "agy" {
            below_prompt_box |= is_box_rule_line(line);
            let trimmed = line.trim_end();
            if below_prompt_box && agy_row.is_match(trimmed) && !agy_asks.is_match(trimmed) {
                seen_agy_bg_row = true;
                continue;
            }
            if below_prompt_box && seen_agy_bg_row && agy_more.is_match(trimmed) {
                seen_agy_bg_row = false;
                continue;
            }
            seen_agy_bg_row = false;
            let is_narrow = below_prompt_box && !line.starts_with("? for shortcuts") && agy_narrow_footer.is_match(line);
            if line.starts_with("? for shortcuts") || is_narrow {
                let mut after_tasks = false; // "/tasks" is accepted only right after the task count
                let mut after_agents = false; // "/agents" is accepted only right after the subagent count
                let mut stripped_any = false;
                let kept_pieces: Vec<&str> = line.split('·').map(str::trim).filter(|piece| {
                    let tasks = below_prompt_box && agy_tasks.is_match(piece);
                    let agents = agy_count.is_match(piece);
                    let listed = tasks
                        || agents
                        || below_prompt_box
                            && ((after_tasks && *piece == "/tasks")
                                || (after_agents && *piece == "/agents")
                                || agy_credits.is_match(piece));
                    after_tasks = tasks;
                    after_agents = agents;
                    if listed {
                        stripped_any = true;
                    }
                    !listed
                }).collect();
                if is_narrow {
                    if stripped_any {
                        out.push(format!("? for shortcuts  {}", kept_pieces.join(" · ")));
                    } else {
                        out.push(line.to_string());
                    }
                } else {
                    out.push(kept_pieces.join(" · "));
                }
                continue;
            }
        }
        if cli == "claude" {
            if expect_claude_credits_badge && !line.trim().is_empty() {
                expect_claude_credits_badge = false;
                if is_claude_usage_credits_badge(line) {
                    continue;
                }
            }
            if is_claude_mode_footer_line(line) {
                let stripped = strip_claude_trailing_usage_credits_badge(line);
                expect_claude_credits_badge = stripped == *line;
                if stripped.contains("bypass permissions on") {
                    // Claude's permissions footer also counts its background work, shows the
                    // idle fleet-switcher badge (`← 1 agent` / `← for agents`), and may show a
                    // named plan/tab badge (`⧉ Hosts cleanup UI increm…`) which can push the
                    // separator right to column 80 and change independently during the stability check.
                    static COUNT: OnceLock<Regex> = OnceLock::new();
                    let count = COUNT.get_or_init(|| Regex::new(r"^(?:[1-9]\d* (?:shells?|local agents?)|← 1 agent|← for agents)$").unwrap());
                    let raw_parts: Vec<&str> = stripped.split('·').map(str::trim).collect();
                    let clipped_named_badge = stripped.chars().count() >= 74
                        && raw_parts.iter().any(|p| is_claude_named_pane_badge(p));
                    let last_idx = raw_parts.len().saturating_sub(1);
                    out.push(
                        raw_parts
                            .into_iter()
                            .enumerate()
                            .filter(|&(i, piece)| {
                                !count.is_match(piece)
                                    && !is_claude_named_pane_badge(piece)
                                    && !(clipped_named_badge
                                        && i == last_idx
                                        && i > 0
                                        && (piece.is_empty()
                                            || piece == "…"
                                            || (piece.starts_with("← ")
                                                && piece.ends_with('…')
                                                && piece.len() <= "← 1 agent…".len())))
                            })
                            .map(|(_, piece)| piece)
                            .collect::<Vec<_>>()
                            .join(" · "),
                    );
                } else {
                    out.push(stripped.to_string());
                }
                continue;
            }
        }
        out.push(line.to_string());
    }
    Some(out.join("\n"))
}

/// Claude's named `⧉ <title>` badge (e.g. `⧉ Hosts cleanup UI increm…`), distinct from the
/// numeric tab-count badge `⧉ 13`. Refuses empty/purely-numeric strings and any interrupt,
/// queue, or approval cues so working/modal text can never masquerade as a badge title.
fn is_claude_named_pane_badge(piece: &str) -> bool {
    let Some(rest) = piece.strip_prefix("⧉ ") else { return false; };
    let rest = rest.trim();
    if rest.is_empty() || rest.chars().all(|c| c.is_ascii_digit()) {
        return false;
    }
    static UNSAFE: OnceLock<Regex> = OnceLock::new();
    let unsafe_re = UNSAFE.get_or_init(|| {
        Regex::new(r"(?i)\besc\b|interrupt|cancel|ctrl\+c|\bqueued\b|approv|permission|your input|needs you|\[y/n\]").unwrap()
    });
    rest.chars().any(|c| c.is_alphanumeric()) && !unsafe_re.is_match(rest)
}

fn is_claude_mode_footer_line(line: &str) -> bool {
    line.contains("bypass permissions on")
        || line.contains("accept edits on")
        || line.contains("plan mode on")
        || line.contains("? for shortcuts")
}

/// Exact right-aligned billing-mode / overage-credit notices Claude Code renders
/// in its status footer (either trailing on the permissions line or wrapped onto
/// its own line right below it). Never matches arbitrary text, interrupt cues,
/// or approval prompts.
fn is_claude_usage_credits_badge(s: &str) -> bool {
    matches!(
        s.trim(),
        "usage credits"
            | "extra usage"
            | "Now using credits"
            | "Now using extra usage"
            | "Now using usage credits"
            | "Now using your usage allocation"
            | "You're now using extra usage"
            | "You're now using usage credits"
            | "You're now using your usage allocation"
    )
}

/// Strip a right-aligned Claude billing-mode badge from the end of a single
/// permissions-footer line. Requires `>= 2` spaces before the exact badge (or
/// 1 space when the line fills an 80-col terminal), non-empty prefix, and never
/// strips after a `·` delimiter.
fn strip_claude_trailing_usage_credits_badge(line: &str) -> &str {
    let trimmed = line.trim_end();
    for badge in [
        "You're now using your usage allocation",
        "You're now using usage credits",
        "You're now using extra usage",
        "Now using your usage allocation",
        "Now using usage credits",
        "Now using extra usage",
        "Now using credits",
        "usage credits",
        "extra usage",
    ] {
        if let Some(prefix) = trimmed.strip_suffix(badge) {
            let trimmed_prefix = prefix.trim_end();
            let spaced_right = prefix.ends_with("  ")
                || (prefix.ends_with(' ') && trimmed.chars().count() >= 76);
            if spaced_right && !trimmed_prefix.is_empty() && !trimmed_prefix.ends_with('·') {
                return trimmed_prefix;
            }
        }
    }
    line
}

/// Claude's idle footer with its list of helpers, from real idle screens:
///   ⏵⏵ bypass permissions on · 14 background tasks · ⧉ 13 · ← 1 agent · ↓ to ma…
///   ⏵⏵ bypass permissions on · 3 shells · ⧉ 13 · ← 1 agent · ↓ to manage
///   ⏵⏵ bypass permissions on · 3 background tasks · ← 1 agent · ↓ to manage
///   ⏵⏵ bypass permissions on · 7 background tasks · ⧉ Hosts cleanup UI increm… ·
///   ● main
///   ◯ general-purpose  Example helper …  4h 38m 4s · ↓ 396.0k tokens
/// On a real working screen, "esc to interrupt" comes where "← 1 agent" is (and when a long
/// named `⧉ <title>…` clips column 80, active turns still show a live spinner above the prompt
/// box which `claude_shows_no_work_above_prompt` strictly refuses).
///   ↓ 9 more
/// Every required part must be there, in this order (`counts` and `⧉ ...` are optional).
/// "↓ 9 more" (item #141) counts helpers that are not shown. It is optional,
/// and only allowed as the very last row, after at least one helper row.
/// KNOWN LIMIT: what those helpers are doing, or asking for, cannot be seen.
/// "● main" also shows while Claude works. It only means that the main view is
/// open, so this alone never proves that Claude is idle.
fn claude_idle_with_helper_rows(below: &[&str]) -> Option<Vec<String>> {
    static MODE: OnceLock<Regex> = OnceLock::new();
    static COUNTS: OnceLock<Regex> = OnceLock::new();
    static PANES: OnceLock<Regex> = OnceLock::new();
    static AGENT: OnceLock<Regex> = OnceLock::new();
    static MANAGE: OnceLock<Regex> = OnceLock::new();
    let mode_re = MODE.get_or_init(|| Regex::new(r"^⏵⏵ bypass permissions on(?: \(shift\+tab to cycle\))?$").unwrap());
    let counts_re = COUNTS.get_or_init(|| Regex::new(r"^(?:[1-9]\d* background tasks?|1 shell|(?:[2-9]|[1-9]\d+) shells)$").unwrap());
    let panes_re = PANES.get_or_init(|| Regex::new(r"^⧉ [1-9]\d*$").unwrap());
    let agent_re = AGENT.get_or_init(|| Regex::new(r"^← 1 agent$").unwrap());
    let manage_re = MANAGE.get_or_init(|| Regex::new(r"^↓ to (?:manage|m…|ma…|man…|mana…|manag…)$").unwrap());
    static ROW: OnceLock<Regex> = OnceLock::new();
    // Real helper rows may include a nested-task badge after the agent name:
    //   ◯ general-purpose       Checking final SM121 m…  3h 51m 1s · ↓ 395.3k tokens
    //   ◯ general-purpose (+1)  Waiting on combined ma… 2h 28m 32s · ↓ 343.0k tokens
    let row = ROW.get_or_init(|| Regex::new(r"^\s*◯ [a-z][a-z0-9:_-]*(?: \(\+[1-9]\d*\))?\s{2,}\S").unwrap());
    static ASKS: OnceLock<Regex> = OnceLock::new();
    let asks = ASKS.get_or_init(|| Regex::new(r"(?i)approv|permission|your input|needs you|\[y/n\]").unwrap());
    let at = below.iter().position(|l| l.contains("bypass permissions on"))?;
    let mode_line = strip_claude_trailing_usage_credits_badge(below[at]);
    let stripped_inline_credits = mode_line != below[at];
    let parts: Vec<&str> = mode_line.split('·').map(str::trim).collect();
    let is_badge = |p: &str| panes_re.is_match(p) || is_claude_named_pane_badge(p);
    let width_clipped = mode_line.chars().count() >= 74;
    let clipped_tail_ok = |tail: &str| {
        tail.is_empty()
            || tail == "…"
            || agent_re.is_match(tail)
            || (tail.starts_with("← ") && tail.ends_with('…') && tail.len() <= "← 1 agent…".len())
    };
    let panes_idx = match parts.len() {
        5 if mode_re.is_match(parts[0])
            && counts_re.is_match(parts[1])
            && is_badge(parts[2])
            && agent_re.is_match(parts[3])
            && manage_re.is_match(parts[4]) => panes_re.is_match(parts[2]).then_some(2),
        4 if mode_re.is_match(parts[0])
            && is_badge(parts[1])
            && agent_re.is_match(parts[2])
            && manage_re.is_match(parts[3]) => panes_re.is_match(parts[1]).then_some(1),
        // Real idle footer without `⧉ N` panes badge (e.g. fresh/post-reboot session):
        //   ⏵⏵ bypass permissions on · 3 background tasks · ← 1 agent · ↓ to manage
        4 if mode_re.is_match(parts[0])
            && counts_re.is_match(parts[1])
            && agent_re.is_match(parts[2])
            && manage_re.is_match(parts[3]) => None,
        // Same without `⧉ N` or task-count piece:
        //   ⏵⏵ bypass permissions on (shift+tab to cycle) · ← 1 agent · ↓ to manage
        3 if mode_re.is_match(parts[0])
            && agent_re.is_match(parts[1])
            && manage_re.is_match(parts[2]) => None,
        // Real 80-col idle footer where a long named `⧉ <title>…` badge fills the row and clips
        // `← 1 agent · ↓ to manage` past column 80:
        //   ⏵⏵ bypass permissions on · 7 background tasks · ⧉ Hosts cleanup UI increm… ·
        4 if width_clipped
            && mode_re.is_match(parts[0])
            && counts_re.is_match(parts[1])
            && is_claude_named_pane_badge(parts[2])
            && clipped_tail_ok(parts[3]) => None,
        3 if width_clipped
            && mode_re.is_match(parts[0])
            && counts_re.is_match(parts[1])
            && is_claude_named_pane_badge(parts[2]) => None,
        3 if width_clipped
            && mode_re.is_match(parts[0])
            && is_claude_named_pane_badge(parts[1])
            && clipped_tail_ok(parts[2]) => None,
        2 if width_clipped
            && mode_re.is_match(parts[0])
            && is_claude_named_pane_badge(parts[1]) => None,
        _ => return None,
    };
    let mut rows = below[at + 1..].iter().filter(|l| !l.trim().is_empty()).peekable();
    if !stripped_inline_credits && rows.peek().is_some_and(|l| is_claude_usage_credits_badge(l)) {
        rows.next();
    }
    if rows.next()?.trim() != "● main" { return None; }
    let mut rows: Vec<_> = rows.collect();
    static MORE: OnceLock<Regex> = OnceLock::new();
    let more = MORE.get_or_init(|| Regex::new(r"^\s*↓ [1-9]\d* more$").unwrap());
    if rows.last().is_some_and(|l| more.is_match(l.trim_end())) { rows.pop(); }
    if rows.is_empty() || !rows.iter().all(|l| row.is_match(l) && !asks.is_match(l)) { return None; }
    let mut kept: Vec<String> = below[..at].iter().map(|l| l.to_string()).collect();
    if let Some(idx) = panes_idx {
        kept.push(format!("  {} · {}", parts[0], parts[idx]));
    } else {
        kept.push(format!("  {}", parts[0]));
    }
    Some(kept)
}

/// Claude keeps an empty prompt while it works, and "esc to interrupt" can be
/// missing or cut off. So look at every visible line above the prompt for its
/// spinner line. A real one, with a notice between it and the prompt:
///   ✻ Newspapering… (8s · ↓ 592 tokens)
///                       ✔ Update installed · restart to apply
///   ─────────────────────────────────── session-name ─
///   ❯
/// The word changes, and other versions may use another symbol or no timer. So
/// this looks for the layout: a symbol, text, "…", then nothing or a bracket.
/// A timer after "…" or before a token count is enough by itself, in case the
/// line wrapped. Refuses if the line above the prompt is not its known rule, or
/// nothing is visible above that. This cannot see work that shows none of these.
///
/// "✻" also starts two lines shown after a turn. Any other "✻" line refuses:
///   ✻ Waiting for 3 background agents to finish   (a real screen; changelog 2.1.152)
///   ✻ Sautéed for 35s · done 4:36 PM · 3 shells still running  (a real screen, item #131;
///                                                 done time and shells suffix are optional)
/// They only say that an earlier turn ended, so they are never a sign of idle:
/// an old one can still be visible while a newer turn works. Switching/relaunch
/// (`claude_may_be_working` and `peer_has_background_work`) still refuses shells.
fn claude_shows_no_work_above_prompt(cli: &str, screen: &str) -> bool {
    if cli != "claude" { return true; }
    let work = claude_work_signs();
    static AFTER_TURN: OnceLock<[Regex; 2]> = OnceLock::new();
    let after_turn = AFTER_TURN.get_or_init(|| [
        r"^✻ Waiting for (?:1 background agent|(?:[2-9]|[1-9]\d{1,2}) background agents) to finish$",
        r"^✻ \p{Lu}\p{Ll}+ for (?:(?:[1-9]|[1-5]\d)m [1-5]?\ds|(?:[1-9]|[1-5]\d)s)(?: · done (?:[1-9]|1[0-2]):[0-5]\d [AP]M)?(?: · (?:1 shell|(?:[2-9]|[1-9]\d+) shells) still running)?$",
    ].map(|r| Regex::new(r).unwrap()));
    let shows_work = |line: &str| {
        let text = line.trim();
        if text.starts_with('✻') { return !after_turn.iter().any(|a| a.is_match(text)); }
        work.iter().any(|w| w.is_match(line))
    };
    static TOP: OnceLock<Regex> = OnceLock::new();
    let top = TOP.get_or_init(|| Regex::new(r"^─{8,}(?: [^─]+ ─+)?$").unwrap());
    let lines: Vec<&str> = screen.lines().filter(|l| !l.trim().is_empty()).collect();
    let Some(prompt) = lines.iter().rposition(|l| cli_prompt_line(cli, l)) else { return false; };
    prompt >= 2 && top.is_match(lines[prompt - 1].trim())
        && !lines[..prompt - 1].iter().any(|l| shows_work(l))
}

/// A spinner line's layout, and its timer. See `claude_shows_no_work_above_prompt`.
fn claude_work_signs() -> &'static [Regex; 2] {
    static WORK: OnceLock<[Regex; 2]> = OnceLock::new();
    WORK.get_or_init(|| [
        r"^\s*[^\w\s❯]\s+\S.*…\s*(?:\(.*)?$",
        r"(?:…\s*\((?:\d+h ?)?(?:\d+m ?)?\d+s\b|\((?:\d+h ?)?(?:\d+m ?)?\d+s · [↑↓])",
    ].map(|r| Regex::new(r).unwrap()))
}

/// For normal nudges ONLY (item #149): must the text not be typed? These are
/// known dangers, by the rules that other checks already use: an approval or
/// trust prompt, agy's feedback question, agy's or Claude's usage screen, and
/// codex's subagent view or status row. A screen that shows none of them may
/// still be unsafe. Unknown footers don't refuse, because missed mail is worse.
/// codex's replies can start with "• Waiting" or say "2 queued", so only a row
/// that ends like its status row is work: "• Working (12s • esc to interrupt)".
fn codex_status_row_working(line: &str) -> bool {
    let trimmed = line.trim_end();
    if trimmed.ends_with("esc to interrupt)") {
        return true;
    }
    // Codex >= 0.179 appends ` · N background terminal(s) running · /ps to …` on the
    // same line right after `• Working (6m 41s • esc to interrupt)`.
    if let Some((before, after)) = trimmed.split_once("esc to interrupt)") {
        let before = before.trim_start();
        let after = after.trim_start();
        if before.starts_with('•')
            && (before.trim_end().ends_with('•') || before.trim_end().ends_with('·'))
            && (after.starts_with('·') || after.starts_with('•'))
        {
            return true;
        }
    }
    false
}

fn nudge_danger(cli: &str, screen: &str) -> bool {
    let codex_works = |screen: &str| screen.lines().rev().filter(|l| !l.trim().is_empty()).take(14)
        .any(codex_status_row_working);
    approval_or_question_shown(screen)
        || cli == "agy" && agy_usage_screen_may_be_open(screen)
        || crate::usage::usage_overlay(cli, screen)
        || cli == "codex" && (is_codex_subagent_view(screen) || codex_works(screen))
}

fn approval_or_question_shown(screen: &str) -> bool {
    screen_has_approval_modal(screen) || feedback_question_shown(screen)
}

/// For normal nudges ONLY, just before the text. It must show no known danger,
/// be idle by the same rule as health, and show no codex draft. codex 0.172.0's
/// placeholder isn't a draft. Claude's grey suggestions can't be told apart
/// from drafts in plain text, so they don't refuse.
fn nudge_text_refused(cli: &str, screen: &str) -> bool {
    let prompt = screen.lines().rev().filter(|l| !l.trim().is_empty()).take(12).find(|l| cli_prompt_line(cli, l));
    let codex_draft = cli == "codex" && prompt.is_some_and(|l|
        !screen_has_empty_prompt(cli, l) && !l.trim_start().trim_start_matches('›').trim_start().starts_with("Ask Codex"));
    let grok_draft = cli == "grok" && prompt.is_some_and(|l| !screen_has_empty_prompt(cli, l));
    nudge_danger(cli, screen) || codex_draft || grok_draft
        || classify_screen(cli, screen).0 != "idle" && !agy_idle_except_bg(cli, screen)
}

/// For normal nudges ONLY. Health calls agy busy for any running row below its
/// prompt (`● [HH:MM:SS] ... running` — timers, `peerswarm job wait`, or
/// background commands/tests). When agy's main coordinator turn has finished
/// and yielded back to an empty `>` prompt, those background rows should NOT
/// block mail nudges. The rest must be idle by the strict rules for
/// `usage_read_screen` (empty prompt, `? for shortcuts` footer, no spinner,
/// draft, asking/approval prompt, or usage overlay), and by health's rule
/// without those background rows. Health, switching, relaunch and Escape don't
/// use this.
fn agy_idle_except_bg(cli: &str, screen: &str) -> bool {
    if cli != "agy" || usage_read_screen(cli, screen).is_none() { return false; }
    static BG_ROW: OnceLock<Regex> = OnceLock::new();
    let bg_row = BG_ROW.get_or_init(|| Regex::new(r"^\s*● \[[0-9]{1,2}:[0-9]{2}:[0-9]{2}\] .*\brunning$").unwrap());
    let lines: Vec<&str> = screen.lines().collect();
    let Some(prompt) = lines.iter().rposition(|l| cli_prompt_line(cli, l)) else { return false; };
    let rest: Vec<&str> = lines
        .iter()
        .enumerate()
        .filter(|&(i, l)| !(i > prompt && bg_row.is_match(l.trim_end())))
        .map(|(_, &l)| l)
        .collect();
    classify_screen(cli, &rest.join("\n")).0 == "idle"
}

/// For normal nudges and the server's catch-up: idle, or an agy that only its
/// background task rows below the prompt make busy. The breaker's age limit
/// skips a busy peer, so this checks it. Otherwise, old mail could cause a
/// nudge after every cooldown, forever. The cooldown and the breaker's message
/// limit apply as usual.
pub(crate) fn idle_for_nudge(ws: &Workspace, health: &PeerHealth) -> bool {
    health.status == "idle"
        || health.cli == "agy"
            && health.status == "busy"
            && health.oldest_unacked_age_secs.unwrap_or(0) < ws.config.health.max_unacked_age_secs
            && matches!(
                resolve_exact_pane_for_workspace(ws, &health.tmux_target),
                Ok(ExactPaneLookup::Found(pane))
                    if !pane.dead
                        && health.pane_pid.is_none_or(|pid| pane.pid == pid)
                        && capture_pane_for_pane(&PaneProcess::from_resolved(&pane, &health.tmux_target), 0)
                            .is_ok_and(|screen| agy_idle_except_bg("agy", &screen))
            )
}

pub(crate) fn screen_has_approval_modal(screen: &str) -> bool {
    let cleaned = strip_ansi(screen);
    let lines: Vec<&str> = cleaned.lines().filter(|l| !l.trim().is_empty()).collect();
    let tail = &lines[lines.len().saturating_sub(14)..];
    static TRUST: OnceLock<Regex> = OnceLock::new();
    let trust = TRUST.get_or_init(|| Regex::new(r"(?i)permission required|allow this tool|approve\?|press enter to confirm").unwrap());
    detect_active_approval_modal(tail).is_some() || tail.iter().any(|l| trust.is_match(l))
}

/// True when an open circuit breaker must still suppress automated nudges.
///
/// Any open breaker blocks nudges except when the peer's live pane is `idle`, not `crashed`,
/// without an active waiter, with unread waking mail, and one of two deadlock-free recovery cases
/// applies:
/// 1. Over-depth inbox burst (`waking_unacked_count >= max_unacked_depth`) that arrived while the
///    peer was busy or in nudge cooldown and has NEVER received a nudge since the oldest unread
///    waking message arrived (`last_nudge_at` is `None` or strictly earlier than
///    `oldest_unacked_created_at`). Allows at most ONE catch-up nudge so a healthy idle peer can
///    drain the burst and auto-close the breaker; once sent (`last_nudge_at >= oldest`), any
///    further nudge while still over-depth stays strictly blocked.
/// 2. Under `max_unacked_depth`, open solely for aged unread waking mail while idle (item #763),
///    and either never nudged or last nudged at least `max_unacked_age_secs` ago.
///
/// Normal cooldown (`nudge_cooldown_secs`) and live screen refusal checks still apply.
pub(crate) fn breaker_blocks_nudge(health: &PeerHealth, cfg: &HealthConfig) -> bool {
    breaker_blocks_nudge_at(health, cfg, chrono::Utc::now())
}

fn breaker_blocks_nudge_at(
    health: &PeerHealth,
    cfg: &HealthConfig,
    now: chrono::DateTime<chrono::Utc>,
) -> bool {
    if health.breaker_state != "open" {
        return false;
    }
    if health.desired_state == "crashed"
        || !health.pane_alive
        || health.waiter_alive
        || health.status != "idle"
        || health.waking_unacked_count <= 0
    {
        return true;
    }
    let last_nudge_dt = match health.last_nudge_at.as_deref() {
        None => None,
        Some(last) => {
            let Ok(dt) = chrono::DateTime::parse_from_rfc3339(last) else {
                return true;
            };
            let dt = dt.with_timezone(&chrono::Utc);
            if dt > now {
                return true;
            }
            Some(dt)
        }
    };
    if health.waking_unacked_count >= cfg.max_unacked_depth {
        let never_nudged_for_backlog = health
            .oldest_unacked_created_at
            .as_deref()
            .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
            .map(|dt| dt.with_timezone(&chrono::Utc))
            .filter(|oldest| *oldest <= now)
            .is_some_and(|oldest| last_nudge_dt.is_none_or(|nudge| nudge < oldest));
        return !never_nudged_for_backlog;
    }
    let nudge_interval_elapsed = last_nudge_dt
        .is_none_or(|dt| (now - dt).num_seconds() >= cfg.max_unacked_age_secs);
    let aged_mail_only_while_idle = health
        .oldest_unacked_age_secs
        .is_some_and(|age| age >= cfg.max_unacked_age_secs)
        && nudge_interval_elapsed;
    !aged_mail_only_while_idle
}

/// The standard nudge. `situations` matches an unsent one with this, so there is only one copy of its wording.
pub(crate) fn default_nudge_text(peer_id: &str, unread: i64) -> String {
    format!("You have {unread} unread peerswarm message(s). Run `peerswarm mail inbox --peer {peer_id} --unread`.")
}

pub fn maybe_nudge_peer(
    ws: &Workspace,
    conn: &Connection,
    peer_id: &str,
    message: Option<&str>,
    force: bool,
) -> Result<NudgeOutcome> {
    let refused = |reason: &str| Ok(NudgeOutcome { peer_id: peer_id.to_string(), nudged: false, reason: reason.to_string() });
    let _input_guard = match peer_input_lock_or_why(ws, conn, peer_id)? {
        Ok(guard) => guard,
        Err(why) => return refused(why),
    };
    // Before any look at the screen, so nothing comes between a look and its key. If it can't be read, wait this time.
    if !force {
        match crate::terminal::may_have_unsent_text(ws, conn, peer_id) {
            Ok(false) => {}
            Ok(true) => return refused(UNSENT_TEXT),
            Err(_) => return refused(CONTROL_UNREADABLE),
        }
    }
    let health = probe_peer_health(ws, conn, peer_id)?;

    if !force {
        if breaker_blocks_nudge(&health, &ws.config.health) {
            return Ok(NudgeOutcome {
                peer_id: peer_id.to_string(),
                nudged: false,
                reason: format!(
                    "circuit breaker is OPEN ({})",
                    health.breaker_reason.unwrap_or_default()
                ),
            });
        }
        if health.waiter_alive {
            return Ok(NudgeOutcome {
                peer_id: peer_id.to_string(),
                nudged: false,
                reason: "peer has an active `peerswarm wait` listener (wakes automatically via SQLite)".to_string(),
            });
        }
        if !health.pane_alive {
            return Ok(NudgeOutcome {
                peer_id: peer_id.to_string(),
                nudged: false,
                reason: "peer tmux pane is not alive".to_string(),
            });
        }
        if !idle_for_nudge(ws, &health) {
            return Ok(NudgeOutcome {
                peer_id: peer_id.to_string(),
                nudged: false,
                reason: format!("peer is '{}' (only idle peers are auto-nudged)", health.status),
            });
        }
        if let Some(last) = &health.last_nudge_at {
            if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(last) {
                let elapsed = (chrono::Utc::now() - dt.with_timezone(&chrono::Utc)).num_seconds();
                if elapsed < ws.config.health.nudge_cooldown_secs as i64 {
                    return Ok(NudgeOutcome {
                        peer_id: peer_id.to_string(),
                        nudged: false,
                        reason: format!(
                            "nudge cooldown active ({}s / {}s)",
                            elapsed, ws.config.health.nudge_cooldown_secs
                        ),
                    });
                }
            }
        }
    }

    if !health.pane_alive {
        bail!("cannot nudge {}: tmux target {} is not running", peer_id, health.tmux_target);
    }

    // Find ONE exact pane ONCE before any nudge checks or keystrokes (#145).
    // Both normal and forced nudges require the exact pane to still be alive with the process
    // that the health check saw; normal nudges additionally refuse copy mode (#149).
    let exact_pane = match resolve_exact_pane_for_workspace(ws, &health.tmux_target)? {
        ExactPaneLookup::Found(pane) => pane,
        ExactPaneLookup::NotFound if !force => return refused(NUDGE_REFUSED),
        ExactPaneLookup::NotFound => bail!("tmux target '{}' not found", health.tmux_target),
        ExactPaneLookup::Ambiguous(msg) => bail!("{msg}"),
    };
    if exact_pane.dead || health.pane_pid != Some(exact_pane.pid) {
        let reason = if force {
            PANE_CHANGED_BEFORE_TEXT
        } else {
            NUDGE_REFUSED
        };
        return refused(reason);
    }
    if !force && exact_pane.in_mode {
        return refused(NUDGE_REFUSED);
    }
    let pane_proc = PaneProcess::from_resolved(&exact_pane, &health.tmux_target);
    let main_view = if health.cli != "codex" {
        true
    } else if !force {
        !codex_subagent_view_proven(&pane_proc)
            || leave_codex_subagent_view_for_pane(&pane_proc, &health.tmux_target, true, || {
                codex_subagent_view_proven(&pane_proc)
            })
    } else {
        // Forced Codex navigation keeps live `%pane_id` + `pane_pid` + container/tag enforcement
        // atomically inside tmux on every Alt+arrow (#145 I8/I12).
        leave_codex_subagent_view_for_pane(&pane_proc, &health.tmux_target, false, || {
            pane_matches_live_pid(&pane_proc)
        })
    };
    if !main_view {
        return Ok(NudgeOutcome {
            peer_id: peer_id.to_string(),
            nudged: false,
            reason: "codex pane is viewing a subagent (direct input disabled) and could not switch back to Main".to_string(),
        });
    }

    let text = message
        .map(str::to_string)
        .unwrap_or_else(|| default_nudge_text(peer_id, health.unacked_count.max(1)));
    let guard = if force {
        TypeGuard::PaneIdentityOnly {
            pane: &pane_proc,
            require_not_in_mode: false,
        }
    } else {
        TypeGuard::NormalNudge {
            cli: health.cli.as_str(),
            pane: &pane_proc,
        }
    };
    let refused = type_line_in_pane(
        &health.tmux_target,
        &text,
        health.cli == "agy",
        guard,
    )?;
    if let Some(reason) = refused {
        if !force && [NO_ENTER, NO_SECOND_ENTER, AGY_USAGE_NO_ENTER, AGY_USAGE_NO_SECOND_ENTER].contains(&reason) {
            // Text was typed, so the usual cooldown applies. nudge_count only counts sent nudges.
            conn.execute("UPDATE peers SET last_nudge_at = ?1 WHERE id = ?2", params![now_iso(), peer_id])?;
            log_event(conn, "peer.nudge_not_sent", peer_id, reason, None)?;
        }
        return Ok(NudgeOutcome { peer_id: peer_id.to_string(), nudged: false, reason: reason.to_string() });
    }

    conn.execute(
        "UPDATE peers SET last_nudge_at = ?1, nudge_count = nudge_count + 1 WHERE id = ?2",
        params![now_iso(), peer_id],
    )?;
    log_event(
        conn,
        "peer.nudge",
        peer_id,
        &format!("Sent tmux nudge to {peer_id}"),
        None,
    )?;

    Ok(NudgeOutcome {
        peer_id: peer_id.to_string(),
        nudged: true,
        reason: "sent tmux idle nudge".to_string(),
    })
}

pub fn reset_breaker(conn: &Connection, peer_id: &str) -> Result<()> {
    let changed = conn.execute(
        "UPDATE peers SET
            breaker_state = 'closed',
            breaker_reason = NULL,
            breaker_tripped_at = NULL,
            status_dismissed_status = NULL,
            status_dismissed_hash = NULL,
            status_dismissed_at = NULL
         WHERE id = ?1",
        params![peer_id],
    )?;
    if changed == 0 {
        bail!("peer '{}' not found", peer_id);
    }
    log_event(
        conn,
        "peer.breaker_reset",
        "operator",
        &format!("Manually reset circuit breaker for {peer_id}"),
        None,
    )?;
    Ok(())
}

const HEARTBEAT_BUSY_MAX_RETRIES: u32 = 6;
const HEARTBEAT_BUSY_MAX_WAIT: Duration = Duration::from_secs(10);

pub fn record_heartbeat(conn: &Connection, peer_id: &str, note: Option<&str>) -> Result<()> {
    let deadline = std::time::Instant::now() + HEARTBEAT_BUSY_MAX_WAIT;
    crate::db::retry_sqlite_busy_bounded(
        HEARTBEAT_BUSY_MAX_RETRIES,
        HEARTBEAT_BUSY_MAX_WAIT,
        crate::db::SQLITE_BUSY_RETRY_BASE,
        crate::db::SQLITE_BUSY_RETRY_MAX,
        || {
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            let _busy_guard = crate::db::BusyTimeoutRefGuard::clamp(conn, remaining);
            let now = now_iso();
            let changed = conn.execute(
                "UPDATE peers SET
                    last_heartbeat_at = ?1,
                    last_seen_at = ?1,
                    note = COALESCE(?2, note),
                    breaker_state = CASE WHEN status NOT IN ('quota_exhausted') THEN 'closed' ELSE breaker_state END
                 WHERE id = ?3",
                params![now, note, peer_id],
            )?;
            if changed == 0 {
                bail!("peer '{}' not found", peer_id);
            }
            Ok(())
        },
    )
}

pub fn set_session_id(ws: &Workspace, conn: &Connection, peer_id: &str, session_id: &str) -> Result<()> {
    let changed = conn.execute(
        "UPDATE peers SET session_id = ?1 WHERE id = ?2",
        params![session_id, peer_id],
    )?;
    if changed == 0 {
        bail!("peer '{}' not found", peer_id);
    }
    let mut store = SessionsStore::load(&ws.sessions_path);
    store.peers.insert(peer_id.to_string(), session_id.to_string());
    store.save(&ws.sessions_path)?;
    Ok(())
}

fn render_shell_command(
    ws: &Workspace,
    peer_id: &str,
    peer: &PeerConfig,
    account: Option<&AccountConfig>,
    worktree: &str,
    argv: &[String],
) -> String {
    let mut parts = Vec::new();
    parts.push(format!(
        "export PEERSWARM_ROOT={}",
        shell_quote(&ws.repo_root.display().to_string())
    ));
    parts.push(format!("export PEERSWARM_PEER={}", shell_quote(peer_id)));
    parts.push(format!(
        "export PEERSWARM_CACHES={}",
        shell_quote(&ws.caches_dir.display().to_string())
    ));
    if let Some(acc) = account {
        parts.push(format!(
            "export PEERSWARM_ACCOUNT={}",
            shell_quote(&acc.id)
        ));
    }
    // Ensure peerswarm binary directory is on PATH inside the pane
    if let Ok(exe) = std::env::current_exe() {
        if let Some(dir) = exe.parent() {
            parts.push(format!(
                "export PATH={}:$PATH",
                shell_quote(&dir.display().to_string())
            ));
        }
    }
    for (k, v) in &peer.env {
        parts.push(format!(
            "export {}={}",
            k,
            shell_quote(&expand_env_value(v))
        ));
    }
    if let Some(acc) = account {
        if !acc.unset_env.is_empty() {
            parts.push(format!("unset {}", acc.unset_env.join(" ")));
        }
        if peer.cli == "grok"
            && !peer.env.contains_key("GROK_HOME")
            && !acc.env.contains_key("GROK_HOME")
        {
            if let Some(ref pdir) = acc.profile_dir {
                if !pdir.trim().is_empty() {
                    parts.push(format!(
                        "export GROK_HOME={}",
                        shell_quote(&expand_env_value(pdir))
                    ));
                }
            }
        }
        for (k, v) in &acc.env {
            parts.push(format!(
                "export {}={}",
                k,
                shell_quote(&expand_env_value(v))
            ));
        }
    }
    if is_test_tmux_isolation_active() {
        parts.push(format!(
            "unset TMUX TMUX_TMPDIR PEERSWARM_TMUX_SOCKET; export {ENV_TEST_TMUX_ISOLATION}=1"
        ));
        if let Some((root, sock)) = current_thread_test_tmux_socket() {
            parts.push(format!(
                "export {ENV_TEST_TMUX_ROOT}={} {ENV_TEST_TMUX_SOCKET}={}",
                shell_quote(&root.display().to_string()),
                shell_quote(&sock.display().to_string())
            ));
        }
    }
    let cmd_str = argv
        .iter()
        .map(|a| shell_quote(a))
        .collect::<Vec<_>>()
        .join(" ");
    let trimmed_wt = worktree.trim();
    if trimmed_wt.is_empty() {
        parts.push(format!("exec {cmd_str}"));
    } else {
        parts.push(format!("cd {} && exec {cmd_str}", shell_quote(trimmed_wt)));
    }
    let inner = parts.join("; ");
    format!("bash -lc {}", shell_quote(&inner))
}

pub fn shell_quote(s: &str) -> String {
    if s.is_empty() {
        return "''".to_string();
    }
    if s.chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '/' | '.' | '_' | '-' | ':' | '=' | '@' | '+'))
    {
        return s.to_string();
    }
    format!("'{}'", s.replace('\'', "'\\''"))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Only the active prompt counts for the retry Enter. A submitted prompt echoed higher up,
    /// above output or blank lines, never does (#303). With a question showing, any prompt line
    /// with the text counts, and the check just before the second Enter refuses it.
    #[test]
    fn only_the_active_prompt_counts_as_unsent() {
        let probe = "example nudge";
        let rule = "─".repeat(40);
        let claude_footer = "  ⏵⏵ bypass permissions on (shift+tab to cycle)";
        let helpers: String = (1..=10)
            .map(|i| format!("  ◯ general-purpose  Helper task #{i} running    10m 0s · ↓ 10.0k tokens\n"))
            .collect();
        let claude = |prompt: &str, below: &str| {
            format!("> example nudge\n\n● Working on it.\n\n{rule}\n{prompt}\n{rule}\n{claude_footer}\n\n  ● main\n{below}")
        };
        // Sent: the echo is above, and the active prompt is empty or shows a ghost suggestion.
        assert!(!active_prompt_still_holds(&claude("❯\u{a0}", ""), probe));
        assert!(!active_prompt_still_holds(&claude("❯ add git branch to the status line", &helpers), probe));
        assert!(!active_prompt_still_holds(&format!("❯ example nudge\n\nDone.\n\n{rule}\n❯\u{a0}\n{rule}\n{claude_footer}\n"), probe));
        let agy = |prompt: &str| format!("> example nudge\n\nDone.\n\n{rule}\n{prompt}\n{rule}\n? for shortcuts\n");
        assert!(!active_prompt_still_holds(&agy(">"), probe));
        assert!(!active_prompt_still_holds("› example nudge\n\n• Working (3s • esc to interrupt)\n\n› \n\n  example model · Context 80% left\n", probe));
        // Unsent: the active prompt holds it, even 16 lines up behind helper rows.
        assert!(active_prompt_still_holds(&claude("❯ example nudge", &helpers), probe));
        assert!(active_prompt_still_holds(&agy("> example nudge"), probe));
        assert!(active_prompt_still_holds("› example nudge\n\n  example model · Context 80% left\n", probe));
        // No prompt in the window: nothing to retry.
        assert!(!active_prompt_still_holds(&format!("❯ example nudge\n{}", "output\n".repeat(22)), probe));
        // A question below the text: its choice is the lowest prompt mark, so the text above still counts.
        let question = " Do you want to proceed?\n ❯ 1. Yes\n   2. No\n Esc to cancel · Tab to amend\n";
        assert!(approval_or_question_shown(question));
        assert!(active_prompt_still_holds(&format!("  Done.\n❯\u{a0}example nudge\n\n{question}"), probe));
        assert!(!active_prompt_still_holds(&format!("  Done.\n❯\u{a0}other text\n\n{question}"), probe));
    }

    #[test]
    fn startup_readiness_rejects_codex_draft_and_wrapped_prompt_matches_tail_probe() {
        let codex_empty = "────────────────────────────────────────────────────────────────────────────────\n› Ask Codex to do anything\n────────────────────────────────────────────────────────────────────────────────\n  GPT-6.3-Astra medium · Context 30% left\n";
        let codex_draft = "────────────────────────────────────────────────────────────────────────────────\n› 4, running_jobs=16, tracked_subagents=3). Immediately run peerswarm activate\n  --peer codex and peerswarm job list --all --peer codex: verify which durable\n  systemd jobs and subagents survived, and resume or respawn any interrupted\n  subagents from their task worktrees/briefs.\n────────────────────────────────────────────────────────────────────────────────\n  GPT-6.3-Astra medium · Context 30% left\n";
        let codex_subagent = "  This sub-agent is controlled by its parent. Direct input is disabled.\n";
        assert!(screen_is_ready_for_startup("codex", codex_empty));
        assert!(!screen_is_ready_for_startup("codex", codex_draft), "unsent draft must not look ready for startup typing");
        assert!(!screen_is_ready_for_startup("codex", codex_subagent));
        assert!(!screen_is_ready_for_startup("codex", ""));

        // Multi-line wrapped recovery prompt with clipped leading prefix still matches via tail probe.
        assert!(active_prompt_still_holds(codex_draft, "task worktrees/briefs."));
        assert!(active_prompt_still_holds(codex_draft, "peerswarm activate --peer codex"));
        assert!(!active_prompt_still_holds(codex_empty, "task worktrees/briefs."));

        // Fresh-rotation kickoff prompt mentions handoff path and session name.
        let p = build_fresh_rotation_kickoff_prompt(
            "codex",
            "codex",
            "cuteafd-codex 2026-12-13 (default)",
            Some(Path::new("/tmp/codex-handoff.md")),
            "session rotation",
        );
        assert!(p.contains("cuteafd-codex 2026-12-13 (default)"));
        assert!(p.contains("/tmp/codex-handoff.md"));
        assert!(p.contains("peerswarm activate --peer codex"));

        // Fresh Codex splash screen with Braille ASCII-art logo above the empty prompt MUST classify
        // as idle (not busy from multi-glyph Braille art!), whereas a single-glyph spinner still classifies busy.
        let codex_splash = concat!(
            "                        ⠈⢿⣿⣿⣦⡀⠈⠙⠿⣿⣿⣿⣿⣄⡀  ⢀⣠⣼⣿⣿  ⣿⣿⡇  ⣿⣿⣿⠇\n",
            "                          ⢻⣿⣿⣿⣷⣦⣀ ⠙⠻⢿⣿⣿⣶⣶⣿⣿⣿⣿⣿  ⣿⣿⡇ ⣠⣿⣿⣿\n",
            "                               ⠉⠙⠛⠛⠛⠛⠿⣿⣿⣿⣿⣿⣿⣿⣿⣿⠿⠋\n",
            "\n",
            "────────────────────────────────────────────────────────────────────────────────\n",
            "› Ask Codex to do anything\n",
            "────────────────────────────────────────────────────────────────────────────────\n",
            "  GPT-6.3-Astra medium · Context 100% left · weekly 77% left · 0 out\n",
            "  ← for agents · ? for shortcuts\n",
        );
        assert_eq!(classify_screen("codex", codex_splash).0, "idle");
        assert!(screen_is_ready_for_startup("codex", codex_splash));
        assert_eq!(classify_screen("claude", "⠋ Thinking...\n❯ \n").0, "busy");
    }

    #[test]
    fn wait_until_pane_ready_ignores_old_codex_prompt_left_in_scrollback_after_respawn() {
        if !tmux_available() {
            return;
        }
        let mut scratch = ScopedTestTmuxSocket::new().unwrap();
        let sess = format!("ps-ut-ready-scrollback-{}", std::process::id());
        scratch.track_session(&sess);
        let init_cmd = "printf '› Ask Codex to do anything\\nContext 30%% left\\n'; for i in $(seq 1 30); do echo ''; done; sleep 30";
        assert!(
            tmux_cmd(&["new-session", "-d", "-s", &sess, "-x", "100", "-y", "24", init_cmd])
                .unwrap()
                .status
                .success()
        );
        thread::sleep(Duration::from_millis(350));
        // Push the old Codex prompt into scrollback, then respawn with a still-booting process
        // that renders nothing on the visible viewport yet.
        assert!(
            tmux_cmd(&["respawn-pane", "-k", "-t", &format!("={sess}:0.0"), "exec sleep 30"])
                .unwrap()
                .status
                .success()
        );
        thread::sleep(Duration::from_millis(200));
        let ready = wait_until_pane_ready(&sess, "codex", 1);
        assert!(
            !ready,
            "wait_until_pane_ready must only inspect visible screen (lines=0), never old prompts in scrollback"
        );
    }

    #[test]
    fn ordinary_owned_pane_resolution_fixture() {
        // Pure parsed metadata, no tmux command or process interaction.
        let row = ["%17", "$3", "ps-demo", "@9", "0", "demo", "0",
            "0", "1234", "0", "80", "24", "workspace|ps-demo",
            "workspace|ps-demo", "coordinator"].join(&TMUX_FIELD_SEP.to_string());
        let pane = parse_tmux_pane_line(&row).expect("valid pane metadata");
        assert_eq!(
            select_exact_pane_from_candidates("ps-demo", Some("workspace|ps-demo"), &[&pane]),
            ExactPaneLookup::Found(pane.clone())
        );
        let identity = PaneIdentity::from_resolved(&pane, "ps-demo:demo");
        assert!(identity.matches_observed("%17", "ps-demo", "demo",
            "workspace|ps-demo", "workspace|ps-demo"));
        assert!(identity.format_conditions().is_some());
        assert_eq!(PaneProcess::from_resolved(&pane, "ps-demo:demo").pid, 1234);
        // Normal graceful restart classification; no process reads or sends.
        let verified = VerifiedPaneProcess {
            pane_id: pane.pane_id.clone(), pid: pane.pid, start_ticks: 123,
            identity, session_id: pane.session_id.clone(), window_id: pane.window_id.clone(),
        };
        assert_eq!(verified.exit_state(&pane, Some(123)), RestartExitState::Waiting);
        let mut exited = pane;
        exited.dead = true;
        assert_eq!(verified.exit_state(&exited, None), RestartExitState::Exited);
    }

    #[test]
    fn ordinary_usage_command_prompt_fixture() {
        assert!(usage_command_at_prompt("claude", "❯ /usage", "/usage"));
        assert!(usage_command_at_prompt("codex", "› /status", "/status"));
        assert!(usage_command_at_prompt("agy", "> /usage", "/usage"));
    }


    /// The usage check, switching and relaunch refuse agy's open usage screen, even when agy looks busy. Once it is
    /// closed, old panel text above the prompt box does not stop the usage check from seeing an idle screen.
    #[test]
    fn agys_open_usage_screen_is_never_idle_and_old_text_is_not_open() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE subagents(peer_id TEXT, status TEXT)").unwrap();
        let rule = "─".repeat(80);
        let footer = "? for shortcuts    Gemini 4 Neon · high";
        let panel = "└ Models & Quota\n\nGEMINI MODELS\n  Weekly Limit Remaining\n  ↑/↓ Scroll · esc Close\n";
        let boxed = format!("{rule}\n>\n{rule}\n");
        let timer = format!("● [10:48:40] 33m timer running\n{rule}\n");
        for status in [footer, "esc to cancel    Gemini 4 Neon · high", "Gemini 4 Neon · high", ""] {
            for rows in ["", timer.as_str()] {
                let open = format!("  Done.\n{boxed}{panel}{rows}{status}\n");
                assert!(agy_usage_screen_may_be_open(&open), "{open}");
                assert_ne!(classify_screen("agy", &open).0, "idle", "{open}");
                assert!(usage_read_screen("agy", &open).is_none(), "a usage check that should be refused: {open}");
                assert!(!no_work_to_interrupt_proven(&conn, "agy", "agy", &open).unwrap(), "a relaunch that should be refused: {open}");
            }
        }
        let closed = format!("  Done.\n{panel}{boxed}{footer}\n");
        assert!(!agy_usage_screen_may_be_open(&closed));
        assert_eq!(classify_screen("agy", &closed).0, "idle");
        assert!(usage_read_screen("agy", &closed).is_some(), "the usage check must see that the screen closed");
        assert!(agy_usage_screen_may_be_open("  text\n  Weekly Limit Remaining\n"), "no box shows, so it is unclear");
        assert!(agy_usage_screen_may_be_open(&format!("{boxed}└ Models & Quota\n> a row, not a prompt\n{timer}{footer}\n")),
            "a row that starts with > is not a prompt box");
        for words in ["See Models & Quota and press esc Close.", "● [10:48:40] grep 'Models & Quota' running", "Loading... the model"] {
            assert!(!agy_usage_screen_may_be_open(&format!("{boxed}{words}\n{footer}\n")), "one phrase in a longer row: {words}");
        }
        assert!(!agy_usage_screen_may_be_open(""), "nothing to read");
        assert_eq!(classify_screen("claude", &format!("❯\n{panel}")).0, "idle", "only agy changes");
    }

    #[test]
    fn test_validate_test_tmux_socket_rejects_unsafe_paths_and_accepts_private_scratch() {
        let short_base = pick_short_scratch_base(&std::env::temp_dir());
        let tmp = tempfile::TempDir::new_in(short_base).unwrap();
        let root = tmp.path().canonicalize().unwrap();

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).unwrap();
        }

        // Valid private scratch socket inside temp dir
        let valid_sock = root.join("s.sock");
        assert_eq!(
            validate_test_tmux_socket(&valid_sock, &root).unwrap(),
            valid_sock
        );

        // Empty / whitespace / relative / parent-traversal / default name
        assert!(validate_test_tmux_socket(Path::new(""), &root).is_err());
        assert!(validate_test_tmux_socket(Path::new("   "), &root).is_err());
        assert!(validate_test_tmux_socket(Path::new("./relative.sock"), &root).is_err());
        assert!(validate_test_tmux_socket(&root.join("../escape.sock"), &root).is_err());
        assert!(validate_test_tmux_socket(&root.join("default"), &root).is_err());

        // Shared /tmp as root must be refused
        assert!(validate_test_tmux_socket(Path::new("/tmp/ps.sock"), Path::new("/tmp")).is_err());

        // Socket outside allowed root must be refused
        let other = tempfile::TempDir::new().unwrap();
        let outside_sock = other.path().canonicalize().unwrap().join("other.sock");
        assert!(validate_test_tmux_socket(&outside_sock, &root).is_err());

        // Default tmux socket dir must be refused
        #[cfg(unix)]
        {
            let uid = unsafe { libc::geteuid() };
            let def = PathBuf::from(format!("/tmp/tmux-{uid}/default"));
            assert!(validate_test_tmux_socket(&def, &root).is_err());
            let def_other = PathBuf::from(format!("/tmp/tmux-{uid}/other.sock"));
            assert!(validate_test_tmux_socket(&def_other, &root).is_err());

            use std::os::unix::{fs::PermissionsExt, net::UnixListener};
            let _listener = UnixListener::bind(&valid_sock).unwrap();
            assert_eq!(validate_test_tmux_socket(&valid_sock, &root).unwrap(), valid_sock);
            // Metadata-only check on two names for the test's own, unconnected endpoint.
            let second_name = root.join("second.sock");
            std::fs::hard_link(&valid_sock, &second_name).unwrap();
            assert!(validate_test_tmux_socket(&second_name, &root).is_err());
            let regular = root.join("regular");
            std::fs::write(&regular, b"").unwrap();
            assert!(validate_test_tmux_socket(&regular, &root).is_err());
            let shared = root.join("shared");
            std::fs::create_dir(&shared).unwrap();
            std::fs::set_permissions(&shared, std::fs::Permissions::from_mode(0o755)).unwrap();
            assert!(validate_test_tmux_socket(&shared.join("test.sock"), &shared).is_err());

            // Symlinked socket inside scratch root must be refused
            let sym = root.join("link.sock");
            std::os::unix::fs::symlink(&def, &sym).unwrap();
            assert!(validate_test_tmux_socket(&sym, &root).is_err());
        }
    }

    /// #195 / #648: on a scratch server, a caller with no locale or with an empty `LC_ALL` before a UTF-8 `LANG` still
    /// reads the pane lookup's `0x1f` fields, and a server a no-locale caller starts gives its panes no `LC_ALL`.
    #[test]
    fn test_tmux_command_finds_panes_without_a_locale_and_leaves_the_pane_environment() {
        let mut scratch = ScopedTestTmuxSocket::new().unwrap();
        scratch.track_session("locale-195");
        let path = std::env::var_os("PATH").unwrap();
        let run = |env: &[(&str, &str)], config: Option<&str>, args: &[&str]| {
            let mut cmd = tmux_command(config, Some(scratch.socket_path()));
            cmd.env_clear().env("PATH", &path).envs(env.iter().copied()).args(args);
            cmd.output().unwrap()
        };
        assert!(run(&[], Some("/dev/null"), &["new-session", "-d", "-s", "locale-195", "sleep 60"]).status.success());
        let global = run(&[], None, &["show-environment", "-g"]);
        assert!(global.status.success(), "{}", String::from_utf8_lossy(&global.stderr));
        let global = String::from_utf8_lossy(&global.stdout);
        assert!(global.lines().any(|l| l.starts_with("PATH=")), "{global}");
        assert!(!global.lines().any(|l| l.starts_with("LC_ALL=")), "{global}");
        for env in [&[][..], &[("LC_ALL", ""), ("LANG", "C.UTF-8")][..]] {
            let out = run(env, None, &["list-panes", "-a", "-F", &pane_format_string()]);
            let panes: Vec<TmuxPane> = String::from_utf8_lossy(&out.stdout).lines().filter_map(parse_tmux_pane_line).collect();
            assert!(panes.iter().any(|p| p.session_name == "locale-195"), "{env:?}: {:?}", String::from_utf8_lossy(&out.stdout));
        }
    }

    #[test]
    fn scratch_tmux_waits_for_kickoff_worker_before_removing_socket() {
        let guard = ScopedTestTmuxSocket::new().unwrap();
        let root = guard.root_dir().to_path_buf();
        let (ready, started) = std::sync::mpsc::channel();
        let observed = Arc::new(AtomicBool::new(false));
        let done = observed.clone();
        let worker_root = root.clone();
        spawn_tmux_worker(move || {
            assert!(resolve_active_test_tmux_socket().unwrap().is_some());
            ready.send(()).unwrap();
            // Wait like a kickoff worker, then prove the private root remains during shutdown.
            while !test_tmux_worker_stopped() {
                thread::sleep(Duration::from_millis(5));
            }
            done.store(worker_root.is_dir(), Ordering::Relaxed);
        });
        started.recv_timeout(Duration::from_secs(5)).unwrap();
        drop(guard);
        assert!(observed.load(Ordering::Relaxed), "worker outlived its scratch root");
        assert!(!root.exists());
    }

    #[test]
    fn test_scoped_test_tmux_socket_creates_and_cleans_up_private_dir() {
        let guard = ScopedTestTmuxSocket::new().unwrap();
        let root = guard.root_dir().to_path_buf();
        let sock = guard.socket_path().to_path_buf();
        assert!(root.is_dir());
        assert!(!sock.exists());
        assert!(sock.starts_with(&root));
        assert!(
            sock.as_os_str().len() <= MAX_TMUX_SOCKET_PATH_BYTES,
            "socket path too long ({}): {}",
            sock.as_os_str().len(),
            sock.display()
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let mode = std::fs::symlink_metadata(&root).unwrap().mode() & 0o7777;
            assert_eq!(mode, 0o700, "scratch socket dir must be 0700");
        }
        assert_eq!(
            resolve_active_test_tmux_socket().unwrap(),
            Some(sock.clone())
        );
        drop(guard);
        assert!(!root.exists(), "unused private scratch dir should be cleaned up on drop");
    }

    #[test]
    fn test_scoped_test_tmux_socket_falls_back_to_short_tmp_when_tmpdir_is_long() {
        let long_tmp = tempfile::TempDir::new().unwrap();
        let long_nested = long_tmp
            .path()
            .join("peerswarm.state/caches/builds/very-long-task-name-1234567890/head/subdir/tmp");
        std::fs::create_dir_all(&long_nested).unwrap();
        assert!(
            long_nested.as_os_str().len() > 80,
            "expected >80-byte nested TMPDIR"
        );
        let guard = ScopedTestTmuxSocket::new_in_base(&long_nested).unwrap();
        let sock = guard.socket_path().to_path_buf();
        assert!(
            sock.as_os_str().len() <= MAX_TMUX_SOCKET_PATH_BYTES,
            "expected short fallback socket path, got {} bytes: {}",
            sock.as_os_str().len(),
            sock.display()
        );
        assert!(
            sock.starts_with("/tmp/ps-tx-") || sock.starts_with(Path::new("/tmp").canonicalize().unwrap().join("ps-tx-").parent().unwrap()),
            "expected fallback under /tmp, got {}",
            sock.display()
        );
        drop(guard);
        assert!(!sock.parent().unwrap().exists());
    }

    const IDLE_FOOTER: &str = "  ⏵⏵ bypass permissions on (shift+tab to cycle)";
    const RULE_64: &str = "────────────────────────────────────────────────────────────────";

    /// Claude's screen with `above` above its empty prompt, then blank rows to fill the window.
    fn claude_screen(rows: usize, above: &str) -> String {
        let text = format!("{above}\n{RULE_64}\n❯\u{a0}\n{RULE_64}\n{IDLE_FOOTER}\n");
        format!("{text}{}", "\n".repeat(rows - text.lines().count()))
    }

    /// #142: switching and relaunch must refuse Claude's spinner, even with nothing in its footer, but not a finished
    /// line, however long that turn took. Old output above a finished line must not block a switch.
    #[test]
    fn strict_check_refuses_claudes_spinner_but_not_a_finished_turn() {
        let tmp = tempfile::TempDir::new().unwrap();
        let conn = crate::db::open_db(&tmp.path().join("test.db")).unwrap();
        let notice = "                         Example notice       ✔ Update installed · restart to apply";
        let tasks: String = (1..=10).map(|n| format!("  ⎿  ☐ Example task {n}\n")).collect();
        for rows in [24, 50] {
            let allowed = |above: &str| no_work_to_interrupt_proven(&conn, "claude", "claude", &claude_screen(rows, above)).unwrap();
            for above in ["✻ Churning… (12s · ↓ 3.1k tokens)".to_string(), "✻ Churning…".to_string(), "✢ Example working… (1m 2s · ↑ 1.2k tokens)".to_string(),
                "◐ Pondering… (3s)".to_string(), "✻ Newspapering (8s · ↓ 592 tokens)".to_string(), "✻ Newspa\npering… (8s · ↓ 592 tokens)".to_string(),
                "● Example tool\n  ⎿  Running…".to_string(), "✻ Example text".to_string(), "✻ Churned for".to_string(), "✻ Churning… for 5m".to_string(),
                format!("✻ Newspapering… (8s · ↓ 592 tokens)\n{notice}"), format!("✻ Newspapering… (8s)\n{}", tasks.trim_end()),
                "✻ Churned for 5m\n✻ Newspapering… (8s)".to_string(), "✻ Churned for 5m\n● Example tool\n  ⎿  Running…".to_string(),
                "✻ Newspapering… (8s)\n✻ Churned for 5m".to_string(),
                "● Reading file…\n  ⎿  You've hit your weekly limit. Please try again later.".to_string()] {
                assert!(!allowed(&above), "{rows} rows: a restart was allowed:\n{above}");
            }
            for above in ["  Done.", "✻ Churned for 5m", "✻ Cooked for 1m 6s", "✻ Worked for 5s", "✻ Exampled for 1h 2m 3s", "✻ Sautéed for 23s · done 6:05 PM",
                "● Example tool…\n  ⎿  Example output…\n✻ Churned for 5m", &format!("✻ Churned for 5m\n{notice}"), "✻ Example text\n✻ Churned for 5m\n  Done.",
                "● Reading file…\n✻ Churned for 5m\nYou've hit your weekly limit. Please try again later."] {
                assert!(allowed(above), "{rows} rows: a finished turn must not block a switch:\n{above}");
            }
        }
    }

    /// #142: the same for agents that Claude still waits for. An old line must not block a switch forever: it stops
    /// counting once it is above the last 12 lines that are not blank, and a finished line is below it. Refuse if unsure.
    #[test]
    fn strict_check_refuses_claude_waiting_for_background_agents() {
        let tmp = tempfile::TempDir::new().unwrap();
        let conn = crate::db::open_db(&tmp.path().join("test.db")).unwrap();
        let allowed = |screen: &str| no_work_to_interrupt_proven(&conn, "claude", "claude", screen).unwrap();
        for line in ["✻ Waiting for 1 background agent to finish", "✻ Waiting for 3 background agents to finish", "✻ Waiting for 12 background agents to finish"] {
            for rows in [24, 50] {
                let with = |lines: usize, end: &str| claude_screen(rows, &format!("{line}\n{}{end}", "  newer output\n".repeat(lines)));
                assert!(!allowed(&claude_screen(rows, line)), "{rows} rows: {line}");
                assert!(!allowed(&with(1, "✻ Churned for 5m")), "{rows} rows: near, with a finished line: {line}");
                assert!(!allowed(&with(12, "  newer output")), "{rows} rows: far, with no finished line: {line}");
                assert!(allowed(&with(12, "✻ Churned for 5m")), "{rows} rows: far, with a finished line, must not block a switch: {line}");
            }
        }
        for cli in ["agy", "codex"] { // shared pattern: it can only refuse more
            assert!(peer_has_background_work(&conn, cli, "  3 background agents\n").unwrap());
        }
    }

    /// #142: what the new Claude rules change on every idle Claude screen saved in these tests, with the old rule
    /// (after the blank-line fix) next to them. Only the screens where Claude waits for agents are newly refused. A
    /// quota or login stop with nothing running can still switch, whether or not a finished line is shown.
    #[test]
    fn strict_check_newly_refuses_only_idle_screens_with_waiting_agents() {
        let tmp = tempfile::TempDir::new().unwrap();
        let conn = crate::db::open_db(&tmp.path().join("test.db")).unwrap();
        let old_pattern = Regex::new(r"(?i)\b[1-9]\d*[ \t]+(?:background[ \t]+tasks?|subagents?(?:\(s\))?|(?:local[ \t]+)?agents?|shells?|monitors?)\b").unwrap();
        let old = |s: &str| main_task_idle_proven("claude", s) && !s.lines().rev().filter(|l| !l.trim().is_empty()).take(12).any(|l| old_pattern.is_match(l));
        let new = |s: &str| no_work_to_interrupt_proven(&conn, "claude", "claude", s).unwrap();
        let plain = "❯ \n────────────────\ntj@raptor:/home/tj/Developer/cuteafd\n⏵⏵ bypass permissions on · ⧉ 8";
        let notice = "                         Example notice       ✔ Update installed · restart to apply";
        let mut idle: Vec<(&str, String)> = vec![
            ("footer sample", plain.to_string()),
            ("footer sample with a suggestion", plain.replace("❯ ", "❯ Try \"write a test\"")),
            ("quota stop, existing sample", format!("You have reached your weekly limit.\n{plain}")),
        ];
        for (name, above) in [
            ("done", "  Done."), ("some output", "  some output"), ("crunched", "  output 14\n✻ Crunched for 23s"),
            ("cooked, after a tool", "● Bash(cd example && git status…)\n  ⎿  … +12 lines (ctrl+o to expand)\n✻ Cooked for 1m 6s"),
            ("sautéed, with a time", "✻ Sautéed for 23s · done 6:05 PM"), ("worked", "✻ Worked for 5s"), ("exampled", "✻ Exampled for 10m 0s · done 12:00 AM"),
            ("churned, minutes only", "✻ Churned for 5m"),
            ("waiting for 1 agent", "✻ Waiting for 1 background agent to finish"),
            ("waiting for 3 agents", &format!("  some output\n✻ Waiting for 3 background agents to finish\n{notice}")),
            ("notice", &format!("  some output\n{notice}")),
            ("quota stop", "You've hit your weekly limit. Please try again later."),
            ("quota stop, then finished", "You've hit your weekly limit. Please try again later.\n✻ Churned for 5m"),
            ("login stop", "Please sign in to continue"),
            ("login stop, then finished", "Please sign in to continue\n✻ Churned for 1h 2m 3s"),
        ] {
            for rows in [24, 50] { idle.push((name, claude_screen(rows, above))); }
        }
        let mut refused: Vec<&str> = Vec::new();
        for (name, screen) in &idle {
            assert!(old(screen), "{name}: the old rule must allow this idle screen, or it proves nothing:\n{screen}");
            if !new(screen) { refused.push(name); }
        }
        refused.dedup();
        eprintln!("RESULT {} idle screens compared; newly refused: {refused:?}", idle.len());
        assert_eq!(refused, ["waiting for 1 agent", "waiting for 3 agents"], "the idle screens that are newly refused");
    }

    /// #142: the check just before the restart, by itself. Even if the screen has not changed since the switch was
    /// decided, work on it must stop the restart, so the pane keeps its process. A finished turn must allow it.
    #[test]
    fn guarded_relaunch_never_restarts_a_working_claude() {
        use std::os::unix::fs::PermissionsExt;
        for (above, restarts) in [("✻ Churning… (12s · ↓ 3.1k tokens)", false), ("✻ Waiting for 1 background agent to finish", false),
            ("✻ Waiting for 3 background agents to finish", false), ("✻ Churned for 5m", true)] {
            for rows in ["24", "50"] {
                let mut scratch = ScopedTestTmuxSocket::new().unwrap();
                scratch.preflight_start_scratch_server("guarded-relaunch-sentinel").unwrap();
                let tmp = tempfile::TempDir::new().unwrap();
                let root = tmp.path();
                let cli = root.join("fake-claude.sh");
                std::fs::write(&cli, "#!/bin/sh\nexec sleep 60\n").unwrap();
                std::fs::set_permissions(&cli, std::fs::Permissions::from_mode(0o755)).unwrap();
                std::fs::write(root.join("peerswarm.toml"), format!(
                    "[project]\nname = \"guarded\"\nintegration_branch = \"dev\"\nstate_dir = \"peerswarm.state\"\nmaster = \"claude\"\n\n[tmux]\nlayout = \"sessions\"\nsession_name = \"guarded\"\n\n[peers.claude]\ncli = \"claude\"\nvendor = \"anthropic\"\nmodel = \"opus\"\nexecutable = \"{}\"\n",
                    cli.display())).unwrap();
                let ws = Workspace::discover(Some(root)).unwrap();
                crate::state::init_workspace(&ws, true).unwrap();
                let conn = crate::db::open_workspace_db(&ws).unwrap();
                let target = ws.tmux_target_for("claude");
                scratch.track_session(&target);
                let screen = root.join("screen");
                std::fs::write(&screen, claude_screen(20, above).trim_end()).unwrap();
                let created_out = tmux_cmd(&[
                    "new-session", "-d", "-P", "-F", "#{session_id}\x1f#{window_id}\x1f#{pane_id}",
                    "-x", "80", "-y", rows, "-s", &target, &format!("cat '{}'; exec sleep 60", screen.display()),
                ]).unwrap();
                assert!(created_out.status.success());
                let created = parse_created_pane(&created_out.stdout, "guarded-relaunch").unwrap();
                let scoped = scoped_target_tag(&ws, &target);
                tag_managed_pane(&created.pane_id, &created.session_id, &created.window_id, &scoped, true, None).unwrap();
                thread::sleep(Duration::from_millis(500));
                let (pane_proc, _) = live_pane_for_workspace(&ws, &target).unwrap();
                let seen = capture_pane_for_pane(&pane_proc, 0).unwrap();
                assert!(seen.contains(above), "{seen}");
                let before = pane_info(&target).unwrap();
                let evidence = GuardedRelaunchEvidence { pane: pane_proc, screen: seen };
                let restarted = relaunch_peer_with_active_account_guarded(&ws, &conn, "claude", Some(&evidence)).unwrap();
                assert_eq!((restarted, pane_info(&target).unwrap() != before), (restarts, restarts), "{rows} rows: {above}");
            }
        }
    }

    /// #142: the same screen must give the same answer in a 24-row and a 50-row window, where most rows below the
    /// footer are blank, and blank rows must never push a line out of the 12 that are read. Its text is made up.
    #[test]
    fn blank_rows_never_hide_background_work() {
        let tmp = tempfile::TempDir::new().unwrap();
        let conn = crate::db::open_db(&tmp.path().join("test.db")).unwrap();
        let found = |screen: &str| peer_has_background_work(&conn, "claude", screen).unwrap();
        let output: String = (1..=14).map(|n| format!("  output {n}\n")).collect();
        let rule = "─".repeat(64);
        let screen = format!("{output}✻ Crunched for 23s · 2 shells still running\n{rule}\n❯\u{a0}\n{rule}\n  ⏵⏵ bypass permissions on (shift+tab to cycle)\n");
        for rows in [24, 50] {
            let padded = format!("{screen}{}", "\n".repeat(rows - screen.lines().count()));
            assert_eq!(padded.lines().count(), rows);
            assert!(found(&padded), "{rows} rows: the shells were missed");
            assert!(!no_work_to_interrupt_proven(&conn, "claude", "claude", &padded).unwrap(), "{rows} rows: a restart was allowed");
            let idle = padded.replace(" · 2 shells still running", "");
            assert!(no_work_to_interrupt_proven(&conn, "claude", "claude", &idle).unwrap(), "{rows} rows: only the shells may refuse");
        }
        for at in 0..13 {
            for (blank, count) in [("\n", 0), ("\n", 1), ("  \n", 5), ("\n", 40)] {
                let gap = blank.repeat(count);
                let text: String = (0..13).rev().map(|n| format!("{}\n{gap}", if n == at { "2 shells" } else { "text" })).collect();
                assert_eq!(found(&text), at < 12, "line {at} from the bottom, {count} blank rows after each line");
            }
        }
    }

    /// #148: a child process that another thread is starting has a copy of the lock's file until it runs its program. That
    /// must not keep a dropped lock, also after an error or a panic. First with a child that is held there, then with ordinary
    /// ones.
    #[test]
    fn input_lock_is_free_as_soon_as_its_guard_is_dropped() {
        use std::os::unix::process::CommandExt;
        use std::sync::atomic::{AtomicBool, Ordering};
        let tmp = tempfile::TempDir::new().unwrap();
        let root = tmp.path();
        std::fs::write(root.join("peerswarm.toml"), "[project]\nname = \"lock\"\nintegration_branch = \"dev\"\nstate_dir = \"peerswarm.state\"\nmaster = \"codex\"\n\n[peers.codex]\ncli = \"codex\"\nvendor = \"openai\"\nmodel = \"example\"\n").unwrap();
        let ws = Workspace::discover(Some(root)).unwrap();
        crate::state::init_workspace(&ws, true).unwrap();

        for how in ["drop", "error", "panic"] {
            let forked = root.join(format!("forked-{how}"));
            let guard = try_raw_peer_input_lock(&ws, "codex").unwrap().expect("nobody has the lock");
            let child = {
                let path = std::ffi::CString::new(forked.to_str().unwrap()).unwrap();
                thread::spawn(move || {
                    let mut cmd = std::process::Command::new("true");
                    // SAFETY: runs in the child between fork and exec. creat, close and usleep are async-signal-safe.
                    unsafe { cmd.pre_exec(move || { libc::close(libc::creat(path.as_ptr(), 0o600)); libc::usleep(900_000); Ok(()) }); }
                    cmd.status().unwrap()
                })
            };
            let started = std::time::Instant::now();
            while !forked.exists() {
                assert!(started.elapsed() < Duration::from_secs(10), "no child was started");
                thread::sleep(Duration::from_millis(5));
            }
            assert!(try_raw_peer_input_lock(&ws, "codex").unwrap().is_none(), "the lock must be held until its guard is dropped");
            match how {
                "drop" => drop(guard),
                "error" => assert!((|| -> Result<()> { let _guard = guard; bail!("example error") })().is_err()),
                _ => assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| { let _guard = guard; panic!("example panic, expected") })).is_err()),
            }
            let free = try_raw_peer_input_lock(&ws, "codex").unwrap().is_some();
            let held_child = !child.is_finished();
            assert!(child.join().unwrap().success());
            println!("LOCK after {how}: child still there={held_child}, free={free}");
            assert!(held_child, "{how}: the child had already run its program, so this proves nothing");
            assert!(free, "{how}: a dropped lock was still held");
        }

        let stop = AtomicBool::new(false);
        let missed = thread::scope(|s| {
            for _ in 0..8 {
                s.spawn(|| while !stop.load(Ordering::Relaxed) { std::process::Command::new("true").status().unwrap(); });
            }
            let missed = (0..20_000).filter(|_| try_raw_peer_input_lock(&ws, "codex").unwrap().is_none()).count();
            stop.store(true, Ordering::Relaxed);
            missed
        });
        println!("LOCK with ordinary children: {missed} of 20000 tries found it still locked");
        assert_eq!(missed, 0, "a dropped lock was still held");
    }

    #[test]
    fn exact_pane_lookup_fails_closed_on_missing_prefix_and_ambiguous_targets() {
        assert!(tmux_available(), "tmux is required for private-socket exact target tests");
        let mut guard = ScopedTestTmuxSocket::new().unwrap();
        guard.preflight_start_scratch_server("exact-sentinel").unwrap();
        let sock = guard.socket_path().to_path_buf();
        let run_raw = |args: &[&str]| {
            Command::new("tmux")
                .env_remove("TMUX")
                .env_remove("TMUX_TMPDIR")
                .arg("-S")
                .arg(&sock)
                .args(args)
                .output()
                .unwrap()
        };
        // tmux renames an unnamed window after its running command (`tmux` -> `sleep` about 0.6 s in), which races the
        // window name the guarded commands compare (#209). Windows on this scratch server keep the name they start with.
        for opt in ["automatic-rename", "allow-rename"] {
            assert!(run_raw(&["set-option", "-g", "-w", opt, "off"]).status.success(), "{opt}");
        }

        // --- 1. Windows layout: missing window + prefix-similar window ---
        guard.track_session("ps");
        assert!(run_raw(&["new-session", "-d", "-x", "80", "-y", "24", "-s", "ps", "-n", "agy", "printf 'AGY_MARKER\\n'; sleep 60"]).status.success());
        assert!(run_raw(&["new-window", "-d", "-t", "ps", "-n", "claude-helper", "printf 'HELPER_MARKER\\n'; sleep 60"]).status.success());
        thread::sleep(Duration::from_millis(200));

        let agy_pane = require_exact_pane("ps:agy").unwrap();
        let helper_pane = require_exact_pane("ps:claude-helper").unwrap();
        assert_eq!(agy_pane.session_name, "ps");
        assert_eq!(agy_pane.window_name, "agy");
        assert_eq!(helper_pane.window_name, "claude-helper");

        // Bypass sanity check: raw tmux display-message on missing `ps:claude` exits 0 and matches another pane!
        let raw_missing = run_raw(&["display-message", "-p", "-t", "ps:claude", "#{pane_dead}:#{pane_pid}"]);
        assert!(raw_missing.status.success(), "expected raw display-message to fall back with exit 0");
        let raw_pid: i64 = String::from_utf8_lossy(&raw_missing.stdout)
            .trim()
            .split_once(':')
            .unwrap()
            .1
            .parse()
            .unwrap();
        assert!(
            raw_pid == agy_pane.pid || raw_pid == helper_pane.pid,
            "expected raw display-message to return another window's pid, got {raw_pid}"
        );

        // Guarded exact lookups fail closed as NotFound
        assert_eq!(resolve_exact_pane("ps:claude").unwrap(), ExactPaneLookup::NotFound);
        assert_eq!(resolve_exact_pane("ps:dashboard").unwrap(), ExactPaneLookup::NotFound);
        assert!(pane_info("ps:claude").is_none());
        assert!(pane_ready_for_keys("ps:claude").is_none());
        assert!(live_pane("ps:claude").is_none());
        assert!(capture_pane("ps:claude", 20).is_err());
        assert!(capture_pane_ansi("ps:claude", 20).is_err());
        assert!(send_tmux_line("ps:claude", "BAD").is_err());
        assert!(send_tmux_key("ps:claude", "Enter").is_err());
        assert!(resize_exact_window("ps:claude", 80, 50).is_err());

        // Splitting an untagged window makes it ambiguous -> fail closed
        assert!(run_raw(&["split-window", "-d", "-t", &agy_pane.pane_id, "sleep 60"]).status.success());
        assert!(matches!(resolve_exact_pane("ps:agy").unwrap(), ExactPaneLookup::Ambiguous(_)));
        assert!(pane_info("ps:agy").is_none());
        assert!(live_pane("ps:agy").is_none());
        assert!(capture_pane("ps:agy", 20).is_err());
        assert!(send_tmux_line("ps:agy", "BAD").is_err());
        assert!(resize_exact_window("ps:agy", 80, 50).is_err());

        // Tagging the original pane disambiguates cleanly
        tag_managed_pane(&agy_pane.pane_id, &agy_pane.session_id, &agy_pane.window_id, "ps:agy", false, None).unwrap();
        assert_eq!(require_exact_pane("ps:agy").unwrap().pane_id, agy_pane.pane_id);

        // --- 2. Sessions layout: prefix-similar session + extra selected window ---
        guard.track_session("ps-claude-helper");
        assert!(run_raw(&["new-session", "-d", "-x", "80", "-y", "24", "-s", "ps-claude-helper", "printf 'SESS_HELPER\\n'; sleep 60"]).status.success());
        thread::sleep(Duration::from_millis(200));

        // Bypass sanity check: raw has-session, display-message, and even `list-panes -t =ps-claude` match `ps-claude-helper`!
        assert!(run_raw(&["has-session", "-t", "ps-claude"]).status.success());
        let raw_list = run_raw(&["list-panes", "-t", "=ps-claude", "-F", "#{session_name}"]);
        assert!(raw_list.status.success());
        assert_eq!(String::from_utf8_lossy(&raw_list.stdout).trim(), "ps-claude-helper");

        // Guarded exact lookups return NotFound
        assert!(find_exact_session("ps-claude").unwrap().is_none());
        assert_eq!(resolve_exact_pane("ps-claude").unwrap(), ExactPaneLookup::NotFound);
        assert!(pane_info("ps-claude").is_none());
        assert!(live_pane("ps-claude").is_none());
        assert!(capture_pane("ps-claude", 20).is_err());
        assert!(send_tmux_line("ps-claude", "BAD").is_err());
        assert!(resize_exact_window("ps-claude", 80, 50).is_err());

        // Create untagged `ps-claude` with a second selected window -> raw capture hits window 1, exact lookup fails closed
        guard.track_session("ps-claude");
        let created_out = run_raw(&["new-session", "-d", "-x", "80", "-y", "24", "-P", "-F", "#{session_id}\x1f#{window_id}\x1f#{pane_id}", "-s", "ps-claude", "printf 'REAL_COORD_PANE\\n'; sleep 60"]);
        assert!(created_out.status.success());
        let created = parse_created_pane(&created_out.stdout, "test new-session").unwrap();
        let extra_out = run_raw(&["new-window", "-P", "-F", "#{session_id}\x1f#{window_id}\x1f#{pane_id}", "-t", &created.session_id, "-n", "extra", "printf 'DECOY_SELECTED_WINDOW\\n'; sleep 60"]);
        assert!(extra_out.status.success());
        let extra = parse_created_pane(&extra_out.stdout, "test new-window").unwrap();
        assert!(run_raw(&["select-window", "-t", &extra.window_id]).status.success());
        thread::sleep(Duration::from_millis(250));

        // Bypass sanity check: raw capture-pane on `ps-claude` reads the selected decoy window!
        let raw_cap = run_raw(&["capture-pane", "-p", "-t", "ps-claude"]);
        assert!(String::from_utf8_lossy(&raw_cap.stdout).contains("DECOY_SELECTED_WINDOW"));

        // Untagged multi-window session fails closed as Ambiguous
        assert!(matches!(resolve_exact_pane("ps-claude").unwrap(), ExactPaneLookup::Ambiguous(_)));
        assert!(pane_info("ps-claude").is_none());
        assert!(capture_pane("ps-claude", 20).is_err());
        assert!(send_tmux_line("ps-claude", "BAD").is_err());
        assert!(resize_exact_window("ps-claude", 90, 40).is_err());

        // Tagging the coordinator pane resolves ONLY the coordinator pane even while `extra` stays selected
        tag_managed_pane(&created.pane_id, &created.session_id, &created.window_id, "ps-claude", true, None).unwrap();
        let resolved = require_exact_pane("ps-claude").unwrap();
        assert_eq!(resolved.pane_id, created.pane_id);
        let screen = capture_pane("ps-claude", 20).unwrap();
        assert!(screen.contains("REAL_COORD_PANE"), "got:\n{screen}");
        assert!(!screen.contains("DECOY_SELECTED_WINDOW"), "got:\n{screen}");

        // Resizing targets ONLY the coordinator window, not `extra`
        resize_exact_window("ps-claude", 92, 44).unwrap();
        let coord_after = require_exact_pane(&created.pane_id).unwrap();
        let extra_after = require_exact_pane(&extra.pane_id).unwrap();
        assert_eq!((coord_after.width, coord_after.height), (92, 44));
        assert_ne!((extra_after.width, extra_after.height), (92, 44));

        // Killing the coordinator window in a managed session leaves ONLY untagged `extra` -> NotFound (never hijacks `extra`)
        assert!(run_raw(&["kill-window", "-t", &created.window_id]).status.success());
        assert_eq!(resolve_exact_pane("ps-claude").unwrap(), ExactPaneLookup::NotFound);
        assert!(pane_info("ps-claude").is_none());
        assert!(capture_pane("ps-claude", 20).is_err());
    }

    #[test]
    fn linked_window_and_connection_errors_and_tag_failures_review497() {
        assert!(tmux_available(), "tmux is required for private-socket review #497 tests");

        // Finding 3 & R2 Finding 6: anchored absent-server stderr vs unreachable-server / hostile socket paths
        assert!(tmux_no_server_stderr("no server running on /tmp/x/s.sock"));
        assert!(tmux_no_server_stderr("no sessions\n"));
        assert!(tmux_no_server_stderr("error connecting to /tmp/x/s.sock (No such file or directory)"));
        assert!(tmux_no_server_stderr("error connecting to /tmp/x/s.sock (Connection refused)"));
        assert!(!tmux_no_server_stderr("error connecting to /tmp/x/s.sock (Permission denied)"));
        assert!(!tmux_no_server_stderr("error connecting to /tmp/x/s.sock (Not a directory)"));
        assert!(!tmux_no_server_stderr("error connecting to /tmp/x/s.sock (Operation not permitted)"));
        assert!(
            !tmux_no_server_stderr(
                "error connecting to /tmp/no sessions/no server running/(No such file or directory)/s.sock (Permission denied)"
            ),
            "hostile socket path containing absent-server phrases must NOT mask Permission denied"
        );
        assert!(tmux_target_gone_stderr("can't find pane: %99\n"));
        assert!(!tmux_target_gone_stderr("error connecting to /tmp/can't find session/s.sock (Permission denied)"));

        let mut guard = ScopedTestTmuxSocket::new().unwrap();
        guard.preflight_start_scratch_server("r497-sentinel").unwrap();
        let sock = guard.socket_path().to_path_buf();
        let run_raw = |args: &[&str]| {
            Command::new("tmux")
                .env_remove("TMUX")
                .env_remove("TMUX_TMPDIR")
                .arg("-S")
                .arg(&sock)
                .args(args)
                .output()
                .unwrap()
        };

        // Finding 2: linked window appears twice in `list-panes -a` with the same `%pane_id`,
        // yet `%N` lookup, capture, and send MUST resolve cleanly by pane identity!
        guard.track_session("link-a");
        guard.track_session("link-b");
        let a_out = run_raw(&[
            "new-session",
            "-d",
            "-P",
            "-F",
            "#{session_id}\x1f#{window_id}\x1f#{pane_id}",
            "-s",
            "link-a",
            "-n",
            "agy",
            "printf 'LINKED_WIN_MARKER\\n'; while IFS= read -r l; do printf 'ECHO:%s\\n' \"$l\"; done",
        ]);
        assert!(a_out.status.success());
        let a_pane = parse_created_pane(&a_out.stdout, "link-a").unwrap();
        assert!(run_raw(&["new-session", "-d", "-s", "link-b", "sleep 60"]).status.success());
        assert!(run_raw(&["link-window", "-s", &a_pane.window_id, "-t", "=link-b"]).status.success());
        thread::sleep(Duration::from_millis(250));

        let raw_rows = list_all_panes()
            .unwrap()
            .into_iter()
            .filter(|p| p.pane_id == a_pane.pane_id)
            .count();
        assert_eq!(raw_rows, 2, "expected linked window to emit 2 rows in list-panes -a");

        assert!(matches!(resolve_exact_pane(&a_pane.pane_id).unwrap(), ExactPaneLookup::Found(p) if p.pane_id == a_pane.pane_id));
        assert!(matches!(resolve_exact_pane("link-a:agy").unwrap(), ExactPaneLookup::Found(p) if p.pane_id == a_pane.pane_id));
        assert!(pane_info(&a_pane.pane_id).is_some());
        let cap = capture_pane(&a_pane.pane_id, 20).unwrap();
        assert!(cap.contains("LINKED_WIN_MARKER"), "got:\n{cap}");
        send_tmux_line(&a_pane.pane_id, "LINKED_PING").unwrap();
        thread::sleep(Duration::from_millis(250));
        assert!(capture_pane(&a_pane.pane_id, 20).unwrap().contains("ECHO:LINKED_PING"));

        // Finding 6 & R2 Finding 1: ownership tag write failures propagate and roll back ONLY tags
        // added by THIS call without clobbering a pre-existing pane tag!
        assert!(
            tag_managed_pane("%999999", "$999999", "@999999", "link-a:agy", false, None).is_err(),
            "missing pane tag write must fail"
        );
        assert!(
            tag_managed_pane(&a_pane.pane_id, "$999999", "@999999", "link-a:agy", true, None).is_err(),
            "failed container tag write must propagate error"
        );
        let after_rollback = require_exact_pane(&a_pane.pane_id).unwrap();
        assert!(
            after_rollback.owner_tag.is_empty(),
            "pane tag added by this call must be rolled back when container tag write fails, got '{}'",
            after_rollback.owner_tag
        );

        // Pre-existing pane tag MUST NOT be clobbered when a subsequent container tag write fails!
        assert!(run_raw(&["set-option", "-p", "-t", &a_pane.pane_id, PEERSWARM_TARGET_OPT, "link-a:agy"]).status.success());
        assert!(
            tag_managed_pane(&a_pane.pane_id, "$999999", "@999999", "link-a:agy", true, Some("link-a:agy")).is_err()
        );
        let preserved = require_exact_pane(&a_pane.pane_id).unwrap();
        assert_eq!(
            preserved.owner_tag, "link-a:agy",
            "pre-existing pane tag must be preserved when container tag write fails"
        );
        // And if prior tag was different, rollback restores the prior value!
        assert!(
            tag_managed_pane(&a_pane.pane_id, "$999999", "@999999", "link-b:agy", true, Some("link-a:agy")).is_err()
        );
        let restored = require_exact_pane(&a_pane.pane_id).unwrap();
        assert_eq!(
            restored.owner_tag, "link-a:agy",
            "prior pane tag must be restored when container tag write fails"
        );

        // Finding 3 & R2 Finding 4 (live socket): Permission denied on tmux socket propagates as Err
        // (skip only when running as root / CAP_DAC_OVERRIDE where the kernel bypasses 000 perms).
        #[cfg(unix)]
        if unsafe { libc::geteuid() } != 0 {
            use std::os::unix::fs::PermissionsExt;
            use std::os::unix::net::UnixStream;
            let orig_mode = std::fs::metadata(&sock).unwrap().permissions().mode();
            std::fs::set_permissions(&sock, std::fs::Permissions::from_mode(0o000)).unwrap();
            let dac_enforced = matches!(
                UnixStream::connect(&sock),
                Err(ref e) if e.kind() == std::io::ErrorKind::PermissionDenied
            );
            let (sess_err, pane_err, resolve_err) = if dac_enforced {
                (list_all_sessions(), list_all_panes(), resolve_exact_pane("link-a:agy"))
            } else {
                (Ok(Vec::new()), Ok(Vec::new()), Ok(ExactPaneLookup::NotFound))
            };
            std::fs::set_permissions(&sock, std::fs::Permissions::from_mode(orig_mode)).unwrap();
            if dac_enforced {
                assert!(
                    sess_err.as_ref().is_err_and(|e| e.to_string().contains("Permission denied")),
                    "Permission denied on socket must propagate in list_all_sessions, got {sess_err:?}"
                );
                assert!(
                    pane_err.as_ref().is_err_and(|e| e.to_string().contains("Permission denied")),
                    "Permission denied on socket must propagate in list_all_panes, got {pane_err:?}"
                );
                assert!(
                    resolve_err.as_ref().is_err_and(|e| e.to_string().contains("Permission denied")),
                    "Permission denied on socket must propagate in resolve_exact_pane, got {resolve_err:?}"
                );
            }
        }
    }

    #[test]
    fn review546_i1_i2_i4_i5_i6_hardening() {
        // --- [I5] Strict legacy launcher statement & env validation ---
        let valid = parse_saved_launcher_invocation(
            "bash -lc 'export PEERSWARM_ROOT=\"/repo/a\"; export PEERSWARM_PEER=codex; unset CLAUDECODE; cd \"/repo/a\" && exec \"/usr/local/bin/codex\" --yolo'",
        )
        .expect("standard PeerSwarm launcher form must parse");
        assert_eq!(valid.env.get("PEERSWARM_ROOT").map(String::as_str), Some("/repo/a"));
        assert_eq!(valid.env.get("PEERSWARM_PEER").map(String::as_str), Some("codex"));
        assert_eq!(valid.argv.first().map(String::as_str), Some("/usr/local/bin/codex"));

        // Earlier-statement inline env assignment MUST NOT authorize a later command!
        assert!(
            parse_saved_launcher_invocation(
                "bash -lc 'PEERSWARM_ROOT=/repo/a PEERSWARM_PEER=codex true; exec /usr/local/bin/codex'"
            )
            .is_none(),
            "earlier unrelated statement must be rejected"
        );
        // Pipes, OR-chains, subshells, command substitution, redirections must be rejected!
        for bad in [
            "bash -lc 'export PEERSWARM_ROOT=/repo; echo hi | exec codex'",
            "bash -lc 'export PEERSWARM_ROOT=/repo; false || exec codex'",
            "bash -lc '(export PEERSWARM_ROOT=/repo); exec codex'",
            "bash -lc 'export PEERSWARM_ROOT=$(pwd); exec codex'",
            "bash -lc 'export PEERSWARM_ROOT=/repo; exec codex > /tmp/x'",
            "bash -lc 'export PEERSWARM_ROOT=/repo; sleep 1; exec codex'",
        ] {
            assert!(
                parse_saved_launcher_invocation(bad).is_none(),
                "unsupported multi-statement or compound form must be rejected: {bad}"
            );
        }
        // `unset` clears prior exported env vars; `env -i` and `env -u` are rejected outright!
        let unset_inv = parse_saved_launcher_invocation(
            "bash -lc 'export PEERSWARM_ROOT=/repo; export PEERSWARM_PEER=codex; unset PEERSWARM_ROOT; exec codex'",
        )
        .unwrap();
        assert!(!unset_inv.env.contains_key("PEERSWARM_ROOT"), "unset must clear PEERSWARM_ROOT");
        assert!(
            parse_saved_launcher_invocation(
                "bash -lc 'export PEERSWARM_ROOT=/repo; export PEERSWARM_PEER=codex; exec env -i codex'"
            )
            .is_none(),
            "env -i must be rejected"
        );
        assert!(
            parse_saved_launcher_invocation(
                "bash -lc 'export PEERSWARM_ROOT=/repo; export PEERSWARM_PEER=codex; exec env -u PEERSWARM_PEER codex'"
            )
            .is_none(),
            "env -u must be rejected"
        );

        // --- Private tmux server tests for [I1], [I2], [I4], [I6] ---
        let mut guard = ScopedTestTmuxSocket::new().unwrap();
        guard.preflight_start_scratch_server("r546-sentinel").unwrap();
        let sock = guard.socket_path().to_path_buf();
        let tmp = tempfile::tempdir().unwrap();
        let run_raw = |args: &[&str]| {
            Command::new("tmux")
                .env_remove("TMUX")
                .env_remove("TMUX_TMPDIR")
                .arg("-S")
                .arg(&sock)
                .args(args)
                .output()
                .unwrap()
        };

        // --- [I1] Linked window in two sessions qualifies select-window + switch-client with $session_id:@window_id ---
        guard.track_session("i1-a");
        guard.track_session("i1-b");
        let a_out = run_raw(&[
            "new-session",
            "-d",
            "-P",
            "-F",
            "#{session_id}\x1f#{window_id}\x1f#{pane_id}",
            "-s",
            "i1-a",
            "-n",
            "shared",
            "sleep 60",
        ]);
        assert!(a_out.status.success());
        let a_created = parse_created_pane(&a_out.stdout, "i1-a").unwrap();
        let a_other_out = run_raw(&["new-window", "-P", "-F", "#{window_id}", "-t", "=i1-a", "-n", "other-a", "sleep 60"]);
        assert!(a_other_out.status.success());
        let a_other_win = String::from_utf8_lossy(&a_other_out.stdout).trim().to_string();
        assert!(run_raw(&["select-window", "-t", &format!("{}:{}", a_created.session_id, a_other_win)]).status.success());

        let b_out = run_raw(&[
            "new-session",
            "-d",
            "-P",
            "-F",
            "#{session_id}\x1f#{window_id}",
            "-s",
            "i1-b",
            "-n",
            "other-b",
            "sleep 60",
        ]);
        assert!(b_out.status.success());
        let b_stdout = String::from_utf8_lossy(&b_out.stdout);
        let (b_sess_id, b_other_win) = b_stdout.trim().split_once('\x1f').unwrap();
        // Link i1-a's `shared` window into `i1-b` too, while keeping `other-b` active in `i1-b`!
        assert!(run_raw(&["link-window", "-d", "-s", &a_created.window_id, "-t", "=i1-b"]).status.success());
        assert!(run_raw(&["select-window", "-t", &format!("{b_sess_id}:{b_other_win}")]).status.success());

        let ExactPaneLookup::Found(a_pane) = resolve_exact_pane("i1-a:shared").unwrap() else {
            panic!("expected i1-a:shared to resolve");
        };
        assert_eq!(a_pane.session_id, a_created.session_id);
        assert_eq!(
            attach_command_for_pane(&a_pane, true),
            ("switch-client", format!("{}:{}", a_created.session_id, a_created.window_id)),
            "inside tmux must switch-client to qualified $session_id:@window_id"
        );
        assert_eq!(
            attach_command_for_pane(&a_pane, false),
            ("attach-session", a_created.session_id.clone()),
            "outside tmux must attach-session to $session_id"
        );
        select_exact_pane_in_session(&a_pane).unwrap();
        let active_a = String::from_utf8_lossy(
            &run_raw(&["display-message", "-p", "-t", &a_created.session_id, "#{window_id}"]).stdout,
        )
        .trim()
        .to_string();
        let active_b = String::from_utf8_lossy(
            &run_raw(&["display-message", "-p", "-t", b_sess_id, "#{window_id}"]).stdout,
        )
        .trim()
        .to_string();
        assert_eq!(active_a, a_created.window_id, "i1-a must select its linked shared window");
        assert_eq!(active_b, b_other_win, "i1-b active window must remain untouched");

        // --- [I2] Direct %pane_id query does NOT scan the server via list-panes -a ---
        let list_count_file = tmp.path().join("list_panes_hits");
        assert!(run_raw(&[
            "set-hook",
            "-g",
            "after-list-panes",
            &format!("run-shell 'echo x >> {}'", shell_quote(&list_count_file.display().to_string())),
        ])
        .status
        .success());
        let found_by_id = resolve_exact_pane(&a_created.pane_id).unwrap();
        assert!(matches!(found_by_id, ExactPaneLookup::Found(ref p) if p.pane_id == a_created.pane_id));
        assert!(pane_info(&a_created.pane_id).is_some());
        assert!(matches!(resolve_exact_pane("%999999").unwrap(), ExactPaneLookup::NotFound));
        let hits_after_id = std::fs::read_to_string(&list_count_file).unwrap_or_default().lines().count();
        assert_eq!(
            hits_after_id, 0,
            "direct %pane_id lookups must use display-message instead of full-server list-panes -a"
        );
        // Contrast: name lookup still uses list-panes -a
        assert!(matches!(resolve_exact_pane("i1-a:shared").unwrap(), ExactPaneLookup::Found(_)));
        let hits_after_name = std::fs::read_to_string(&list_count_file).unwrap_or_default().lines().count();
        assert!(hits_after_name >= 1, "name lookup should still enumerate list-panes -a");
        assert!(run_raw(&["set-hook", "-gu", "after-list-panes"]).status.success());

        // --- [I4] Foreign-marked session renamed to missing peer name NEVER exposes untagged extra pane ---
        guard.track_session("i4-orig");
        guard.track_session("i4-renamed");
        let i4_out = run_raw(&[
            "new-session",
            "-d",
            "-P",
            "-F",
            "#{session_id}\x1f#{window_id}\x1f#{pane_id}",
            "-s",
            "i4-orig",
            "sleep 60",
        ]);
        assert!(i4_out.status.success());
        let i4_pane = parse_created_pane(&i4_out.stdout, "i4-orig").unwrap();
        assert!(run_raw(&["set-option", "-p", "-t", &i4_pane.pane_id, PEERSWARM_TARGET_OPT, "ws1|i4-orig"]).status.success());
        assert!(run_raw(&["set-option", "-t", &i4_pane.session_id, PEERSWARM_MANAGED_OPT, "ws1|i4-orig"]).status.success());
        assert!(run_raw(&["new-window", "-t", &i4_pane.session_id, "-n", "extra-untagged", "sleep 60"]).status.success());
        assert!(run_raw(&["rename-session", "-t", &i4_pane.session_id, "i4-renamed"]).status.success());
        assert!(
            matches!(resolve_exact_pane("i4-renamed").unwrap(), ExactPaneLookup::NotFound),
            "untagged extra pane inside a foreign-marked session must NEVER match another target"
        );

        // --- [I6] PID-reuse / changed-start-ticks refusal in terminate_verified_pane_process ---
        guard.track_session("i6-proc");
        let i6_out = run_raw(&[
            "new-session",
            "-d",
            "-P",
            "-F",
            "#{session_id}\x1f#{window_id}\x1f#{pane_id}",
            "-s",
            "i6-proc",
            "exec sleep 60",
        ]);
        assert!(i6_out.status.success());
        let i6_created = parse_created_pane(&i6_out.stdout, "i6-proc").unwrap();
        assert!(run_raw(&["set-window-option", "-t", &i6_created.window_id, "remain-on-exit", "on"]).status.success());
        thread::sleep(Duration::from_millis(150));
        let ExactPaneLookup::Found(i6_pane) = resolve_exact_pane(&i6_created.pane_id).unwrap() else {
            panic!("expected i6 pane");
        };
        let verified = capture_verified_pane_process(&i6_pane, "i6-proc").expect("must capture verified pid + start_ticks");
        let dummy_cfg: PeerConfig = toml::from_str(
            "cli = \"codex\"\nvendor = \"openai\"\nexecutable = \"sleep\"\nmodel = \"test\"\nstop_signal = \"SIGKILL\"\n",
        )
        .unwrap();
        // 1. Tampered start_ticks (simulating PID reuse) -> must refuse and leave process alive!
        let reused_ref = VerifiedPaneProcess {
            pane_id: verified.pane_id.clone(),
            pid: verified.pid,
            start_ticks: verified.start_ticks + 1,
            ..verified.clone()
        };
        assert!(
            !terminate_verified_pane_process(&dummy_cfg, &reused_ref, true, true),
            "changed start_ticks must refuse signaling"
        );
        assert_eq!(pane_info(&verified.pane_id), Some((false, verified.pid)), "live process must survive start_ticks mismatch");

        // 2. Respawn pane to a new PID -> stale VerifiedPaneProcess must refuse and leave new process alive!
        assert!(run_raw(&["respawn-pane", "-k", "-t", &verified.pane_id, "exec sleep 60"]).status.success());
        thread::sleep(Duration::from_millis(150));
        let (dead_after_respawn, new_pid) = pane_info(&verified.pane_id).unwrap();
        assert!(!dead_after_respawn && new_pid != verified.pid);
        assert!(
            !terminate_verified_pane_process(&dummy_cfg, &verified, true, true),
            "stale VerifiedPaneProcess after respawn must refuse signaling"
        );
        assert_eq!(pane_info(&verified.pane_id), Some((false, new_pid)), "respawned process must survive stale termination");

        // 3. Matching fresh VerifiedPaneProcess -> signals and terminates cleanly!
        let ExactPaneLookup::Found(i6_pane2) = resolve_exact_pane(&i6_created.pane_id).unwrap() else {
            panic!("expected fresh i6 pane");
        };
        let fresh_verified = capture_verified_pane_process(&i6_pane2, "i6-proc").expect("must capture fresh start_ticks");
        assert!(terminate_verified_pane_process(&dummy_cfg, &fresh_verified, true, true));
        assert!(
            matches!(pane_info(&fresh_verified.pane_id), Some((true, _)) | None),
            "verified matching process must be terminated"
        );
    }

    /// #704: tmux renames an unnamed window after its running command (about 0.5 s after launch, and whenever that
    /// command changes). A stop that landed on that rename was refused with "live pane process could not be
    /// revalidated". The rename is done by hand here, so the result does not depend on when tmux gets to it.
    #[test]
    fn verified_pane_process_survives_tmux_renaming_an_unnamed_window_item704() {
        assert!(tmux_available(), "tmux is required for private-socket tests");
        let mut guard = ScopedTestTmuxSocket::new().unwrap();
        guard.preflight_start_scratch_server("r704-sentinel").unwrap();
        guard.track_session("r704");
        let created = create_exact_session("r704", None, "/tmp", "exec sleep 60", "ws1|r704", false, None, "r704").unwrap();
        let ExactPaneLookup::Found(pane) = resolve_exact_pane(&created.pane_id).unwrap() else {
            panic!("expected the r704 pane");
        };
        assert_eq!(pane.owner_tag, "ws1|r704");

        // The `sessions` layout target names no window, so the window's name is not part of the identity.
        let verified = capture_verified_pane_process(&pane, "r704").expect("must capture the live pane");
        assert!(tmux_cmd(&["rename-window", "-t", &created.window_id, "renamed-by-tmux"]).unwrap().status.success());
        assert!(verified.still_owned(), "a renamed unnamed window must still be the same pane");

        // A target that names the window still pins the name: renaming it fails closed.
        let ExactPaneLookup::Found(pane) = resolve_exact_pane(&created.pane_id).unwrap() else {
            panic!("expected the r704 pane");
        };
        let pinned = capture_verified_pane_process(&pane, "r704:renamed-by-tmux").expect("must capture the live pane");
        assert!(tmux_cmd(&["rename-window", "-t", &created.window_id, "other"]).unwrap().status.success());
        assert!(!pinned.still_owned(), "a target that names its window must refuse a renamed window");
        // The rest of the identity is still checked for an unnamed window: another window id fails closed.
        let moved = VerifiedPaneProcess { window_id: "@999999".into(), ..verified.clone() };
        assert!(!moved.still_owned(), "a different window id must fail closed");
    }

    #[test]
    fn review559_r4_i1_i2_i3_i5_i7_i10_i11_i12_i13_i14_hardening() {
        // --- [I2] Strict interpreter script operand matching ---
        let expected = vec!["/opt/fake/bin/codex-wrapper.py".to_string()];
        assert!(argv_matches_peer_executable(
            &["python3".into(), "/opt/fake/bin/codex-wrapper.py".into(), "--yolo".into()],
            &expected
        ));
        assert!(argv_matches_peer_executable(
            &["/usr/bin/env".into(), "python3".into(), "/opt/fake/bin/codex-wrapper.py".into()],
            &expected
        ));
        // Data argument to ANOTHER script, or flag forms (`-c`, `-m`, `env -S`), MUST be rejected!
        for bad in [
            vec!["python3", "/tmp/unrelated.py", "/opt/fake/bin/codex-wrapper.py"],
            vec!["python3", "-c", "/opt/fake/bin/codex-wrapper.py"],
            vec!["python3", "-m", "/opt/fake/bin/codex-wrapper.py"],
            vec!["bash", "-lc", "/opt/fake/bin/codex-wrapper.py"],
            vec!["/usr/bin/env", "-S", "python3", "/opt/fake/bin/codex-wrapper.py"],
        ] {
            let argv: Vec<String> = bad.into_iter().map(str::to_string).collect();
            assert!(
                !argv_matches_peer_executable(&argv, &expected),
                "non-script-operand interpreter argv must be rejected: {argv:?}"
            );
        }

        // --- Private tmux server tests for [I1], [I3], [I4], [I5], [I7], [I10], [I11], [I12], [I13], [I14] ---
        let mut guard = ScopedTestTmuxSocket::new().unwrap();
        guard.preflight_start_scratch_server("r559-sentinel").unwrap();
        let sock = guard.socket_path().to_path_buf();
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let run_raw = |args: &[&str]| {
            Command::new("tmux")
                .env_remove("TMUX")
                .env_remove("TMUX_TMPDIR")
                .arg("-S")
                .arg(&sock)
                .args(args)
                .output()
                .unwrap()
        };

        // --- [I5] / [I7] / [I12] / [I13]: Rename between lookup and capture/send fails closed! ---
        let rec_log = root.join("i5-keys.log");
        let orig_sess = "r4,cap}s#1";
        let moved_sess = "r4,cap}s#moved";
        guard.track_session(orig_sess);
        guard.track_session(moved_sess);
        let c_out = run_raw(&[
            "new-session",
            "-d",
            "-P",
            "-F",
            "#{session_id}\x1f#{window_id}\x1f#{pane_id}",
            "-s",
            orig_sess,
            "-n",
            "peer",
            &format!("printf 'BEFORE_RENAME\\n'; stty raw -echo; exec cat >> '{}'", rec_log.display()),
        ]);
        assert!(c_out.status.success());
        let created = parse_created_pane(&c_out.stdout, orig_sess).unwrap();
        thread::sleep(Duration::from_millis(250));
        let target = format!("{orig_sess}:peer");
        let raw_pane = require_exact_pane(&target).unwrap();
        let pane_proc = PaneProcess::from_resolved(&raw_pane, &target);

        // Positive control BEFORE rename (with comma/brace/hash in session name — also tests [I4] in tmux.rs!)
        assert!(capture_pane_for_pane(&pane_proc, 20).unwrap().contains("BEFORE_RENAME"));
        assert!(look_with_history(&pane_proc, 20).unwrap().is_some());
        assert!(screen_if_ready_for_keys(&pane_proc).unwrap().is_some());
        assert!(send_key_guarded(&pane_proc, true, "A", &target).unwrap());
        thread::sleep(Duration::from_millis(120));
        assert_eq!(std::fs::read(&rec_log).unwrap_or_default(), b"A");

        // Now rename session AFTER lookup: EVERY capture, look, and key send with stale `pane_proc` MUST fail closed!
        assert!(run_raw(&["rename-session", "-t", &created.session_id, moved_sess]).status.success());
        assert!(capture_pane_for_pane(&pane_proc, 20).is_err(), "[I5] plain capture must discard screen after rename");
        assert!(capture_pane_ansi_resolved(&raw_pane, &target, 20).is_err(), "[I5] ANSI capture must discard screen after rename");
        assert!(look_with_history(&pane_proc, 20).unwrap().is_none(), "[I13] look_with_history must return None after rename");
        assert!(screen_if_ready_for_keys(&pane_proc).unwrap().is_none(), "[I7] screen_if_ready_for_keys must return None after rename");
        assert!(!send_tmux_line_guarded(&pane_proc, &target, "NEVER_SENT", true).unwrap(), "[I7/I12] guarded line send must refuse after rename");
        assert!(!send_key_guarded(&pane_proc, false, "M-Left", &target).unwrap(), "[I12] guarded Alt+arrow must refuse after rename");
        assert_eq!(std::fs::read(&rec_log).unwrap_or_default(), b"A", "renamed pane must receive ZERO extra bytes");

        // --- [I10] & [I11]: Guarded kill-pane & guarded respawn-pane refuse live/changed panes ---
        let live_raw = require_exact_pane(&format!("{moved_sess}:peer")).unwrap();
        let live_pid = live_raw.pid;
        // MustBeDead MUST refuse a live pane (never force-kill it!)
        assert!(
            !respawn_exact_pane_guarded(
                &live_raw,
                &format!("{moved_sess}:peer"),
                RespawnExpectation::MustBeDead,
                &root.display().to_string(),
                "exec sleep 60",
                "tag",
                false,
                true,
                None,
                "i11-live",
            )
            .unwrap(),
            "[I11] MustBeDead respawn must refuse live pane"
        );
        // A respawn writes its ownership tag before the guarded respawn-pane (#145 efd2536), so the
        // refused call above still leaves `tag` on the pane. `live_raw` is now an outdated view of its
        // ownership; production resolves the pane again before every respawn, and so does this test.
        let ExactPaneLookup::Found(live_raw) = query_exact_pane_by_id(&live_raw.pane_id).unwrap() else {
            panic!("the refused respawn must leave the live pane in place");
        };
        assert_eq!((live_raw.pid, live_raw.dead), (live_pid, false), "the refused respawn must not touch the live process");
        // LivePid with wrong PID MUST refuse
        assert!(
            !respawn_exact_pane_guarded(
                &live_raw,
                &format!("{moved_sess}:peer"),
                RespawnExpectation::LivePid(live_pid + 1),
                &root.display().to_string(),
                "exec sleep 60",
                "tag",
                false,
                true,
                None,
                "i11-wrong-pid",
            )
            .unwrap(),
            "[I8/I11] LivePid respawn must refuse mismatched PID"
        );
        // Guarded kill-pane with stale PID or stale session name MUST refuse and leave live process untouched!
        assert!(
            !kill_exact_pane_guarded(&live_raw, &format!("{moved_sess}:peer"), Some(live_pid + 1), "i10-stale-pid").unwrap(),
            "[I10] kill_exact_pane_guarded must refuse mismatched PID"
        );
        assert!(
            !kill_exact_pane_guarded(&raw_pane, &target, Some(live_pid), "i10-stale-sess").unwrap(),
            "[I10] kill_exact_pane_guarded must refuse renamed session"
        );
        assert_eq!(pane_info(&live_raw.pane_id), Some((false, live_pid)), "live pane must survive all refused respawns and kills");

        // --- [I3]: Closed pane makes select_exact_pane_in_session return Err ---
        assert!(run_raw(&["kill-pane", "-t", &live_raw.pane_id]).status.success());
        assert!(
            select_exact_pane_in_session(&live_raw).is_err(),
            "[I3] select_exact_pane_in_session must propagate error when resolved pane closed"
        );

        // --- [I1] Occupied-but-ineligible window name refuses `new-window` duplicate ---
        let fake_cli = root.join("i1-cli.sh");
        std::fs::write(&fake_cli, "#!/usr/bin/env bash\nprintf 'READY\\n'\nsleep 60\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&fake_cli, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let win_sess = format!("ps-r4-i1-{}", std::process::id());
        guard.track_session(&win_sess);
        std::fs::write(
            root.join("peerswarm.toml"),
            format!(
                "[project]\nname = \"i1\"\nintegration_branch = \"dev\"\nstate_dir = \"peerswarm.state\"\nmaster = \"agy\"\n\n[tmux]\nlayout = \"windows\"\nsession_name = \"{win_sess}\"\nremain_on_exit = true\n\n[dashboard]\nenabled = true\nbind = \"127.0.0.1\"\nport = 18951\n\n[peers.agy]\ncli = \"agy\"\nvendor = \"google\"\nexecutable = \"{exe}\"\nmodel = \"test\"\n\n[peers.claude]\ncli = \"claude\"\nvendor = \"anthropic\"\nexecutable = \"{exe}\"\nmodel = \"test\"\n",
                exe = fake_cli.display()
            ),
        )
        .unwrap();
        let ws = Workspace::discover(Some(root)).unwrap();
        crate::state::init_workspace(&ws, true).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();
        launch_peers(&ws, &conn, Some("agy"), true, false, false, true).unwrap();
        thread::sleep(Duration::from_millis(250));
        // Add an untagged sibling pane to `agy`'s managed window, then rename that window to `claude`!
        let agy_pane = require_exact_pane_for_workspace(&ws, &ws.tmux_target_for("agy")).unwrap();
        assert!(run_raw(&["split-window", "-t", &agy_pane.pane_id, "sleep 60"]).status.success());
        assert!(run_raw(&["rename-window", "-t", &agy_pane.window_id, "claude"]).status.success());
        // Lookup for `claude` is NotFound (because the window is marked for `agy`), yet the window
        // name `claude` IS occupied — launch & restart MUST refuse instead of creating a duplicate!
        assert!(
            launch_peers(&ws, &conn, Some("claude"), true, false, false, true).is_err(),
            "[I1] launch must refuse creating duplicate window when 'claude' is occupied by ineligible window"
        );
        assert!(
            restart_peers(&ws, &conn, Some("claude"), true, false, false, "i1").is_err(),
            "[I1] restart must refuse creating duplicate window when 'claude' is occupied by ineligible window"
        );
        // Same for dashboard window name!
        assert!(run_raw(&["rename-window", "-t", &agy_pane.window_id, "dashboard"]).status.success());
        assert!(
            ensure_dashboard_window(&ws).is_err(),
            "[I1] ensure_dashboard_window must refuse creating duplicate 'dashboard' window when occupied"
        );
        let win_count = String::from_utf8_lossy(
            &run_raw(&["list-windows", "-t", &format!("={win_sess}"), "-F", "#{window_id}"]).stdout,
        )
        .lines()
        .count();
        assert_eq!(win_count, 1, "[I1] zero duplicate windows must be created");

        // --- [I14]: Startup/crash-recovery wait & send enforce original PID even when operator NEVER took control ---
        assert!(run_raw(&["rename-window", "-t", &agy_pane.window_id, "agy"]).status.success());
        let (started_pane, started_ticks) = started_pane_for_workspace(&ws, &ws.tmux_target_for("agy")).unwrap();
        let boot_now = crate::terminal::boot_ms();
        // Wrong start_ticks -> MUST refuse immediately even though operator never took control!
        assert!(
            wait_to_type_after_start_for_pane(
                &ws,
                &conn,
                "agy",
                "agy",
                &started_pane,
                started_ticks + 1,
                boot_now,
                Duration::from_secs(10),
            )
            .is_none(),
            "[I14] wait_to_type_after_start_for_pane must refuse changed start_ticks even without operator control"
        );
        // Respawn pane to a new PID -> wait_to_type_after_start_for_pane & send_tmux_line_recovery_guarded MUST refuse!
        assert!(run_raw(&["respawn-pane", "-k", "-t", &started_pane.id, "exec sleep 60"]).status.success());
        thread::sleep(Duration::from_millis(150));
        assert!(
            wait_to_type_after_start_for_pane(
                &ws,
                &conn,
                "agy",
                "agy",
                &started_pane,
                started_ticks,
                boot_now,
                Duration::from_secs(10),
            )
            .is_none(),
            "[I14] wait_to_type_after_start_for_pane must refuse respawned pane even without operator control"
        );
        assert!(
            send_tmux_line_recovery_guarded(&started_pane, started_ticks, &ws.tmux_target_for("agy"), "STALE_RECOVERY")
                .unwrap()
                .is_some(),
            "[I14] send_tmux_line_recovery_guarded must refuse respawned pane"
        );
        let _ = run_raw(&["kill-session", "-t", &format!("={win_sess}")]);
    }

    #[test]
    fn usage_command_at_prompt_handles_real_agy_slash_dropdown_and_narrow_footers() {
        // Real agy 1.5.22 screen right after `/usage` is typed (before Enter):
        // the autocomplete dropdown below the prompt box also starts with `>`.
        let agy_after_typing = "\
────────────────────────────────────────────────────────────────────────────────
> /usage
────────────────────────────────────────────────────────────────────────────────
> /usage  View model quota usage
  ↑/↓ Navigate · enter Select · tab Complete
esc to cancel                      Gemini 4 Hydrogen · medium · AI Credits: 8813
";
        assert!(
            usage_command_at_prompt("agy", agy_after_typing, "/usage"),
            "agy boxed `> /usage` must match even with `> /usage  View model quota usage` dropdown below"
        );

        // Same with a background command panel and extra box rules below the dropdown:
        let agy_with_bg_and_dropdown = "\
────────────────────────────────────────────────────────────────────────────────
> /usage
────────────────────────────────────────────────────────────────────────────────
> /usage  View model quota usage
  ↑/↓ Navigate · enter Select · tab Complete
────────────────────────────────────────────────────────────────────────────────
  ● [17:38:01] set -euo pipefail W=/home/tj/Developer/cuteafd/peerswa... running
────────────────────────────────────────────────────────────────────────────────
                    Gemini 4 Neon · high · 1 task(s) · /tasks · AI Credits: 8813
";
        assert!(usage_command_at_prompt("agy", agy_with_bg_and_dropdown, "/usage"));

        // Different text in the agy prompt box must still be rejected even if dropdown has `/usage`.
        let agy_wrong_draft = "\
────────────────────────────────────────────────────────────────────────────────
> /usage extra
────────────────────────────────────────────────────────────────────────────────
> /usage  View model quota usage
  ↑/↓ Navigate · enter Select · tab Complete
";
        assert!(!usage_command_at_prompt("agy", agy_wrong_draft, "/usage"));

        // Real live 80-col agy idle screen with background `peerswarm wait` (no `? for shortcuts`):
        let agy_narrow_idle = "\
  • Re-armed peerswarm wait --merges and standing by reactively.

────────────────────────────────────────────────────────────────────────────────
>

────────────────────────────────────────────────────────────────────────────────
  ● [17:38:01] set -euo pipefail W=/home/tj/Developer/cuteafd/peerswa... running
────────────────────────────────────────────────────────────────────────────────
                    Gemini 4 Neon · high · 1 task(s) · /tasks · AI Credits: 8813
";
        assert!(
            usage_read_screen("agy", agy_narrow_idle).is_some(),
            "80-col agy idle footer with `1 task(s) · /tasks · AI Credits:` must be accepted"
        );

        // Active working agy screen (`esc to cancel`) MUST still be rejected:
        let agy_working = "\
⣷  Running command... 1s
────────────────────────────────────────────────────────────────────────────────
>

────────────────────────────────────────────────────────────────────────────────
esc to cancel                            Gemini 4 Neon · high · AI Credits: 8813
";
        assert!(
            usage_read_screen("agy", agy_working).is_none(),
            "active working agy screen with `esc to cancel` must still be rejected"
        );

        // Real live Claude screen with 4-part agent-only footer (`(shift+tab to cycle)` and no shells piece):
        let claude_4part_idle = "\
● The fix agent is still running.

✻ Waiting for 1 background agent to finish
─────────────────────────────────────────────────────────────── cuteafd-claude ─
❯\u{a0}
────────────────────────────────────────────────────────────────────────────────
  tj@raptor:/home/tj/Developer/cuteafd/peerswarm
  ⏵⏵ bypass permissions on (shift+tab to cycle) · ⧉ 15 · ← 1 agent · ↓ to man…

  ● main
  ◯ general-purpose  Running gate-batch.sh full v… 1h 3m 12s · ↓ 477.9k tokens
";
        assert!(
            usage_read_screen("claude", claude_4part_idle).is_some(),
            "Claude 4-part agent-only idle footer must be accepted"
        );

        // Claude with `esc to interrupt` in place of `← 1 agent` MUST still be rejected:
        let claude_working = claude_4part_idle.replace("← 1 agent", "esc to interrupt");
        assert!(usage_read_screen("claude", &claude_working).is_none());

        // Real live post-reboot Claude 2.1.336 idle screen WITHOUT `⧉ N` panes badge:
        let claude_no_panes_idle = "\
● PeerSwarm's watchdog restarted my session after it exited unexpectedly.

✻ Waiting for 2 background agents to finish
  tmux focus-events off · add 'set -g focus-events on' to ~/.tmux.conf and re…
─────────────────────────────────────────────────────────────── cuteafd-claude ─
❯\u{a0}
────────────────────────────────────────────────────────────────────────────────
  tj@raptor:/home/tj/Developer/cuteafd/peerswarm.state/peers/claude/main
  ⏵⏵ bypass permissions on · 3 background tasks · ← 1 agent · ↓ to manage

  ● main
  ◯ general-purpose  #222 card C1 nonce variance fix     11s · ↓ 133.9k tokens
  ◯ general-purpose  Duel #10 R1 entrant (Fable): K8 de…  7s · ↓ 270.4k tokens
";
        assert!(
            usage_read_screen("claude", claude_no_panes_idle).is_some(),
            "4-part Claude idle footer without `⧉ N` badge must be accepted for usage reads"
        );
        let claude_3part_no_panes_idle = claude_no_panes_idle.replace(
            "⏵⏵ bypass permissions on · 3 background tasks · ← 1 agent · ↓ to manage",
            "⏵⏵ bypass permissions on (shift+tab to cycle) · ← 1 agent · ↓ to manage",
        );
        assert!(
            usage_read_screen("claude", &claude_3part_no_panes_idle).is_some(),
            "3-part Claude idle footer without `⧉ N` or tasks count must be accepted for usage reads"
        );
        let claude_no_panes_working = claude_no_panes_idle.replace(
            "← 1 agent · ↓ to manage",
            "esc to interrupt · ← 1 agent",
        );
        assert!(
            usage_read_screen("claude", &claude_no_panes_working).is_none(),
            "working Claude footer without `⧉ N` must still be refused"
        );
        let tmp_sw = tempfile::tempdir().unwrap();
        let conn_sw = crate::db::open_db(&tmp_sw.path().join("switch.db")).unwrap();
        assert!(
            !no_work_to_interrupt_proven(&conn_sw, "claude", "claude", claude_no_panes_idle).unwrap(),
            "relaunch/switch strict check must still refuse active helper rows without `⧉ N`"
        );

        // Real live 80x50 idle Claude 2.1.336 screen with long worktree CWD truncated with `…`
        // AND idle fleet-switcher badge `· ← 1 agent` (with zero running subagents/helper rows):
        let claude_trunc_cwd_idle = "\
● Duel #11 is now in sparkinfer.

✻ Sautéed for 8s · done 9:01 PM

─────────────────────────────────────────────────────────────── cuteafd-claude ─
❯\u{a0}
────────────────────────────────────────────────────────────────────────────────
  tj@raptor:/home/tj/Developer/cuteafd/peerswarm.state/peers/claude/tasks/qwe…
  ⏵⏵ bypass permissions on (shift+tab to cycle) · ← 1 agent
";
        assert!(
            usage_read_screen("claude", claude_trunc_cwd_idle).is_some(),
            "idle Claude with truncated absolute CWD line and `← 1 agent` must be accepted for usage reads"
        );
        assert!(
            no_work_to_interrupt_proven(&conn_sw, "claude", "claude", claude_trunc_cwd_idle).unwrap(),
            "idle Claude with truncated absolute CWD line and `← 1 agent` and no subagents must be switch-safe"
        );
        // Changing fleet badge between `← 1 agent` and absent must not trip stability comparison:
        assert_eq!(
            usage_read_screen("claude", claude_trunc_cwd_idle),
            usage_read_screen("claude", &claude_trunc_cwd_idle.replace(" · ← 1 agent", "")),
        );
        // Truncated CWD with helper rows also passes usage read (while switch still refuses):
        let claude_trunc_cwd_helpers = claude_no_panes_idle.replace(
            "tj@raptor:/home/tj/Developer/cuteafd/peerswarm.state/peers/claude/main",
            "tj@raptor:/home/tj/Developer/cuteafd/peerswarm.state/peers/claude/tasks/qwe…",
        );
        assert!(usage_read_screen("claude", &claude_trunc_cwd_helpers).is_some());
        assert!(!no_work_to_interrupt_proven(&conn_sw, "claude", "claude", &claude_trunc_cwd_helpers).unwrap());
        // Negative cases must STILL fail closed:
        for (why, bad) in [
            ("truncated permissions line", claude_trunc_cwd_idle.replace("· ← 1 agent", "· ← 1 ag…")),
            ("truncated bypass mode", claude_trunc_cwd_idle.replace("bypass permissions on (shift+tab to cycle) · ← 1 agent", "bypass permi…")),
            ("esc to interrupt", claude_trunc_cwd_idle.replace("← 1 agent", "esc to interrupt")),
            ("tilde cwd truncated", claude_trunc_cwd_idle.replace(":/home/tj/", ":~/")),
            ("cwd line with middle dot", claude_trunc_cwd_idle.replace("tasks/qwe…", "tasks/qwe · extra…")),
        ] {
            assert!(usage_read_screen("claude", &bad).is_none(), "must refuse {why}:\n{bad}");
            assert!(!idle_footer_proven("claude", &bad), "idle_footer_proven must refuse {why}:\n{bad}");
        }

        // Exact live 80x50 idle Claude 2.1.354 screen where a named `⧉ <title>` badge leaves
        // room for `· …` at column 78 (clipping `← 1 agent · ↓ to manage` to a lone `…` tail):
        let claude_named_badge_ellipsis_tail = concat!(
            "● The PeerSwarm test run for the removed quick replies is still going.\n",
            "                                         ✔ Update installed · restart to apply\n",
            "───────────────────────────────────────── cuteafd-claude 2026-12-19 (tpurtell) ─\n",
            "❯\u{a0}\n",
            "────────────────────────────────────────────────────────────────────────────────\n",
            "  tj@raptor:/home/tj/Developer/cuteafd/peerswarm.state/peers/claude/main\n",
            "  ⏵⏵ bypass permissions on · 15 background tasks · ⧉ FITQ 2.0 launch notes · …\n\n",
            "  ● main\n",
            "  ◯ claude           waiting on 3 shells · #1054 build kit-v8 low-bit duel k…\n",
            "  ◯ general-purpose  Running CPU tests for pull r… 7h 24m 4s · ↓ 215.6k tokens\n",
            "  ◯ general-purpose  waiting on 2 shells · #1128 INT8 decode default for Qwe…\n",
            "  ◯ general-purpose  waiting on 1 shell · #1139 first serves of 3-4 code pac…\n",
            "  ◯ general-purpose  waiting on 1 shell · #1146 same bits above 64 rows · si…\n",
            "  ↓ 2 more\n",
        );
        assert!(
            usage_read_screen("claude", claude_named_badge_ellipsis_tail).is_some(),
            "live 80-col Claude idle screen with named `⧉` badge clipped to `· …` must pass usage_read_screen"
        );
        assert!(
            !no_work_to_interrupt_proven(&conn_sw, "claude", "claude", claude_named_badge_ellipsis_tail).unwrap(),
            "switch/relaunch must still refuse active helper rows with `· …` tail"
        );
        let claude_named_badge_ellipsis_plain = concat!(
            "● Done.\n\n",
            "✻ Worked for 1m 2s · done 4:40 AM\n",
            "───────────────────────────────────────── cuteafd-claude 2026-12-19 (tpurtell) ─\n",
            "❯\u{a0}\n",
            "────────────────────────────────────────────────────────────────────────────────\n",
            "  tj@raptor:/home/tj/Developer/cuteafd/peerswarm.state/peers/claude/main\n",
            "  ⏵⏵ bypass permissions on (shift+tab to cycle) · ⧉ FITQ 2.0 launch notes · …\n",
        );
        assert!(
            usage_read_screen("claude", claude_named_badge_ellipsis_plain).is_some(),
            "plain idle Claude with width-clipped named `⧉` badge ending in `· …` must pass usage_read_screen"
        );
        // Safety negatives for `· …`: short (non-80-col) named badge, numeric `⧉ 13 · …`,
        // or live spinner above prompt MUST still refuse!
        for (why, bad) in [
            (
                "short named badge with ellipsis tail",
                claude_named_badge_ellipsis_tail.replace(
                    "⧉ FITQ 2.0 launch notes · …",
                    "⧉ Short · …",
                ),
            ),
            (
                "numeric panes badge with ellipsis tail",
                claude_named_badge_ellipsis_tail.replace(
                    "⧉ FITQ 2.0 launch notes · …",
                    "⧉ 13 · …",
                ),
            ),
            (
                "live spinner above named badge with ellipsis tail",
                format!("✻ Churning… (12s · ↓ 3.1k tokens)\n{claude_named_badge_ellipsis_tail}"),
            ),
            (
                "short plain named badge with ellipsis tail",
                claude_named_badge_ellipsis_plain.replace(
                    "⧉ FITQ 2.0 launch notes · …",
                    "⧉ Short · …",
                ),
            ),
        ] {
            assert!(
                usage_read_screen("claude", &bad).is_none(),
                "must refuse {why}:\n{bad}"
            );
        }

        // Real live 80x50 idle Claude 2.1.337 screen where a named `⧉ <title>…` badge fills
        // the 80-col footer and clips `← 1 agent · ↓ to manage` right after ` ·`:
        let claude_named_badge_clipped = "\
● Still waiting on you:
  - the #585 UI ask: does it look right?

✻ Waiting for 4 background agents to finish
                                         ✔ Update installed · restart to apply
─────────────────────────────────────────── cuteafd-claude 2026-12-10 (vimoin) ─
❯\u{a0}
────────────────────────────────────────────────────────────────────────────────
  tj@raptor:/home/tj/Developer/cuteafd
  ⏵⏵ bypass permissions on · 7 background tasks · ⧉ Hosts cleanup UI increm… ·

  ● main
  ◯ general-purpose  Waiting on fidelity job 102… 5h 56m 27s · ↓ 194.1k tokens
  ◯ general-purpose  Waiting on part-02 test job  2h 32m 56s · ↓ 372.4k tokens
  ◯ general-purpose  Waiting on SM121 kernel tes… 1h 38m 29s · ↓ 100.3k tokens
  ◯ general-purpose  Checking AGENTS.md size and…         56s · ↓ 56.6k tokens
";
        assert!(
            usage_read_screen("claude", claude_named_badge_clipped).is_some(),
            "live 80-col Claude idle screen with width-clipped named `⧉` badge must pass usage_read_screen"
        );
        assert!(
            !no_work_to_interrupt_proven(&conn_sw, "claude", "claude", claude_named_badge_clipped).unwrap(),
            "switch/relaunch must still refuse active helper rows with named `⧉` badge"
        );
        // Same named badge without helper rows (once background agents finish) also passes usage read:
        let claude_named_badge_plain = "\
● Done.

✻ Worked for 1m 2s · done 4:40 AM
─────────────────────────────────────────── cuteafd-claude 2026-12-10 (vimoin) ─
❯\u{a0}
────────────────────────────────────────────────────────────────────────────────
  tj@raptor:/home/tj/Developer/cuteafd
  ⏵⏵ bypass permissions on (shift+tab to cycle) · ⧉ Hosts cleanup UI increm… ·
";
        assert!(
            usage_read_screen("claude", claude_named_badge_plain).is_some(),
            "plain idle Claude with width-clipped named `⧉` badge must pass usage_read_screen"
        );
        // Safety negatives: live spinner, esc to interrupt, short non-clipped named badge missing hints,
        // or dangerous text inside `⧉` MUST still refuse!
        for (why, bad) in [
            ("live spinner above prompt", claude_named_badge_clipped.replace("✻ Waiting for 4 background agents to finish", "✶ Ruminating… (3s · ↓ 166 tokens)")),
            ("esc to interrupt after named badge", claude_named_badge_clipped.replace("⧉ Hosts cleanup UI increm… ·", "⧉ Hosts cleanup UI increm… · esc to interrupt")),
            ("short named badge missing hints", claude_named_badge_clipped.replace("⧉ Hosts cleanup UI increm… ·", "⧉ Short")),
            ("unsafe interrupt keyword in badge", claude_named_badge_clipped.replace("⧉ Hosts cleanup UI increm… ·", "⧉ esc to interrupt long title… ·")),
        ] {
            assert!(
                usage_read_screen("claude", &bad).is_none(),
                "must refuse {why}:\n{bad}"
            );
        }

        // Real live 80x50 idle Claude screen when the active account crosses into paid
        // overage credits and wraps the right-aligned `usage credits` badge onto the line
        // between the permissions footer and `● main`:
        let claude_usage_credits_helpers = "\
● Checked.

✻ Waiting for 2 background agents to finish
                                         ✔ Update installed · restart to apply
─────────────────────────────────────────── cuteafd-claude 2026-12-19 (vimoin) ─
❯\u{a0}
────────────────────────────────────────────────────────────────────────────────
  tj@raptor:/home/tj/Developer/cuteafd
  ⏵⏵ bypass permissions on · 3 background tasks · ← 1 agent · ↓ to manage
                                                                 usage credits

  ● main
  ◯ general-purpose  Checking relaunched encode l… 2h 2m 50s · ↓ 342.8k tokens
  ◯ general-purpose  Waiting on RTX GLM job          41m 48s · ↓ 183.7k tokens
";
        let normalized_with_credits = usage_read_screen("claude", claude_usage_credits_helpers);
        assert!(
            normalized_with_credits.is_some(),
            "live Claude idle screen with wrapped `usage credits` above `● main` must pass usage_read_screen"
        );
        assert!(
            !no_work_to_interrupt_proven(&conn_sw, "claude", "claude", claude_usage_credits_helpers).unwrap(),
            "switch/relaunch must still refuse active helper rows with `usage credits`"
        );
        // Stability across badge appearance/wording changes (wrapped, inline, `Now using usage credits`, absent):
        let claude_credits_removed = claude_usage_credits_helpers.replace(
            "                                                                 usage credits\n",
            "",
        );
        let claude_credits_now_using = claude_usage_credits_helpers.replace(
            "usage credits",
            "Now using usage credits",
        );
        let claude_credits_inline_helpers = claude_credits_removed.replace(
            "  ⏵⏵ bypass permissions on · 3 background tasks · ← 1 agent · ↓ to manage",
            "  ⏵⏵ bypass permissions on · 3 background tasks · ← 1 agent · ↓ to manage   usage credits",
        );
        assert_eq!(normalized_with_credits, usage_read_screen("claude", &claude_credits_removed));
        assert_eq!(normalized_with_credits, usage_read_screen("claude", &claude_credits_now_using));
        assert_eq!(normalized_with_credits, usage_read_screen("claude", &claude_credits_inline_helpers));

        // Real live working screen with wrapped `usage credits` MUST still refuse:
        let claude_usage_credits_working = "\
✢ Nesting… (11s · ↓ 738 tokens · thinking with high effort)
                                         ✔ Update installed · restart to apply
─────────────────────────────────────────── cuteafd-claude 2026-12-19 (vimoin) ─
❯\u{a0}
────────────────────────────────────────────────────────────────────────────────
  tj@raptor:/home/tj/Developer/cuteafd
  ⏵⏵ bypass permissions on · 3 background tasks · esc to interrupt · ← 1 agen…
                                                                 usage credits

  ● main
  ◯ general-purpose  Checking relaunched encode la… 2h 5m 5s · ↓ 342.8k tokens
  ◯ general-purpose  Waiting on RTX GLM job           44m 3s · ↓ 183.7k tokens
";
        assert!(
            usage_read_screen("claude", claude_usage_credits_working).is_none(),
            "live working Claude screen with `usage credits` must still be refused"
        );

        // Zero-helper Claude screen with wrapped or inline right-aligned billing badge
        // passes both `usage_read_screen` and `idle_footer_proven` / `no_work_to_interrupt_proven`:
        let claude_plain_credits_wrapped = "\
● Done.

✻ Sautéed for 8s · done 9:01 PM
─────────────────────────────────────────── cuteafd-claude 2026-12-19 (vimoin) ─
❯\u{a0}
────────────────────────────────────────────────────────────────────────────────
  tj@raptor:/home/tj/Developer/cuteafd
  ⏵⏵ bypass permissions on (shift+tab to cycle) · ← 1 agent
                                                                 usage credits
";
        let claude_plain_credits_inline = "\
● Done.

✻ Sautéed for 8s · done 9:01 PM
─────────────────────────────────────────── cuteafd-claude 2026-12-19 (vimoin) ─
❯\u{a0}
────────────────────────────────────────────────────────────────────────────────
  tj@raptor:/home/tj/Developer/cuteafd
  ⏵⏵ bypass permissions on (shift+tab to cycle) · ← 1 agent     Now using extra usage
";
        let claude_plain_credits_tight_80 = "\
● Done.

✻ Sautéed for 8s · done 9:01 PM
─────────────────────────────────────────── cuteafd-claude 2026-12-19 (vimoin) ─
❯\u{a0}
────────────────────────────────────────────────────────────────────────────────
  tj@raptor:/home/tj/Developer/cuteafd
  ⏵⏵ bypass permissions on (shift+tab to cycle) · ⧉ 15 · ← 1 agent usage credits
";
        let claude_plain_no_credits = claude_plain_credits_wrapped.replace(
            "                                                                 usage credits\n",
            "",
        );
        for (label, screen) in [
            ("wrapped usage credits", claude_plain_credits_wrapped),
            ("inline Now using extra usage", claude_plain_credits_inline),
            ("tight 80-col inline usage credits", claude_plain_credits_tight_80),
        ] {
            assert!(
                usage_read_screen("claude", screen).is_some(),
                "zero-helper Claude ({label}) must pass usage_read_screen"
            );
            assert!(
                idle_footer_proven("claude", screen),
                "zero-helper Claude ({label}) must pass idle_footer_proven"
            );
            assert!(
                no_work_to_interrupt_proven(&conn_sw, "claude", "claude", screen).unwrap(),
                "zero-helper Claude ({label}) must be switch-safe"
            );
        }
        assert_eq!(
            usage_read_screen("claude", claude_plain_credits_wrapped),
            usage_read_screen("claude", &claude_plain_no_credits),
        );
        assert_eq!(
            usage_read_screen("claude", claude_plain_credits_inline),
            usage_read_screen("claude", &claude_plain_no_credits),
        );
        let claude_accept_edits_credits = claude_plain_credits_wrapped.replace(
            "⏵⏵ bypass permissions on (shift+tab to cycle) · ← 1 agent",
            "⏵⏵ accept edits on (shift+tab to cycle)",
        );
        assert!(usage_read_screen("claude", &claude_accept_edits_credits).is_some());
        assert!(idle_footer_proven("claude", &claude_accept_edits_credits));

        // Negative safety cases for `usage credits` badge handling MUST fail closed:
        for (why, bad) in [
            (
                "esc to interrupt on wrapped badge row",
                claude_usage_credits_helpers.replace("usage credits", "usage credits · esc to interrupt"),
            ),
            (
                "unknown text on wrapped row before ● main",
                claude_usage_credits_helpers.replace("usage credits", "approaching weekly limit"),
            ),
            (
                "duplicate wrapped usage credits rows",
                claude_usage_credits_helpers.replace(
                    "                                                                 usage credits\n",
                    "                                                                 usage credits\n                                                                 usage credits\n",
                ),
            ),
            (
                "both inline and wrapped usage credits",
                claude_usage_credits_helpers.replace(
                    "↓ to manage",
                    "↓ to manage   usage credits",
                ),
            ),
            (
                "short unclipped named badge padded with spaces before usage credits",
                claude_credits_removed.replace(
                    "  ⏵⏵ bypass permissions on · 3 background tasks · ← 1 agent · ↓ to manage",
                    "  ⏵⏵ bypass permissions on · ⧉ Short                            usage credits",
                ),
            ),
            (
                "usage credits alone without permissions line",
                claude_plain_credits_wrapped.replace(
                    "  ⏵⏵ bypass permissions on (shift+tab to cycle) · ← 1 agent\n",
                    "",
                ),
            ),
            (
                "middle-dot usage credits piece",
                claude_plain_no_credits.replace(
                    "← 1 agent",
                    "← 1 agent · usage credits",
                ),
            ),
            (
                "short line single-space concatenation",
                claude_plain_no_credits.replace(
                    "  ⏵⏵ bypass permissions on (shift+tab to cycle) · ← 1 agent",
                    "  ⏵⏵ bypass permissions on usage credits",
                ),
            ),
            (
                "esc to interrupt with inline usage credits",
                claude_plain_credits_inline.replace("← 1 agent", "esc to interrupt"),
            ),
        ] {
            assert!(
                usage_read_screen("claude", &bad).is_none(),
                "must refuse {why}:\n{bad}"
            );
            assert!(
                !idle_footer_proven("claude", &bad),
                "idle_footer_proven must refuse {why}:\n{bad}"
            );
        }
    }

    #[test]
    fn usage_read_ignores_assistant_prose_queued_job_ids_and_bullets() {
        let tmp = tempfile::TempDir::new().unwrap();
        let conn = crate::db::open_db(&tmp.path().join("test.db")).unwrap();

        // Exact 80x50 live Claude idle layout captured when assistant prose above the prompt
        // listed queued durable jobs (`RTX block 2 queued in #31768`, `#31798 queued)`,
        // `#31830 queued)`), which previously false-triggered `\b[1-9]\d* queued\b`.
        let live_claude_queued_prose = concat!(
            "  - the general kernel, part c: INT8 prefill on slots (#1053 c, fixing the two\n",
            "    review points, RTX timing #31876 waiting its turn)\n",
            "  - the general kernel, part e: 16-bit prefill on slots (#1053 e, last RTX\n",
            "    checks #31798 queued)\n",
            "  - the two-code prefill speedup (#1099, RTX checks #31786 on the card, timing\n",
            "    #31830 queued)\n",
            "  - the sub-2-bit encoder duel (#1069, round-1 timing #31619)\n\n",
            "● Agent \"#1054 build kit-v8 low-bit duel kit\" is waiting on its own background\n",
            "  work · 3h 55m 47s\n\n",
            "● The prefill duel's kit is nearly ready (#1062).\n\n",
            "  Workers running:\n",
            "  - INT8 decode in the engine (#1057)\n",
            "  - the low-bit duels (#1054, RTX block 2 queued in #31768 and Spark timing\n",
            "    #31754 running; #1062, last kit checks #31842 and #31855, Spark repeat check\n",
            "    #31758)\n",
            "  - the general kernel, part d: 16-bit decode on slots (#1053 d, landed, RTX\n",
            "    timing #31823 waiting its turn)\n",
            "  - the general kernel, part c: INT8 prefill on slots (#1053 c, fixing the two\n",
            "    review points, RTX timing #31876 waiting its turn)\n",
            "  - the general kernel, part e: 16-bit prefill on slots (#1053 e, last RTX\n",
            "    checks #31798 queued)\n",
            "  - the two-code prefill speedup (#1099, RTX checks #31786 on the card, timing\n",
            "    #31830 queued)\n",
            "  - the sub-2-bit encoder duel (#1069, round-1 timing #31619)\n\n",
            "───────────────────────────────────────── cuteafd-claude 2026-12-19 (tpurtell) ─\n",
            "❯\u{a0}\n",
            "────────────────────────────────────────────────────────────────────────────────\n",
            "  tj@raptor:/home/tj/Developer/cuteafd\n",
            "  ⏵⏵ bypass permissions on · 15 background tasks · ← 1 agent · ↓ to manage\n\n",
            "  ● main\n",
            "  ◯ claude           waiting on 6 shells · #1054 build kit-v8 low-bit duel k…\n",
            "  ◯ general-purpose  waiting on 1 shell · #1069 judge: sub-2-bit encoder due…\n",
            "  ◯ general-purpose  waiting on 1 shell · #1053 ticket (d): A16 decode on sl…\n",
            "  ◯ general-purpose  Checking smoke result in sp… 3h 56m 36s · ↓ 143.9k tokens\n",
            "  ◯ general-purpose  waiting on 1 shell · #1053 ticket (e): A16 prefill on s…\n",
            "  ↓ 2 more\n",
        );
        let first = usage_read_screen("claude", live_claude_queued_prose);
        assert!(
            first.is_some(),
            "live idle Claude screen with queued job IDs in prose must pass usage_read_screen"
        );
        assert_eq!(classify_screen("claude", live_claude_queued_prose).0, "idle");
        let later = live_claude_queued_prose
            .replace("3h 56m 36s", "3h 56m 40s")
            .replace("143.9k", "144.2k")
            .replace("15 background", "14 background");
        assert_eq!(
            first,
            usage_read_screen("claude", &later),
            "helper timer/count updates must not break Claude stability comparison"
        );
        assert!(
            !no_work_to_interrupt_proven(&conn, "claude", "claude", live_claude_queued_prose)
                .unwrap(),
            "active helper rows must still refuse guarded switch/relaunch"
        );

        // Plain idle Claude (no helpers) with prose bullets and wrapped queued job mentions:
        for (why, prose) in [
            ("wrapped parenthetical queued", "  - RTX block\n    2 queued)"),
            ("bulleted prose Waiting", "● Waiting on codex's confirmation before deleting."),
            ("bulleted prose Running", "● Running 6 workers right now."),
            ("bulleted prose Working", "● Working through the reviews next."),
            ("list item queued merges", "  - 2 queued merges waiting for rebase"),
            ("parenthesized job id queued", "  (#31830 queued)"),
        ] {
            let plain = format!(
                "{prose}\n───────────────────────────────────────── cuteafd-claude ─\n❯\u{a0}\n────────────────────────────────────────────────────────────────────────────────\n  tj@raptor:/home/tj/Developer/cuteafd\n  ⏵⏵ bypass permissions on (shift+tab to cycle) · ← 1 agent\n"
            );
            assert!(
                usage_read_screen("claude", &plain).is_some(),
                "plain idle Claude with {why} must pass usage_read_screen"
            );
            assert!(
                no_work_to_interrupt_proven(&conn, "claude", "claude", &plain).unwrap(),
                "plain idle Claude with {why} and zero helpers must pass no_work_to_interrupt_proven"
            );
        }

        // Strict negative safety cases: genuine queued-message counters, active bullets,
        // spinners, and interrupt hints MUST still be refused.
        for row in [
            "  2 queued",
            "2 queued",
            "  1 queued message",
            "  3 queued messages",
            "• 2 queued",
            "  2 queued · Press up to edit",
            "  ⏵⏵ bypass permissions on · 2 queued",
            "  ⏵⏵ bypass permissions on · 2 queued · esc to interrupt",
            "Working (2 queued)",
            "[2 queued]",
            "Press up to edit queued messages",
            "• Working (12s • esc to interrupt)",
            "• Working (3s)",
            "● Working…",
            "● Working...",
            "● Thinking",
            "● Running (peerswarm wait --peer agy)",
            "● Agent(self: Example)  Generating · 5s",
            "  ⣾ Generating...",
            "✶ Considering… (esc to interrupt)",
            "  ◯ Waiting...",
            "  ● [10:48:40] sleep 30 running",
        ] {
            assert!(row_shows_work(row), "row_shows_work must still match real work row: {row:?}");
        }
        for (why, bad) in [
            (
                "working footer with esc to interrupt",
                live_claude_queued_prose.replace("← 1 agent", "esc to interrupt"),
            ),
            (
                "live spinner above queued prose",
                format!("✻ Churning… (12s · ↓ 3.1k tokens)\n{live_claude_queued_prose}"),
            ),
            (
                "standalone queued-message counter row above prompt",
                live_claude_queued_prose.replace(
                    "  - the sub-2-bit encoder duel (#1069, round-1 timing #31619)",
                    "  2 queued",
                ),
            ),
            (
                "edit queued messages hint above prompt",
                live_claude_queued_prose.replace(
                    "  - the sub-2-bit encoder duel (#1069, round-1 timing #31619)",
                    "  Press up to edit queued messages",
                ),
            ),
        ] {
            assert!(
                usage_read_screen("claude", &bad).is_none(),
                "usage_read_screen must refuse {why}"
            );
        }
    }

    #[test]
    fn test_fixed_window_size_locked_on_create_window_and_respawn() {
        // 1. Default TmuxConfig locks 80x50; setting width or height to 0 disables locking.
        let mut cfg = crate::config::TmuxConfig::default();
        assert_eq!(cfg.fixed_window_size(), Some((80, 50)));
        cfg.window_width = 0;
        assert_eq!(cfg.fixed_window_size(), None);
        cfg.window_width = 80;
        cfg.window_height = 0;
        assert_eq!(cfg.fixed_window_size(), None);

        if !tmux_available() {
            return;
        }
        let mut scratch = ScopedTestTmuxSocket::new().unwrap();
        scratch.preflight_start_scratch_server("size-lock-sentinel").unwrap();
        let tmp = tempfile::tempdir().unwrap();
        let dir_s = tmp.path().display().to_string();

        let query_win = |win_id: &str| -> (String, String) {
            let out = tmux_cmd(&[
                "display-message",
                "-p",
                "-t",
                win_id,
                "#{window_width}x#{window_height}|#{window-size}",
            ])
            .unwrap();
            assert!(out.status.success());
            let s = String::from_utf8_lossy(&out.stdout).trim().to_string();
            let (dims, mode) = s.split_once('|').unwrap();
            (dims.to_string(), mode.to_string())
        };

        // 2. Fresh session creation locks 80x50 + window-size=manual from byte 0.
        scratch.track_session("size-lock-sess");
        let created = create_exact_session(
            "size-lock-sess",
            None,
            &dir_s,
            "exec sleep 60",
            "ws::size-lock-sess",
            true,
            Some((80, 50)),
            "test-sess",
        )
        .unwrap();
        assert_eq!(query_win(&created.window_id), ("80x50".into(), "manual".into()));

        // 3. Window creation ("windows" layout) also locks 80x50 + window-size=manual.
        let win2 = create_exact_window(
            &created.session_id,
            Some("claude"),
            &dir_s,
            "exec sleep 60",
            "ws::size-lock-sess:claude",
            true,
            Some((80, 50)),
            "test-win",
        )
        .unwrap();
        assert_eq!(query_win(&win2.window_id), ("80x50".into(), "manual".into()));

        // 4. If a window somehow drifted to 80x24/latest, guarded respawn re-locks it to 80x50/manual.
        assert!(tmux_cmd(&["set-window-option", "-t", &win2.window_id, "window-size", "latest"])
            .unwrap()
            .status
            .success());
        assert!(tmux_cmd(&["resize-window", "-t", &win2.window_id, "-x", "80", "-y", "24"])
            .unwrap()
            .status
            .success());
        let ExactPaneLookup::Found(drifted) = query_exact_pane_by_id(&win2.pane_id).unwrap() else {
            panic!("expected created pane");
        };
        assert!(
            respawn_exact_pane_guarded(
                &drifted,
                "size-lock-sess:claude",
                RespawnExpectation::DeadOrPid(drifted.pid),
                &dir_s,
                "exec sleep 60",
                "ws::size-lock-sess:claude",
                false,
                true,
                Some((80, 50)),
                "test-respawn-relock",
            )
            .unwrap()
        );
        assert_eq!(query_win(&win2.window_id), ("80x50".into(), "manual".into()));
    }

    #[test]
    fn agy_idle_except_bg_allows_idle_background_tasks_and_more_row_but_refuses_working_or_asking() {
        let idle_live = concat!(
            "  Waiting reactively for completion.\n",
            "────────────────────────────────────────────────────────────────────────────────\n",
            ">\n",
            "────────────────────────────────────────────────────────────────────────────────\n",
            "  ● [18:29:25] set -euo pipefail cd /home/tj/Developer/cuteafd/peersw... running\n",
            "  ● Agent(self: CPU-only pre-rebase of #316 (Kimi K3/K3....)  Genera... · 25m16s\n",
            "  ● Agent(self: Run #401 [BMS B0] off-grid Phase 0 GQA &...)  Gene... · 2h20m34s\n",
            "  ● Agent(self: Run #396/#394 matched 72-window Kimi K3....)  Gene... · 3h41m40s\n",
            "  ● Agent(self: Run #334 Qwen4 MoE Stage 2D physical mul...)  Cons... · 6h10m17s\n",
            "  ↓ 1 more\n",
            "────────────────────────────────────────────────────────────────────────────────\n",
            "? for shortcuts         Gemini 4 Neon · xhigh · 5 subagent(s) · AI Credits: 5000\n",
        );
        // Health still classifies as busy (background command running), but usage_read_screen and
        // agy_idle_except_bg both prove the main coordinator turn is idle at an empty prompt.
        assert_eq!(classify_screen("agy", idle_live).0, "busy");
        assert!(usage_read_screen("agy", idle_live).is_some(), "live idle agy screen with ↓ 1 more must pass usage_read_screen");
        assert!(agy_idle_except_bg("agy", idle_live), "idle agy with background command + subagents + ↓ 1 more must allow nudges");

        let working_live = idle_live
            .replace("  Waiting reactively for completion.", "⣷  Working on host verification checks...")
            .replace("? for shortcuts", "esc to cancel  ");
        assert!(!agy_idle_except_bg("agy", &working_live), "active working turn must refuse nudges");

        let asking_bg = idle_live.replace("set -euo pipefail cd /home/tj/Developer/cuteafd/peersw... running", "permission required? running");
        assert!(!agy_idle_except_bg("agy", &asking_bg), "asking background row must refuse nudges");

        let orphan_more = concat!(
            "  Done.\n",
            "────────────────────────────────────────────────────────────────────────────────\n",
            ">\n",
            "────────────────────────────────────────────────────────────────────────────────\n",
            "  ↓ 1 more\n",
            "────────────────────────────────────────────────────────────────────────────────\n",
            "? for shortcuts         Gemini 4 Neon · xhigh · AI Credits: 5000\n",
        );
        assert!(usage_read_screen("agy", orphan_more).is_none(), "orphan ↓ N more without a preceding background row must refuse");

        let duplicate_more = idle_live.replace("  ↓ 1 more\n", "  ↓ 1 more\n  ↓ 2 more\n");
        assert!(usage_read_screen("agy", &duplicate_more).is_none(), "duplicate ↓ N more rows must refuse");

        let trailing_more = format!("{idle_live}  ↓ 1 more\n");
        assert!(usage_read_screen("agy", &trailing_more).is_none(), "↓ N more after the footer must refuse");

        // agy 1.6.6+ live footer layout: drops model version number (`Gemini Neon`), pluralizes
        // `1 subagent` / `3 subagents`, and adds `/agents` directly after the subagent count.
        let tmp = tempfile::TempDir::new().unwrap();
        let conn = crate::db::open_db(&tmp.path().join("test.db")).unwrap();
        let agy_166_idle_bg = concat!(
            "  Standing by reactively on #43064, peerswarm wait, and our 3 active subagents.\n",
            "────────────────────────────────────────────────────────────────────────────────\n",
            ">\n",
            "────────────────────────────────────────────────────────────────────────────────\n",
            "  ● [22:47:13] peerswarm job wait 43064 --timeout 600 running\n",
            "  ● Agent(self: #1676 PeerSwarm Baseline Cargo Test Fixe...)  Running c... · 59s\n",
            "  ● Agent(self: #1641 Qwen4 2x RTX Heads 32K C=16 Census...)  Waitin... · 30m23s\n",
            "  ● Agent(self: #1660 Nano-95B Option 2a Sensitivity & P...)  Target... · 30m58s\n",
            "────────────────────────────────────────────────────────────────────────────────\n",
            "? for shortcuts   Gemini Neon · xhigh · 3 subagents · /agents · AI Credits: 4511\n",
        );
        assert_eq!(classify_screen("agy", agy_166_idle_bg).0, "busy");
        assert!(usage_read_screen("agy", agy_166_idle_bg).is_some(), "agy 1.6.6 idle bg screen must pass usage_read_screen");
        assert!(agy_idle_except_bg("agy", agy_166_idle_bg), "agy 1.6.6 idle bg screen must allow nudges");
        assert!(!nudge_text_refused("agy", agy_166_idle_bg), "agy 1.6.6 idle bg screen must not refuse nudge text");
        assert!(!no_work_to_interrupt_proven(&conn, "agy", "agy", agy_166_idle_bg).unwrap(), "relaunch must still refuse bg/subagents");

        // Singular `1 subagent · /agents` and narrow 80-col footer without `? for shortcuts`:
        for variant in [
            agy_166_idle_bg.replace("3 subagents", "1 subagent"),
            agy_166_idle_bg.replace("? for shortcuts   Gemini Neon", "                  Gemini Neon"),
            agy_166_idle_bg.replace(
                "? for shortcuts   Gemini Neon · xhigh · 3 subagents · /agents · AI Credits: 4511",
                "Gemini Neon · xhigh · 1 task(s) · /tasks · 3 subagents · /agents · AI Credits: 4511",
            ),
        ] {
            assert!(usage_read_screen("agy", &variant).is_some(), "agy 1.6.6 variant must pass:\n{variant}");
            assert!(agy_idle_except_bg("agy", &variant), "agy 1.6.6 variant must allow nudges:\n{variant}");
        }

        // Plain idle agy 1.6.6 (no background rows/subagents) must also prove switch-safe:
        for plain_footer in [
            "? for shortcuts                              Gemini Neon · xhigh",
            "? for shortcuts               Gemini Neon · xhigh · 0 subagents",
        ] {
            let plain = format!(
                "  Done.\n────────────────────────────────────────────────────────────────────────────────\n>\n────────────────────────────────────────────────────────────────────────────────\n{plain_footer}\n"
            );
            assert!(usage_read_screen("agy", &plain).is_some(), "plain agy 1.6.6 must pass:\n{plain}");
            assert!(no_work_to_interrupt_proven(&conn, "agy", "agy", &plain).unwrap(), "plain agy 1.6.6 must be switch-safe:\n{plain}");
        }

        // Negative safety cases for agy 1.6.6: active turn, stray /agents, wrong order, 0 subagents + /agents.
        for (why, bad) in [
            (
                "active working agy 1.6.6 turn",
                agy_166_idle_bg
                    .replace("  Standing by reactively on #43064, peerswarm wait, and our 3 active subagents.", "⢿ Working...")
                    .replace("? for shortcuts  ", "esc to cancel    "),
            ),
            (
                "stray /agents without count",
                agy_166_idle_bg.replace("3 subagents · /agents", "/agents"),
            ),
            (
                "out-of-order /agents after AI Credits",
                agy_166_idle_bg.replace("3 subagents · /agents · AI Credits: 4511", "3 subagents · AI Credits: 4511 · /agents"),
            ),
            (
                "zero subagents with /agents",
                agy_166_idle_bg.replace("3 subagents · /agents", "0 subagents · /agents"),
            ),
            (
                "bare model line without stripped pills or ? for shortcuts",
                "  Done.\n────────────────────────────────────────────────────────────────────────────────\n>\n────────────────────────────────────────────────────────────────────────────────\nGemini Neon · xhigh\n".to_string(),
            ),
        ] {
            assert!(usage_read_screen("agy", &bad).is_none(), "must refuse {why}:\n{bad}");
            assert!(!agy_idle_except_bg("agy", &bad), "agy_idle_except_bg must refuse {why}:\n{bad}");
        }
    }

    #[test]
    fn build_launch_plan_fresh_uses_dated_session_name_and_skips_resume_across_clis() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        std::fs::write(
            root.join("peerswarm.toml"),
            r#"
[project]
name = "cuteafd"
integration_branch = "dev"
state_dir = "peerswarm.state"
master = "agy"

[peers.claude]
cli = "claude"
vendor = "anthropic"
model = "opus"
remote_control = true
remote_control_name = "cuteafd-claude"

[[peers.claude.accounts]]
id = "tpurtell"
plan_usd = 200

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"

[[peers.agy.accounts]]
id = "birdwhiz"
plan_usd = 200
executable = "agy2"

[peers.codex]
cli = "codex"
vendor = "openai"
model = "gpt-6.2-sol"
"#,
        )
        .unwrap();
        let ws = Workspace::discover(Some(root)).unwrap();
        let mut sessions = SessionsStore::default();
        sessions.peers.insert("claude".into(), "old-claude-sid".into());
        sessions.peers.insert("agy".into(), "old-agy-sid".into());
        sessions.peers.insert("codex".into(), "old-codex-sid".into());

        let today = chrono::Local::now().format("%Y-%m-%d").to_string();

        let claude_cfg = ws.config.peers.get("claude").unwrap();
        let claude_acc = claude_cfg.find_account("tpurtell");
        let claude_fresh = build_launch_plan(&ws, "claude", claude_cfg, claude_acc.as_ref(), &mut sessions, true);
        assert!(!claude_fresh.resumed);
        assert_ne!(claude_fresh.session_id, "old-claude-sid");
        assert!(claude_fresh.argv.contains(&"--session-id".to_string()));
        assert!(!claude_fresh.argv.contains(&"--resume".to_string()));
        let name_pos = claude_fresh.argv.iter().position(|a| a == "--name").unwrap();
        assert_eq!(claude_fresh.argv[name_pos + 1], format!("cuteafd-claude {today} (tpurtell)"));

        // Watchdog/non-fresh relaunch keeps --resume with the stored session ID.
        let claude_resumed = build_launch_plan(&ws, "claude", claude_cfg, claude_acc.as_ref(), &mut sessions, false);
        assert!(claude_resumed.resumed);
        assert!(claude_resumed.argv.contains(&"--resume".to_string()));
        assert!(claude_resumed.argv.contains(&"old-claude-sid".to_string()));

        let agy_cfg = ws.config.peers.get("agy").unwrap();
        let agy_acc = agy_cfg.find_account("birdwhiz");
        let agy_fresh = build_launch_plan(&ws, "agy", agy_cfg, agy_acc.as_ref(), &mut sessions, true);
        assert!(!agy_fresh.resumed);
        assert!(!agy_fresh.argv.contains(&"--continue".to_string()));
        assert!(!agy_fresh.argv.contains(&"--conversation".to_string()));
        let agy_resumed = build_launch_plan(&ws, "agy", agy_cfg, agy_acc.as_ref(), &mut sessions, false);
        assert!(agy_resumed.resumed);
        assert!(agy_resumed.argv.contains(&"--continue".to_string()));

        let codex_cfg = ws.config.peers.get("codex").unwrap();
        let codex_fresh = build_launch_plan(&ws, "codex", codex_cfg, None, &mut sessions, true);
        assert!(!codex_fresh.resumed);
        assert!(!codex_fresh.argv.contains(&"resume".to_string()));
        // Default PeerConfig has yolo=true, so codex omits redundant --add-dir on both fresh and resume.
        assert!(!codex_fresh.argv.contains(&"--add-dir".to_string()));
        let codex_resumed = build_launch_plan(&ws, "codex", codex_cfg, None, &mut sessions, false);
        assert!(codex_resumed.resumed);
        assert!(!codex_resumed.argv.contains(&"--add-dir".to_string()));
        // Non-yolo codex still keeps --add-dir on fresh launch, while omitting it on resume (>=0.178).
        let mut codex_sandboxed = codex_cfg.clone();
        codex_sandboxed.yolo = false;
        let codex_sb_fresh = build_launch_plan(&ws, "codex", &codex_sandboxed, None, &mut sessions, true);
        assert!(codex_sb_fresh.argv.contains(&"--add-dir".to_string()));
        let codex_sb_resumed = build_launch_plan(&ws, "codex", &codex_sandboxed, None, &mut sessions, false);
        assert!(!codex_sb_resumed.argv.contains(&"--add-dir".to_string()));
        // Claude and Agy still keep --add-dir.
        assert!(claude_resumed.argv.contains(&"--add-dir".to_string()));
        assert!(agy_resumed.argv.contains(&"--add-dir".to_string()));

        let agy_kickoff = build_account_switch_kickoff_prompt(
            "agy",
            "agy",
            "tpurtell",
            "birdwhiz",
            &format!("cuteafd-agy {today} (birdwhiz)"),
            Some(Path::new("/tmp/handoff-agy.md")),
        );
        assert!(agy_kickoff.contains("account switched tpurtell -> birdwhiz"));
        assert!(agy_kickoff.contains("/tmp/handoff-agy.md"));
        assert!(agy_kickoff.contains("ConversationService/UpdateConversation"));
        assert!(!agy_kickoff.contains('\n'));

        let claude_kickoff = build_account_switch_kickoff_prompt(
            "claude",
            "claude",
            "vimoin",
            "tpurtell",
            &format!("cuteafd-claude {today} (tpurtell)"),
            Some(Path::new("/tmp/handoff-claude.md")),
        );
        assert!(claude_kickoff.contains("account switched vimoin -> tpurtell"));
        assert!(claude_kickoff.contains("/tmp/handoff-claude.md"));
        assert!(!claude_kickoff.contains("ConversationService/UpdateConversation"));
        assert!(!claude_kickoff.contains('\n'));
    }

    #[test]
    fn test_record_heartbeat_survives_transient_sqlite_busy() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        std::fs::create_dir_all(repo.join("peerswarm.state/work")).unwrap();
        std::fs::write(
            repo.join("peerswarm.toml"),
            r#"
[project]
name = "hb-busy-test"
master = "agy"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"
"#,
        )
        .unwrap();
        let ws = Workspace::load_from_root(repo).unwrap();
        let mut locker = crate::db::open_workspace_db(&ws).unwrap();

        // Missing peer fails immediately (non-busy error must not retry).
        let err = record_heartbeat(&locker, "missing-peer", None).unwrap_err();
        assert!(!crate::db::is_sqlite_busy_or_locked(&err));

        // Hold BEGIN IMMEDIATE longer than the worker connection's 25ms busy_timeout.
        let write_tx = locker
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .unwrap();
        let db_path = ws.db_path.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        let h = std::thread::spawn(move || {
            let conn = crate::db::open_db(&db_path).unwrap();
            conn.busy_timeout(Duration::from_millis(25)).unwrap();
            let _ = tx.send(record_heartbeat(&conn, "agy", Some("hb-after-busy")));
        });

        let early = rx.recv_timeout(Duration::from_millis(400));
        assert!(
            matches!(early, Err(std::sync::mpsc::RecvTimeoutError::Timeout)),
            "record_heartbeat must retry transient SQLITE_BUSY instead of failing early: {early:?}"
        );
        write_tx.commit().unwrap();

        rx.recv_timeout(Duration::from_secs(5))
            .expect("record_heartbeat should complete once writer commits")
            .expect("record_heartbeat must succeed after transient SQLITE_BUSY");
        h.join().unwrap();

        let (hb, note): (Option<String>, Option<String>) = locker
            .query_row(
                "SELECT last_heartbeat_at, note FROM peers WHERE id = 'agy'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert!(hb.is_some());
        assert_eq!(note.as_deref(), Some("hb-after-busy"));
    }

    #[test]
    fn circuit_breaker_opens_on_asking_aged_mail_and_auto_closes_when_cleared() {
        let eval = |cur, desired, status, diag, pane, waiter, depth, age| {
            evaluate_circuit_breaker(cur, desired, status, diag, pane, waiter, depth, age, 8, 1800)
        };

        // 1. Aged unacked mail (>= 1800s) while status is `asking` opens the breaker.
        let opened = eval("closed", "running", "asking", Some("Allow this tool?"), true, false, 1, Some(1805));
        assert!(
            matches!(opened, BreakerTransition::Open { newly_opened: true, ref reason } if reason.contains("1805s") && reason.contains("asking")),
            "expected breaker to open on aged unacked mail while asking: {opened:?}"
        );

        // 2. While the aged mail is still over threshold, breaker stays open without re-firing.
        assert!(matches!(
            eval("open", "running", "asking", Some("Allow this tool?"), true, false, 1, Some(1860)),
            BreakerTransition::Open { newly_opened: false, .. }
        ));

        // 3. Once the mail is acked (0 waking unacked, or fresh mail under limits), breaker MUST
        //    auto-close even while status remains `asking` (item #759).
        assert_eq!(eval("open", "running", "asking", Some("Allow this tool?"), true, false, 0, None), BreakerTransition::AutoClosed);
        assert_eq!(eval("open", "running", "asking", Some("Allow this tool?"), true, false, 2, Some(120)), BreakerTransition::AutoClosed);

        // 4. Dead pane, over-depth inbox, and `quota_exhausted` all keep the breaker open.
        assert!(matches!(
            eval("open", "running", "asking", None, false, false, 0, None),
            BreakerTransition::Open { newly_opened: false, ref reason } if reason.contains("not running")
        ));
        assert!(matches!(
            eval("open", "running", "asking", Some("Allow this tool?"), true, false, 8, Some(30)),
            BreakerTransition::Open { newly_opened: false, ref reason } if reason.contains("depth 8")
        ));
        assert!(matches!(
            eval("open", "running", "quota_exhausted", Some("out of credits"), true, false, 0, None),
            BreakerTransition::Open { newly_opened: false, ref reason } if reason == "out of credits"
        ));

        // 5. Blank/unrecognized (`starting`) and `rate_limited` screens must NOT close an open
        //    breaker (e.g. an open quota breaker stays open until a recognized live state returns).
        assert_eq!(eval("open", "running", "starting", Some("empty pane output"), true, false, 0, None), BreakerTransition::Unchanged);
        assert_eq!(eval("open", "running", "rate_limited", Some("503 error"), true, false, 0, None), BreakerTransition::Unchanged);

        // 6. Crash-looped peer (`desired_state = crashed`) must NOT auto-close; waiter-only `waiting` does.
        assert_eq!(eval("open", "crashed", "idle", None, true, false, 0, None), BreakerTransition::Unchanged);
        assert_eq!(eval("open", "running", "waiting", None, false, true, 0, None), BreakerTransition::AutoClosed);
    }

    #[test]
    fn breaker_blocks_nudge_only_allows_idle_aged_mail_breaker() {
        let cfg = HealthConfig::default();
        let now = chrono::DateTime::parse_from_rfc3339("2026-12-14T12:00:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        let aged_reason = format!(
            "oldest unacked message is 1900s old (>= {}) while peer is idle",
            cfg.max_unacked_age_secs
        );
        let base = || PeerHealth {
            id: "claude".to_string(),
            vendor: "anthropic".to_string(),
            role: "peer".to_string(),
            cli: "claude".to_string(),
            model: "claude-opus-5-5".to_string(),
            supported_tiers: vec!["fast".to_string(), "standard".to_string(), "premium".to_string()],
            active_account_id: None,
            desired_state: "running".to_string(),
            schedule_state: "active".to_string(),
            schedule_note: None,
            restart_count: 0,
            last_restart_at: None,
            tmux_target: "swarm:claude".to_string(),
            pane_alive: true,
            pane_pid: Some(1234),
            child_count: 0,
            waiter_alive: false,
            status: "idle".to_string(),
            breaker_state: "open".to_string(),
            breaker_reason: Some(aged_reason.clone()),
            unacked_count: 1,
            waking_unacked_count: 1,
            oldest_unacked_age_secs: Some(cfg.max_unacked_age_secs + 100),
            oldest_unacked_created_at: Some(
                (now - chrono::Duration::seconds(cfg.max_unacked_age_secs + 100)).to_rfc3339(),
            ),
            last_heartbeat_at: None,
            last_nudge_at: None,
            nudge_count: 0,
            active_item_id: None,
            diagnostic: None,
            status_evidence: None,
            status_evidence_hash: None,
            status_dismissed: false,
        };

        // Closed breaker never blocks.
        let mut closed = base();
        closed.breaker_state = "closed".to_string();
        closed.breaker_reason = None;
        assert!(!breaker_blocks_nudge_at(&closed, &cfg, now));

        // Open breaker solely due to aged unread waking mail while idle with no prior nudge lets it through.
        assert!(!breaker_blocks_nudge_at(&base(), &cfg, now));

        // Rate-limit while aged-mail breaker is open: must wait >= max_unacked_age_secs between nudges
        // (not just nudge_cooldown_secs), and fail closed on unparseable or future timestamps.
        let mut after_cooldown = base();
        after_cooldown.last_nudge_at = Some(
            (now - chrono::Duration::seconds(cfg.nudge_cooldown_secs as i64 + 10)).to_rfc3339(),
        );
        assert!(breaker_blocks_nudge_at(&after_cooldown, &cfg, now));

        let mut just_under_age = base();
        just_under_age.last_nudge_at =
            Some((now - chrono::Duration::seconds(cfg.max_unacked_age_secs - 1)).to_rfc3339());
        assert!(breaker_blocks_nudge_at(&just_under_age, &cfg, now));

        let mut at_age_limit = base();
        at_age_limit.last_nudge_at =
            Some((now - chrono::Duration::seconds(cfg.max_unacked_age_secs)).to_rfc3339());
        assert!(!breaker_blocks_nudge_at(&at_age_limit, &cfg, now));

        let mut past_age_limit = base();
        past_age_limit.last_nudge_at =
            Some((now - chrono::Duration::seconds(cfg.max_unacked_age_secs + 60)).to_rfc3339());
        assert!(!breaker_blocks_nudge_at(&past_age_limit, &cfg, now));

        let mut malformed_nudge = base();
        malformed_nudge.last_nudge_at = Some("not-a-timestamp".to_string());
        assert!(breaker_blocks_nudge_at(&malformed_nudge, &cfg, now));

        let mut future_nudge = base();
        future_nudge.last_nudge_at = Some((now + chrono::Duration::seconds(60)).to_rfc3339());
        assert!(breaker_blocks_nudge_at(&future_nudge, &cfg, now));

        // Any non-idle status stays blocked even when aged mail tripped the breaker.
        for status in ["asking", "busy", "waiting", "quota_exhausted", "rate_limited", "starting", "error", "dead"] {
            let mut h = base();
            h.status = status.to_string();
            assert!(breaker_blocks_nudge_at(&h, &cfg, now), "status '{status}' must stay blocked");
        }

        // Dead pane, active waiter, crashed desired_state, non-aged under-depth mail, and empty mail
        // all stay strictly blocked even if status is idle.
        let mut dead_pane = base();
        dead_pane.pane_alive = false;
        assert!(breaker_blocks_nudge_at(&dead_pane, &cfg, now));

        let mut waiter = base();
        waiter.waiter_alive = true;
        assert!(breaker_blocks_nudge_at(&waiter, &cfg, now));

        let mut crashed = base();
        crashed.desired_state = "crashed".to_string();
        assert!(breaker_blocks_nudge_at(&crashed, &cfg, now));

        // Over-depth inbox burst:
        // - If the peer was NEVER nudged since the oldest unread waking message arrived (e.g. a burst
        //   landed during cooldown or while busy), allow ONE catch-up nudge while idle.
        // - Once nudged at or after oldest_unacked_created_at, stay strictly blocked even if
        //   nudge_cooldown_secs or max_unacked_age_secs later elapses.
        let mut over_depth_unnudged = base();
        over_depth_unnudged.waking_unacked_count = cfg.max_unacked_depth;
        over_depth_unnudged.oldest_unacked_age_secs = Some(90);
        over_depth_unnudged.oldest_unacked_created_at =
            Some((now - chrono::Duration::seconds(90)).to_rfc3339());
        over_depth_unnudged.last_nudge_at =
            Some((now - chrono::Duration::seconds(130)).to_rfc3339());
        over_depth_unnudged.breaker_reason = Some(format!(
            "unacked inbox depth {} >= threshold {}",
            cfg.max_unacked_depth, cfg.max_unacked_depth
        ));
        assert!(
            !breaker_blocks_nudge_at(&over_depth_unnudged, &cfg, now),
            "idle peer never nudged since burst arrived must get one catch-up nudge"
        );

        let mut over_depth_after_nudge = over_depth_unnudged.clone();
        over_depth_after_nudge.last_nudge_at =
            Some((now - chrono::Duration::seconds(90)).to_rfc3339());
        assert!(
            breaker_blocks_nudge_at(&over_depth_after_nudge, &cfg, now),
            "over-depth peer already nudged at/after oldest message must stay blocked"
        );

        let mut over_depth_long_after_nudge = over_depth_unnudged.clone();
        over_depth_long_after_nudge.oldest_unacked_age_secs = Some(cfg.max_unacked_age_secs + 600);
        over_depth_long_after_nudge.oldest_unacked_created_at =
            Some((now - chrono::Duration::seconds(cfg.max_unacked_age_secs + 600)).to_rfc3339());
        over_depth_long_after_nudge.last_nudge_at =
            Some((now - chrono::Duration::seconds(cfg.max_unacked_age_secs + 100)).to_rfc3339());
        assert!(
            breaker_blocks_nudge_at(&over_depth_long_after_nudge, &cfg, now),
            "over-depth peer already nudged for the backlog stays blocked even after max_unacked_age_secs"
        );

        let mut over_depth_missing_oldest = over_depth_unnudged.clone();
        over_depth_missing_oldest.oldest_unacked_created_at = None;
        assert!(breaker_blocks_nudge_at(&over_depth_missing_oldest, &cfg, now));

        let mut over_depth_busy = over_depth_unnudged.clone();
        over_depth_busy.status = "busy".to_string();
        assert!(breaker_blocks_nudge_at(&over_depth_busy, &cfg, now));

        let mut fresh_mail = base();
        fresh_mail.oldest_unacked_age_secs = Some(cfg.max_unacked_age_secs - 1);
        assert!(breaker_blocks_nudge_at(&fresh_mail, &cfg, now));

        let mut no_mail = base();
        no_mail.waking_unacked_count = 0;
        no_mail.oldest_unacked_age_secs = None;
        no_mail.oldest_unacked_created_at = None;
        assert!(breaker_blocks_nudge_at(&no_mail, &cfg, now));
    }

    #[test]
    fn dim_prompt_placeholder_stripped_only_when_entire_prompt_text_is_sgr_dim() {
        let claude_with_suggestion = concat!(
            "● Done with review.\n\n",
            "───────────────────────────────────────── cuteafd-claude 2026-12-15 (tpurtell) ─\n",
            "\x1b[39m❯\u{a0}\x1b[2msend me the 6b real weight results when they're in\x1b[0m                            \n",
            "────────────────────────────────────────────────────────────────────────────────\n",
            "  \x1b[1m\x1b[32mtj@raptor\x1b[0m:\x1b[1m\x1b[34m/home/tj/Developer/cuteafd/peerswarm.state/peers/claude/main\x1b[0m\n",
            "  ⏵⏵ bypass permissions on · 11 background tasks · ← 1 agent · ↓ to manage\n\n",
            "  ● main\n",
            "  ◯ general-purpose  Checking encoder benchmark … 3h 24m 49s · ↓ 218.8k tokens\n",
        );
        let cleaned = strip_ansi_without_dim_prompt_placeholder(claude_with_suggestion);
        assert!(screen_has_empty_prompt("claude", &cleaned), "dim suggestion must count as empty prompt:\n{cleaned}");
        let main1 = usage_read_screen("claude", &cleaned)
            .expect("live Claude screen with dim ghost suggestion and helpers must pass usage_read_screen");

        // Changing the dim ghost suggestion text or helper timer between looks keeps the main screen identical.
        let claude_other_suggestion = claude_with_suggestion
            .replace("send me the 6b real weight results when they're in", "check sparknest benchmark status")
            .replace("3h 24m 49s", "3h 24m 52s");
        let main2 = usage_read_screen("claude", &strip_ansi_without_dim_prompt_placeholder(&claude_other_suggestion))
            .expect("swapped dim suggestion must still pass");
        assert_eq!(main1, main2);

        // SGR dim combined with inverse cursor or extended color prefix still strips.
        let claude_dim_reverse = claude_with_suggestion.replace(
            "\x1b[2msend me",
            "\x1b[38;5;244;2;7ms\x1b[27mend me",
        );
        assert!(usage_read_screen("claude", &strip_ansi_without_dim_prompt_placeholder(&claude_dim_reverse)).is_some());

        // Real non-dim user draft MUST NOT be stripped and MUST refuse usage_read_screen.
        let claude_real_draft = claude_with_suggestion.replace(
            "\x1b[2msend me the 6b real weight results when they're in\x1b[0m",
            "send me the 6b real weight results when they're in",
        );
        let cleaned_draft = strip_ansi_without_dim_prompt_placeholder(&claude_real_draft);
        assert!(!screen_has_empty_prompt("claude", &cleaned_draft));
        assert!(usage_read_screen("claude", &cleaned_draft).is_none());

        // Partial user input + dim inline autocomplete suffix MUST NOT be stripped.
        let claude_partial_autocomplete = claude_with_suggestion.replace(
            "\x1b[2msend me the 6b real weight results when they're in\x1b[0m",
            "/us\x1b[2mage\x1b[0m",
        );
        let cleaned_partial = strip_ansi_without_dim_prompt_placeholder(&claude_partial_autocomplete);
        assert!(!screen_has_empty_prompt("claude", &cleaned_partial));
        assert!(usage_read_screen("claude", &cleaned_partial).is_none());

        // Typed /usage command MUST be preserved so send_usage_line_guarded sees it.
        let claude_usage_typed = claude_with_suggestion.replace(
            "\x1b[2msend me the 6b real weight results when they're in\x1b[0m",
            "/usage",
        );
        let cleaned_usage = strip_ansi_without_dim_prompt_placeholder(&claude_usage_typed);
        assert!(usage_command_at_prompt("claude", &cleaned_usage, "/usage"));

        // SGR 22 (normal intensity) turning off dim before visible text MUST NOT strip.
        let claude_sgr22 = claude_with_suggestion.replace(
            "\x1b[2msend me",
            "\x1b[2;22msend me",
        );
        assert!(!screen_has_empty_prompt("claude", &strip_ansi_without_dim_prompt_placeholder(&claude_sgr22)));

        // Codex 24-bit RGB (`38;2;R;G;B`) on a submitted user turn MUST NOT be mistaken for SGR 2 dim.
        let codex_rgb_turn = concat!(
            "\x1b[1;2m\x1b[39m› \x1b[0m\x1b[38;2;238;238;238m\x1b[48;2;68;68;68mYou have 1 unread message\x1b[39m\n",
            "gpt-5 high · Context 90% left · /tmp\n",
        );
        let cleaned_codex_rgb = strip_ansi_without_dim_prompt_placeholder(codex_rgb_turn);
        assert!(cleaned_codex_rgb.contains("› You have 1 unread message"), "24-bit RGB must not be treated as dim: {cleaned_codex_rgb}");
        assert!(!screen_has_empty_prompt("codex", &cleaned_codex_rgb));

        // Codex rotating dim placeholder IS stripped to an empty prompt.
        let codex_placeholder = concat!(
            "\x1b[1;2m\x1b[39m› \x1b[0m\x1b[38;2;238;238;238m\x1b[48;2;68;68;68mPrevious turn\x1b[39m\n",
            "\x1b[1m\x1b[39m›\x1b[0m \x1b[2mWrite tests for @filename\x1b[0m\n",
            "gpt-5 high · Context 90% left · /tmp\n",
        );
        let cleaned_codex = strip_ansi_without_dim_prompt_placeholder(codex_placeholder);
        assert!(cleaned_codex.contains("› Previous turn"));
        assert!(screen_has_empty_prompt("codex", &cleaned_codex));

        // Approval menu option (`❯ 1. Yes`) in accent/normal color MUST NOT be stripped.
        let approval = "Do you want to proceed?\n\x1b[38;5;111m❯ 1. Yes\x1b[0m\n  2. No\n";
        assert!(strip_ansi_without_dim_prompt_placeholder(approval).contains("❯ 1. Yes"));

        // Plain text without ANSI is never stripped.
        let plain_draft = "❯ human draft without ansi\n";
        assert_eq!(strip_ansi_without_dim_prompt_placeholder(plain_draft), plain_draft);

        // Grok 2.x boxed italic grey ghost suggestion (`Tab/→:accept suggestion`) MUST strip
        // to an empty prompt so mail nudges and idle proofs succeed, while real non-italic user
        // drafts and partial input + italic suffix MUST be preserved verbatim.
        let grok_ghost = concat!(
            "  \x1b[38;2;80;80;88m╭──────────────────────────────────────────────────────────────────────────╮\x1b[39m\n",
            "  \x1b[38;2;80;80;88m│\x1b[38;2;225;225;225m \x1b[38;2;200;200;200m❯ \x1b[3m\x1b[38;2;88;88;88mYou have 25 unread peerswarm message(s). Run `peerswarm mail inbox --…\x1b[0m\x1b[38;2;225;225;225m \x1b[38;2;80;80;88m│\x1b[39m\n",
            "  \x1b[38;2;80;80;88m╰───────────────────────────────── Gemini Helium (xhigh) · always-approve ─╯\x1b[39m\n",
            "  Tab/→:accept suggestion  │  Shift+Tab:mode  │  Ctrl+x:shortcuts    [unified]\n",
        );
        let grok_cleaned = strip_ansi_without_dim_prompt_placeholder(grok_ghost);
        assert!(screen_has_empty_prompt("grok", &grok_cleaned), "grok italic ghost must count as empty prompt:\n{grok_cleaned}");
        assert!(idle_footer_proven("grok", &grok_cleaned), "grok italic ghost must prove idle footer:\n{grok_cleaned}");
        assert!(!nudge_text_refused("grok", &grok_cleaned));

        let grok_real_draft = grok_ghost.replace(
            "\x1b[3m\x1b[38;2;88;88;88mYou have 25 unread peerswarm message(s). Run `peerswarm mail inbox --…\x1b[0m",
            "\x1b[38;2;225;225;225mcheck build logs",
        );
        let grok_draft_cleaned = strip_ansi_without_dim_prompt_placeholder(&grok_real_draft);
        assert!(!screen_has_empty_prompt("grok", &grok_draft_cleaned));
        assert!(nudge_text_refused("grok", &grok_draft_cleaned));

        let grok_partial = grok_ghost.replace(
            "\x1b[3m\x1b[38;2;88;88;88mYou have 25 unread peerswarm message(s). Run `peerswarm mail inbox --…\x1b[0m",
            "\x1b[38;2;225;225;225mcheck \x1b[3m\x1b[38;2;88;88;88mbuild logs\x1b[0m",
        );
        let grok_partial_cleaned = strip_ansi_without_dim_prompt_placeholder(&grok_partial);
        assert!(!screen_has_empty_prompt("grok", &grok_partial_cleaned));
        assert!(nudge_text_refused("grok", &grok_partial_cleaned));
    }

    #[test]
    fn tmux_capture_and_ready_look_strip_dim_claude_prompt_suggestion_and_keep_real_draft() {
        let _sock = ScopedTestTmuxSocket::new();
        let target = format!("ps-dim-prompt-{}", uuid::Uuid::new_v4().simple());
        // Keep the shell alive after printing a real Claude-shaped screen with an SGR 2 dim suggestion.
        let script = r#"printf '\033[2J\033[H● Done.\n\n───────────────────────────────────────── cuteafd-claude 2026-12-15 (tpurtell) ─\n\033[39m❯\302\240\033[2msend me the 6b real weight results when they'\''re in\033[0m\n────────────────────────────────────────────────────────────────────────────────\n  tj@raptor:/tmp/demo\n  ⏵⏵ bypass permissions on · 11 background tasks · ← 1 agent · ↓ to manage\n\n  ● main\n  ◯ general-purpose  Checking benchmark … 3h 24m 49s · ↓ 218.8k tokens\n'; sleep 30"#;
        let create = tmux_cmd(&[
            "new-session",
            "-d",
            "-s",
            &target,
            "-x",
            "80",
            "-y",
            "50",
            "sh",
            "-c",
            script,
        ])
        .unwrap();
        assert!(create.status.success(), "{}", String::from_utf8_lossy(&create.stderr));
        let resolved = require_exact_pane(&target).unwrap();
        let pane_proc = PaneProcess::from_resolved(&resolved, &target);

        let mut captured = String::new();
        for _ in 0..30 {
            captured = capture_pane_for_pane(&pane_proc, 0).unwrap();
            if captured.contains("bypass permissions on") {
                break;
            }
            thread::sleep(Duration::from_millis(50));
        }
        assert!(
            screen_has_empty_prompt("claude", &captured),
            "capture_pane_for_pane must strip SGR 2 dim suggestion:\n{captured}"
        );
        assert!(
            usage_read_screen("claude", &captured).is_some(),
            "capture_pane_for_pane output must pass usage_read_screen:\n{captured}"
        );

        let ready = screen_if_ready_for_keys(&pane_proc)
            .unwrap()
            .expect("pane must be ready for keys");
        assert!(
            screen_has_empty_prompt("claude", &ready),
            "screen_if_ready_for_keys must strip SGR 2 dim suggestion:\n{ready}"
        );
        assert_eq!(
            usage_read_screen("claude", &captured),
            usage_read_screen("claude", &ready),
            "capture_pane_for_pane and screen_if_ready_for_keys must agree on main screen"
        );

        // Now verify a second pane with a non-dim (real human) draft is NOT stripped and refuses usage_read_screen.
        let target_draft = format!("ps-real-draft-{}", uuid::Uuid::new_v4().simple());
        let draft_script = r#"printf '\033[2J\033[H● Done.\n\n───────────────────────────────────────── cuteafd-claude 2026-12-15 (tpurtell) ─\n\033[39m❯\302\240send me the 6b real weight results\n────────────────────────────────────────────────────────────────────────────────\n  tj@raptor:/tmp/demo\n  ⏵⏵ bypass permissions on · 11 background tasks · ← 1 agent · ↓ to manage\n\n  ● main\n  ◯ general-purpose  Checking benchmark … 3h 24m 49s · ↓ 218.8k tokens\n'; sleep 30"#;
        let create2 = tmux_cmd(&[
            "new-session",
            "-d",
            "-s",
            &target_draft,
            "-x",
            "80",
            "-y",
            "50",
            "sh",
            "-c",
            draft_script,
        ])
        .unwrap();
        assert!(create2.status.success());
        let resolved2 = require_exact_pane(&target_draft).unwrap();
        let pane_proc2 = PaneProcess::from_resolved(&resolved2, &target_draft);
        let mut captured2 = String::new();
        for _ in 0..30 {
            captured2 = capture_pane_for_pane(&pane_proc2, 0).unwrap();
            if captured2.contains("bypass permissions on") {
                break;
            }
            thread::sleep(Duration::from_millis(50));
        }
        assert!(!screen_has_empty_prompt("claude", &captured2));
        assert!(usage_read_screen("claude", &captured2).is_none());
        let ready2 = screen_if_ready_for_keys(&pane_proc2).unwrap().unwrap();
        assert!(usage_read_screen("claude", &ready2).is_none());
    }

    #[test]
    fn codex_v0179_boxed_prompt_working_classifies_as_busy() {
        // Real live Codex v0.179.0 screen: horizontal rules above & below `›` plus
        // `└ Tip:` push `• Working (2m 29s • esc to interrupt)` to line n-8 (above bottom4).
        let working = "\
• Job #32376 stopped during the first layer seal.

• Working (2m 29s • esc to interrupt)
  └ Tip: Use /btw as an alternative to /side.

────────────────────────────────────────────────────────────────────────────────
› Ask Codex to do anything
────────────────────────────────────────────────────────────────────────────────
  GPT-6.3-Astra medium · ~/Developer/cuteafd/peerswarm.state/peers/codex/main ·
  Context 89% left · weekly 67% left · 762K used · 96.2K out · Main [default]
  ← for agents · ? for shortcuts                      ⚠ 3 warnings · f2 to view
";
        assert_eq!(classify_screen("codex", working).0, "busy");
        assert!(nudge_danger("codex", working));
        assert!(nudge_text_refused("codex", working));
        assert!(usage_read_screen("codex", working).is_none());

        // Real live Codex v0.179.0 working row WITH background terminal suffix appended on
        // the same line after `esc to interrupt)` must ALSO refuse nudges and classify as busy.
        let working_bg_term = working.replace(
            "• Working (2m 29s • esc to interrupt)",
            "• Working (6m 41s • esc to interrupt) · 1 background terminal running · /ps to …",
        );
        assert_eq!(classify_screen("codex", &working_bg_term).0, "busy");
        assert!(nudge_danger("codex", &working_bg_term));
        assert!(nudge_text_refused("codex", &working_bg_term));
        assert!(usage_read_screen("codex", &working_bg_term).is_none());

        // Same v0.179.0 boxed prompt once finished classifies as idle (even with prose bullets).
        let idle = "\
▸ Worked for 12s • 5:03 PM

• Waiting for job #32376 (2 queued behind it) to clear before relaunching.

────────────────────────────────────────────────────────────────────────────────
› Ask Codex to do anything
────────────────────────────────────────────────────────────────────────────────
  GPT-6.3-Astra medium · ~/Developer/cuteafd/peerswarm.state/peers/codex/main ·
  Context 88% left · weekly 70% left · 35K used · 2.64K out · Main [default]
  ← for agents · ? for shortcuts                      ⚠ 3 warnings · f2 to view
";
        assert_eq!(classify_screen("codex", idle).0, "idle");
        assert!(!nudge_danger("codex", idle));
        assert!(usage_read_screen("codex", idle).is_some());
    }

    #[test]
    fn test_grok_screen_classification_idle_busy_subagents_and_draft() {
        let idle = "\
  dev ~/Developer/cuteafd                             33k / 300k │ [Dashboard]

     ❯ Reply with just the single word OK.                          11:04 AM

     OK                                                             11:04 AM

     Worked for 4.3s

  ╭──────────────────────────────────────────────────────────────────────────╮
  │ ❯                                                                        │
  ╰────────────────────────────────── Gemini Helium (high) · always-approve ─╯

  Shift+Tab:mode  │  Ctrl+x:shortcuts                                [unified]
";
        assert_eq!(classify_screen("grok", idle).0, "idle");
        assert!(screen_has_empty_prompt("grok", idle));
        assert!(idle_footer_proven("grok", idle));
        assert!(!nudge_text_refused("grok", idle));

        let welcome_idle = "\
  ╭──────────────────────────────────────────────────────────────────────────╮
  │ ❯                                                                        │
  ╰────────────────────────────────── Gemini Helium (high) · always-approve ─╯

  grok-probe-dir ▾  Local ▾                       Grok Build  2.0.31 [unified]
";
        assert_eq!(classify_screen("grok", welcome_idle).0, "idle");
        assert!(idle_footer_proven("grok", welcome_idle));

        let busy = "\
  dev ~/Developer/cuteafd                               0 / 300k │ [Dashboard]

     ❯ Reply with just the single word OK.                          11:04 AM

   ⠦ Waiting for response… 1.9s                                    1.9s [stop]

  ╭──────────────────────────────────────────────────────────────────────────╮
  │ ❯                                                                        │
  ╰────────────────────────────────── Gemini Helium (high) · always-approve ─╯

  Shift+Tab:mode  │  Ctrl+c:cancel  │  Ctrl+x:shortcuts              [unified]
";
        assert_eq!(classify_screen("grok", busy).0, "busy");
        assert!(!idle_footer_proven("grok", busy));
        assert!(nudge_text_refused("grok", busy));

        let subagent_busy = "\
  dev ~/Developer/cuteafd                             35k / 300k │ [Dashboard]
     ◆ Subagent running: “Run sleep 5 and reply” (Gemini Helium High)
   ⠧ Waiting for subagent… 4.9s                              15s ⇣35.4k [stop]
   ▾ Subagents 1
   ⁙ Subagent Run sleep 5 and reply                      Gemini Helium High 4s
  ╭──────────────────────────────────────────────────────────────────────────╮
  │ ❯                                                                        │
  ╰────────────────────────────────── Gemini Helium (high) · always-approve ─╯
  Shift+Tab:mode  │  Ctrl+c:cancel  │  Ctrl+x:shortcuts              [unified]
";
        assert_eq!(classify_screen("grok", subagent_busy).0, "busy");
        assert!(!idle_footer_proven("grok", subagent_busy));

        // Main coordinator turn finished (`Worked for 23s`, no `Ctrl+c:cancel`, empty prompt)
        // while a background subagent keeps running: must classify as `idle` so mail nudges
        // wake Grok, while `idle_footer_proven` stays false so rotation/switch never kills it.
        let idle_with_bg_subagent = "\
     Worked for 23s

   ▾ Subagents 1
   ⋅ Subagent Fix #6133 addendum BLOCKER 3 + … Gemini Helium Extra High 30m02s

  ╭──────────────────────────────────────────────────────────────────────────╮
  │ ❯                                                                        │
  ╰───────────────────────────────── Gemini Helium (xhigh) · always-approve ─╯

  Shift+Tab:mode  │  Ctrl+x:shortcuts                                [unified]
";
        assert_eq!(classify_screen("grok", idle_with_bg_subagent).0, "idle");
        assert!(screen_has_empty_prompt("grok", idle_with_bg_subagent));
        assert!(!nudge_text_refused("grok", idle_with_bg_subagent));
        assert!(!idle_footer_proven("grok", idle_with_bg_subagent));

        // Same screen if Grok renders a Braille spinner glyph on the background subagent row:
        let idle_with_braille_bg_sub = idle_with_bg_subagent.replace("⋅ Subagent", "⠇ Subagent");
        assert_eq!(classify_screen("grok", &idle_with_braille_bg_sub).0, "idle");
        assert!(!nudge_text_refused("grok", &idle_with_braille_bg_sub));
        assert!(!idle_footer_proven("grok", &idle_with_braille_bg_sub));

        let draft = idle.replace(
            "│ ❯                                                                        │",
            "│ ❯ partial draft text                                                     │",
        );
        assert_eq!(classify_screen("grok", &draft).0, "idle");
        assert!(!screen_has_empty_prompt("grok", &draft));
        assert!(!idle_footer_proven("grok", &draft));
        assert!(nudge_text_refused("grok", &draft));
    }

    #[test]
    fn test_grok_launch_plan_flags_and_resume() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        std::fs::create_dir_all(&repo).unwrap();
        let grok_home = tmp.path().join("grok-home");
        std::fs::create_dir_all(&grok_home).unwrap();
        let trusted_dir = tmp.path().join("trusted-extra");
        std::fs::create_dir_all(&trusted_dir).unwrap();
        let untrusted_dir = tmp.path().join("untrusted-extra");
        std::fs::create_dir_all(&untrusted_dir).unwrap();
        std::fs::write(
            grok_home.join("trusted_folders.toml"),
            format!(
                "[folders.\"{}\"]\ntrusted = true\n\n[folders.\"{}\"]\ntrusted = true\n",
                trusted_dir.display(),
                repo.display()
            ),
        )
        .unwrap();
        let wt = repo.join("peerswarm.state/peers/grok/main");
        std::fs::create_dir_all(&wt).unwrap();

        let toml = format!(
            r#"
[project]
name = "testproj"
state_dir = "peerswarm.state"
master = "grok"

[peers.grok]
cli = "grok"
vendor = "xai"
model = "gemini-helium"
effort = "xhigh"
plan_usd = 200
yolo = true
add_dirs = ["{}", "{}"]
env = {{ GROK_HOME = "{}" }}
"#,
            trusted_dir.display(),
            untrusted_dir.display(),
            grok_home.display(),
        );
        std::fs::write(repo.join("peerswarm.toml"), toml).unwrap();
        let ws = Workspace::load_from_root(repo.clone()).unwrap();
        let peer = ws.config.peers.get("grok").unwrap();
        let mut sessions = SessionsStore::default();

        let fresh_plan = build_launch_plan(&ws, "grok", peer, None, &mut sessions, true);
        assert!(fresh_plan.argv.windows(2).any(|w| w == ["--session-id", &fresh_plan.session_id]));
        assert!(fresh_plan.argv.windows(2).any(|w| w == ["-m", "gemini-helium"]));
        assert!(fresh_plan.argv.windows(2).any(|w| w == ["--reasoning-effort", "xhigh"]));
        assert!(fresh_plan.argv.iter().any(|a| a == "--always-approve"));
        assert!(
            fresh_plan.argv.windows(2).any(|w| w == ["--add-dir", &trusted_dir.display().to_string()]),
            "argv={:?} trusted_dir={} wt={}",
            fresh_plan.argv,
            trusted_dir.display(),
            fresh_plan.worktree
        );
        assert!(!fresh_plan.argv.iter().any(|a| a == &untrusted_dir.display().to_string()));
        assert!(
            !fresh_plan.argv.iter().any(|a| a == &repo.display().to_string()),
            "trusted ancestor repo overlapping cwd must not be passed to --add-dir: {:?}",
            fresh_plan.argv
        );

        sessions.peers.insert("grok".into(), fresh_plan.session_id.clone());
        let resumed_plan = build_launch_plan(&ws, "grok", peer, None, &mut sessions, false);
        assert!(resumed_plan.resumed);
        assert!(resumed_plan.argv.windows(2).any(|w| w == ["--resume", &fresh_plan.session_id]));
        assert!(!resumed_plan.argv.iter().any(|a| a == "--add-dir"));
    }
}
